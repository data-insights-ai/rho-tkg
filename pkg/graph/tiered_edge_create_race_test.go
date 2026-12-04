package graph_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// ecBackends are the stores an edge create runs on: memory, badger, tiered and the tiered store by mint, whose clock
// the test moves.
func ecBackends(clock **atomic.Int64) []storeBackend {
	bs := allStoreBackends()[:3]
	return append(bs, storeBackend{name: "tiered by mint", tiered: true, open: func(t *testing.T) *graph.Graph {
		g, _, c := ecOpen(t, "")
		t.Cleanup(func() { _ = g.Close() })
		*clock = c
		return g
	}})
}

// ecNodes creates n reference nodes with keys of prefix.
func ecNodes(t *testing.T, g *graph.Graph, prefix string, n int) []types.NodeID {
	t.Helper()
	ids := make([]types.NodeID, n)
	for i := range ids {
		nd, err := g.Nodes().Add(context.Background(), []string{"Ref"}, map[string]any{"key": fmt.Sprintf("%s%d", prefix, i)})
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = nd.ID()
	}
	return ids
}

// ecLive reports whether a node is current.
func ecLive(t *testing.T, g *graph.Graph, id types.NodeID) bool {
	t.Helper()
	_, err := g.Nodes().Get(context.Background(), id)
	if err != nil && !errors.Is(err, graph.ErrNodeNotFound) {
		t.Fatal(err)
	}
	return err == nil
}

// ecRelLive reports whether an edge is current and, when it is, fails when either end is not.
func ecRelLive(t *testing.T, g *graph.Graph, id types.RelID) bool {
	t.Helper()
	r, err := g.Rels().Get(context.Background(), id)
	if errors.Is(err, graph.ErrRelNotFound) {
		return false
	}
	if err != nil {
		t.Fatal(err)
	}
	if !ecLive(t, g, r.StartNodeID()) || !ecLive(t, g, r.EndNodeID()) {
		t.Errorf("edge %d is current on a deleted end (%d live %v, %d live %v)", id, r.StartNodeID(), ecLive(t, g, r.StartNodeID()), r.EndNodeID(), ecLive(t, g, r.EndNodeID()))
	}
	return true
}

// TestEdgeCreateRaces: an edge create keeps its ends' rules while deletes, moves, tier changes, twin creates and
// rollbacks run beside it.
func TestEdgeCreateRaces(t *testing.T) {
	at := ecDay.Add(time.Hour).UnixMilli()
	var clock *atomic.Int64
	for _, b := range ecBackends(&clock) {
		t.Run(b.name, func(t *testing.T) {
			ctx := context.Background()
			g := b.open(t)
			t.Run("creates racing deletes of their ends", func(t *testing.T) {
				ids := ecNodes(t, g, "d", 48)
				var made sync.Map
				var wg sync.WaitGroup
				for w := range 4 {
					wg.Add(1)
					go func() {
						defer wg.Done()
						for x := range 200 {
							a, z := ids[(x*7+w)%len(ids)], ids[(x*13+3*w+1)%len(ids)]
							if a == z {
								continue
							}
							r, err := g.Rels().AddByID(ctx, "E", a, z, map[string]any{"tkg_valid_from": at + int64(x)})
							switch {
							case err == nil:
								made.Store(r.ID(), [2]types.NodeID{a, z})
							case !errors.Is(err, graph.ErrNodeNotFound):
								t.Errorf("create %d to %d: %v", a, z, err)
							}
						}
					}()
				}
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := 0; i < len(ids); i += 3 {
						if err := g.Nodes().Delete(ctx, ids[i]); err != nil {
							t.Errorf("delete %d: %v", ids[i], err)
						}
					}
				}()
				wg.Wait()
				live := 0
				made.Range(func(k, v any) bool {
					ends := v.([2]types.NodeID)
					if ecRelLive(t, g, k.(types.RelID)) {
						live++
					} else if ecLive(t, g, ends[0]) && ecLive(t, g, ends[1]) {
						t.Errorf("edge %d between live ends is gone", k)
					}
					return true
				})
				if n, err := g.Rels().CountByType("E"); err != nil || n != live {
					t.Errorf("E edges counted %d (%v), %d of the made ones current", n, err, live)
				}
			})
			t.Run("twin creates if absent", func(t *testing.T) {
				ids := ecNodes(t, g, "w", 2)
				var created atomic.Int32
				got := make([]types.RelID, 8)
				var wg sync.WaitGroup
				for w := range got {
					wg.Add(1)
					go func() {
						defer wg.Done()
						r, made, err := g.Rels().AddByIDIfAbsent(ctx, "TWIN", ids[0], ids[1], map[string]any{"tkg_valid_from": at})
						if err != nil {
							t.Error(err)
							return
						}
						if made {
							created.Add(1)
						}
						got[w] = r.ID()
					}()
				}
				wg.Wait()
				for _, id := range got {
					if id != got[0] {
						t.Errorf("twin creates returned edges %v, want one", got)
						break
					}
				}
				if n, err := g.Rels().CountByType("TWIN"); created.Load() != 1 || err != nil || n != 1 {
					t.Errorf("twin creates made %d edges, %d counted (%v); want one", created.Load(), n, err)
				}
			})
			t.Run("a create onto a node of the same transaction, rolled back and committed", func(t *testing.T) {
				ids := ecNodes(t, g, "t", 2)
				for _, commit := range []bool{false, true} {
					tx, err := g.Tx().Begin()
					if err != nil {
						t.Fatal(err)
					}
					n, err := tx.AddNode([]string{"Ref"}, map[string]any{"key": fmt.Sprintf("tx-%v", commit)})
					if err != nil {
						t.Fatal(err)
					}
					r1, err := tx.AddRelationshipByID("TX", ids[0], n.ID(), map[string]any{"tkg_valid_from": at})
					if err != nil {
						t.Fatal(err)
					}
					r2, err := tx.AddRelationshipByID("TX", ids[0], ids[1], map[string]any{"tkg_valid_from": at + 1})
					if err != nil {
						t.Fatal(err)
					}
					if commit {
						err = tx.Commit()
					} else {
						err = tx.Rollback()
					}
					if err != nil {
						t.Fatal(err)
					}
					if ecLive(t, g, n.ID()) != commit || ecRelLive(t, g, r1.ID()) != commit || ecRelLive(t, g, r2.ID()) != commit {
						t.Errorf("commit %v: node live %v, edges live %v %v", commit, ecLive(t, g, n.ID()), ecRelLive(t, g, r1.ID()), ecRelLive(t, g, r2.ID()))
					}
				}
				if n, err := g.Rels().CountByType("TX"); err != nil || n != 2 {
					t.Errorf("TX edges %d (%v), want the committed 2", n, err)
				}
			})
			if b.name != "tiered by mint" {
				return
			}
			t.Run("creates racing a node's move", func(t *testing.T) {
				ids := ecNodes(t, g, "m", 2)
				var stop atomic.Bool
				var moves atomic.Int32
				var wg sync.WaitGroup
				wg.Add(1)
				go func() {
					defer wg.Done()
					for !stop.Load() {
						if g.Tier().Archive(ids[1]) != nil {
							continue // the node has an edge: a store with by-start entries keeps it
						}
						moves.Add(1)
						if err := g.Tier().Restore(ids[1]); err != nil {
							t.Errorf("restore: %v", err)
							return
						}
					}
				}()
				for moves.Load() == 0 && !t.Failed() {
					time.Sleep(time.Millisecond)
				}
				var rels []types.RelID
				for x := range 100 {
					r, err := g.Rels().AddByID(ctx, "MV", ids[0], ids[1], map[string]any{"tkg_valid_from": at + int64(x)})
					switch {
					case err == nil:
						rels = append(rels, r.ID())
					case !errors.Is(err, store.ErrAdjacencyByValidStartUnsupported):
						t.Errorf("create %d: %v", x, err) // onto the archived end it is a split write, refused
					}
				}
				stop.Store(true)
				wg.Wait()
				if len(rels) == 0 {
					t.Error("no create reached the node")
				}
				for _, id := range rels {
					if !ecRelLive(t, g, id) {
						t.Errorf("edge %d is gone", id)
					}
				}
				if n, err := g.Rels().CountByType("MV"); err != nil || n != len(rels) {
					t.Errorf("MV edges %d (%v), want %d", n, err, len(rels))
				}
			})
			t.Run("creates racing a tier change", func(t *testing.T) {
				ids := ecNodes(t, g, "c", 2)
				var wg sync.WaitGroup
				wg.Add(1)
				go func() {
					defer wg.Done()
					for range 3 {
						time.Sleep(5 * time.Millisecond)
						clock.Add(int64(24 * time.Hour / time.Millisecond)) // the edges' day turns warm, then cold
					}
				}()
				var rels []types.RelID
				for x := range 200 {
					r, err := g.Rels().AddByID(ctx, "TIER", ids[0], ids[1], map[string]any{"tkg_valid_from": at + int64(x)})
					if err != nil {
						t.Fatalf("create %d: %v", x, err)
					}
					rels = append(rels, r.ID())
				}
				wg.Wait()
				for _, id := range rels {
					if !ecRelLive(t, g, id) {
						t.Errorf("edge %d is gone", id)
					}
				}
				if n, err := g.Rels().CountByType("TIER"); err != nil || n != len(rels) {
					t.Errorf("TIER edges %d (%v), want %d", n, err, len(rels))
				}
			})
		})
	}
}
