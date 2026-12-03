package graph_test

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/data-insights-ai/rho-tkg/v4/internal/testtier"
	graphpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/tiered"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// viewGraph opens a tiered store on dir with the change log, the by-start adjacency, a unique key on File, small
// entity caches, the given flush interval and clock.
func viewGraph(t *testing.T, dir string, flush time.Duration, clock func() time.Time) (*graphpkg.Graph, *tiered.Store) {
	t.Helper()
	ts, err := tiered.New(tiered.Config{DataDir: dir, RefLabels: []string{"File"},
		ShardWindow: 24 * time.Hour, ShardWindowLocation: time.UTC, ColdAfter: 7 * 24 * time.Hour,
		MintAtValidFrom: true, RelsByMint: true, AdjacencyByValidStart: true, MemTableSize: 64 << 20,
		CacheBudgetBytes: 256 << 10, AdjacencyIndexOnDisk: true, LabelIndexOnDisk: true, PropertyIndexOnDisk: true, FlushInterval: flush, ChangeLog: true, Clock: clock})
	if err != nil {
		t.Fatal(err)
	}
	g, err := graphpkg.New(graphpkg.Config{SnowflakeNodeID: 1, UntimedValidStart: graphpkg.UntimedUnbounded, Store: ts})
	if err != nil {
		_ = ts.Close()
		t.Fatal(err)
	}
	if err := g.Constraints().CreateUnique(context.Background(), "File", "key"); err != nil {
		t.Fatal(err)
	}
	return g, ts
}

// viewPad gives each relationship's row about half a kilobyte, as an event's row has.
var viewPad = string(make([]byte, 512))

// viewSeries writes n edges in transactions of unit; before each write the transaction reads the edge's source by
// key and the source's relationships by valid start. It answers the time the reads took. With between set the
// store is flushed between the transactions.
func viewSeries(t *testing.T, g *graphpkg.Graph, n, unit int, between bool) time.Duration {
	t.Helper()
	ctx := context.Background()
	var took time.Duration
	for i := 0; i < n; i += unit {
		if between {
			if _, err := g.Replication().LastCommittedLSN(); err != nil { // flushes the store
				t.Fatal(err)
			}
		}
		if err := g.Tx().RunContext(ctx, func(tx *graphpkg.GraphTx) error {
			for j := i; j < i+unit; j++ {
				start := time.Now()
				a, _, err := tx.GetOrCreateByKey("File", "key", fmt.Sprintf("f%d", (j*7919)%5000), nil)
				if err != nil {
					return err
				}
				if err := g.Rels().ForEachAdjacentByValidStart(ctx, a.ID(), "LOAD", false,
					storepkg.ValidStartRange{From: math.MinInt64, To: math.MaxInt64}, false, func(*types.Relationship) bool { return true }); err != nil {
					return err
				}
				took += time.Since(start)
				b, _, err := tx.GetOrCreateByKey("File", "key", fmt.Sprintf("g%d", (j*104729)%5000), nil)
				if err != nil {
					return err
				}
				at := unitBase.Add(time.Duration(j) * 48 * time.Hour / time.Duration(n)).UnixMilli()
				if _, err := tx.AddRelationshipByID("LOAD", a.ID(), b.ID(), map[string]any{"tkg_valid_from": at, "v": int64(j), "pad": viewPad}); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	return took
}

// Reads inside a writer's transactions cost no more beside the background flush than when the store is flushed
// only between the transactions: they do not wait for a commit in flight.
func TestReadsBesideTheFlushDoNotWaitForIt(t *testing.T) {
	testtier.Slow(t)
	const n, unit = 30000, 1000
	busy, idle := time.Duration(math.MaxInt64), time.Duration(math.MaxInt64)
	for range 3 {
		g, _ := viewGraph(t, t.TempDir(), 0, func() time.Time { return unitClock })
		busy = min(busy, viewSeries(t, g, n, unit, false))
		_ = g.Close()
		g, _ = viewGraph(t, t.TempDir(), time.Hour, func() time.Time { return unitClock })
		idle = min(idle, viewSeries(t, g, n, unit, true))
		_ = g.Close()
	}
	t.Logf("reads beside %d written edges: %v beside the flush loop, %v with it idle", n, busy, idle)
	if float64(busy) > 1.2*float64(idle) {
		t.Fatalf("reads took %v beside the flush loop and %v with it idle: more than 1.2 times", busy, idle)
	}
}

// viewSide is one of two stores the equality test drives the same way.
type viewSide struct {
	g    *graphpkg.Graph
	ts   *tiered.Store
	rels map[int64]types.RelID // by the relationship's v
	vOf  map[types.RelID]int64
}

// viewRead answers what one source shows on the changed read doors: its key and x by ID, and its relationships of
// both directions by valid start, as v and w, and as ends.
func viewRead(t *testing.T, s *viewSide, key string) string {
	t.Helper()
	ctx := context.Background()
	n, _, err := s.g.Nodes().GetOrCreateByKey(ctx, "File", "key", key, nil)
	if err != nil {
		t.Fatal(err)
	}
	n, err = s.g.Nodes().Get(ctx, n.ID())
	if err != nil {
		t.Fatal(err)
	}
	k, _ := n.Properties().Get("key")
	x, _ := n.Properties().Get("x")
	out := fmt.Sprintf("%v %v", k, x)
	for _, in := range []bool{false, true} {
		var rows, ends []string
		if err := s.g.Rels().ForEachAdjacentByValidStart(ctx, n.ID(), "LOAD", in,
			storepkg.ValidStartRange{From: math.MinInt64, To: math.MaxInt64}, false, func(r *types.Relationship) bool {
				v, _ := r.Properties().Get("v")
				w, _ := r.Properties().Get("w")
				rows = append(rows, fmt.Sprintf("%v/%v", v, w))
				return true
			}); err != nil {
			t.Fatal(err)
		}
		if err := s.g.Rels().ForEachAdjacentEnd(ctx, n.ID(), "LOAD", in,
			storepkg.ValidStartRange{From: math.MinInt64, To: math.MaxInt64}, false, func(e storepkg.AdjacentEnd) bool {
				ends = append(ends, fmt.Sprint(s.vOf[e.Rel])) // an update starts at the wall clock
				return true
			}); err != nil {
			t.Fatal(err)
		}
		slices.Sort(rows)
		slices.Sort(ends)
		out += fmt.Sprintf(" | %v %v", rows, ends)
	}
	return out
}

// Reads on a store whose flush loop commits beside them show what the same reads show on a store whose flush loop is
// idle, under random writes, deletes and updates, shards closing and reopening and days moving to cold.
func TestReadsBesideTheFlushShowWhatAnIdleStoreShows(t *testing.T) {
	testtier.Slow(t)
	var now atomic.Int64
	now.Store(unitBase.Add(2 * 24 * time.Hour).UnixMilli())
	clock := func() time.Time { return time.UnixMilli(now.Load()).UTC() }
	sides := [2]*viewSide{}
	for i, flush := range []time.Duration{time.Millisecond, time.Hour} {
		g, ts := viewGraph(t, t.TempDir(), flush, clock)
		defer func() { _ = g.Close() }()
		sides[i] = &viewSide{g: g, ts: ts, rels: map[int64]types.RelID{}, vOf: map[types.RelID]int64{}}
	}
	ctx := context.Background()
	rng := rand.New(rand.NewPCG(1, 2))
	var v int64
	reads := 0
	for range 2000 {
		key := fmt.Sprintf("f%d", rng.IntN(200))
		switch op := rng.IntN(100); {
		case op < 45:
			v++
			to := fmt.Sprintf("g%d", rng.IntN(200))
			at := now.Load() - rng.Int64N(5*24*int64(time.Hour/time.Millisecond))
			for _, s := range sides {
				if err := s.g.Tx().RunContext(ctx, func(tx *graphpkg.GraphTx) error {
					a, _, err := tx.GetOrCreateByKey("File", "key", key, nil)
					if err != nil {
						return err
					}
					b, _, err := tx.GetOrCreateByKey("File", "key", to, nil)
					if err != nil {
						return err
					}
					r, err := tx.AddRelationshipByID("LOAD", a.ID(), b.ID(), map[string]any{"tkg_valid_from": at, "v": v, "pad": viewPad})
					if err != nil {
						return err
					}
					s.rels[v], s.vOf[r.ID()] = r.ID(), v
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}
		case op < 55 && v > 0:
			pick := 1 + rng.Int64N(v)
			for _, s := range sides {
				if id, ok := s.rels[pick]; ok {
					if err := s.g.Rels().Delete(ctx, id); err != nil {
						t.Fatal(err)
					}
					delete(s.rels, pick)
				}
			}
		case op < 65 && v > 0:
			pick, w := 1+rng.Int64N(v), rng.Int64()
			for _, s := range sides {
				if id, ok := s.rels[pick]; ok {
					if _, err := s.g.Rels().Update(ctx, id, map[string]any{"w": w}); err != nil {
						t.Fatal(err)
					}
				}
			}
		case op < 70:
			x := rng.Int64()
			for _, s := range sides {
				n, _, err := s.g.Nodes().GetOrCreateByKey(ctx, "File", "key", key, nil)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := s.g.Nodes().Update(ctx, n.ID(), map[string]any{"x": x}); err != nil {
					t.Fatal(err)
				}
			}
		case op < 72:
			for _, s := range sides {
				byStartSeal(s.ts)
			}
		case op < 73:
			now.Add(int64(12 * time.Hour / time.Millisecond))
		default:
			reads++
			if a, b := viewRead(t, sides[0], key), viewRead(t, sides[1], key); a != b {
				t.Fatalf("read %d of %s: %s beside the flush loop, %s with it idle", reads, key, a, b)
			}
		}
	}
	t.Logf("%d reads equal, %d relationships written, clock at %v", reads, v, clock())
}
