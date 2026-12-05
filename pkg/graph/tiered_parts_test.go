package graph_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/data-insights-ai/rho-tkg/v4/internal/testtier"
	graphpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/tiered"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// A generated graph for several writers: each writer owns ptOwn P nodes and
// adds new ones as it goes, and every writer creates the same ptHubs H nodes by
// key, so a hub is made once by whichever writer comes first. An E edge joins
// two nodes of one writer, a T edge ends at a hub; the edges lie on two days.
const (
	ptOwn  = 200
	ptHubs = 16
)

var ptDay = time.Date(2026, 3, 10, 0, 0, 0, 0, time.UTC)

// ptOpen opens a store of day shards on dir, new or again, with a day written in up to parts parts.
func ptOpen(t *testing.T, dir string, parts int) (*graphpkg.Graph, *tiered.Store) {
	t.Helper()
	return ptOpenSized(t, dir, parts, 32<<20)
}

// ptOpenSized is ptOpen with the reference shard's write buffer of memTable bytes.
func ptOpenSized(t *testing.T, dir string, parts int, memTable int64) (*graphpkg.Graph, *tiered.Store) {
	t.Helper()
	st, err := tiered.New(tiered.Config{
		DataDir: dir, RefLabels: []string{"P", "H"},
		ShardWindow: 24 * time.Hour, ShardWindowLocation: time.UTC,
		MintAtValidFrom: true, RelsByMint: true, AdjacencyByValidStart: true,
		Clock:     func() time.Time { return ptDay.Add(36 * time.Hour) },
		ColdAfter: 40 * 24 * time.Hour, IdleTimeout: 2 * time.Second, MaxOpenColdShards: 2,
		AdjacencyIndexOnDisk: true, LabelIndexOnDisk: true, PropertyIndexOnDisk: true,
		DisablePlannerStats: true, CacheBudgetBytes: 64 << 20, NoCompression: true,
		BlockCacheSizeFor: func(tiered.BlockCacheOpen) int64 { return 0 },
		MemTableSize:      memTable, WarmMemTableSize: 8 << 20, NumMemtables: 2, NumCompactors: 2, TableSizeMultiplier: 1,
		Parts: parts,
	})
	if err != nil {
		t.Fatal(err)
	}
	g, err := graphpkg.New(graphpkg.Config{Store: st, UntimedValidStart: graphpkg.UntimedUnbounded})
	if err != nil {
		_ = st.Close()
		t.Fatal(err)
	}
	for _, l := range []string{"P", "H"} {
		if err := g.Constraints().CreateUnique(context.Background(), l, "key"); err != nil && !errors.Is(err, graphpkg.ErrUniqueConstraintExists) {
			_ = g.Close()
			t.Fatal(err)
		}
	}
	return g, st
}

// ptWrite writes the generated graph with k writers, each named by store.WithWriter, and an event node with every
// eighth edge.
func ptWrite(t *testing.T, g *graphpkg.Graph, k, lines int) {
	t.Helper()
	ptWriteLines(t, g, k, 0, lines)
}

// ptWriteLines is ptWrite of each writer's lines from to to.
func ptWriteLines(t *testing.T, g *graphpkg.Graph, k, from, to int) {
	t.Helper()
	errs := make([]error, k)
	var wg sync.WaitGroup
	for i := range k {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx := storepkg.WithWriter(context.Background(), i)
			node := func(label, key string) types.NodeID {
				n, _, err := g.Nodes().GetOrCreateByKey(ctx, label, "key", key, nil)
				if err != nil && errs[i] == nil {
					errs[i] = err
				}
				if n == nil {
					return 0
				}
				return n.ID()
			}
			own, hubs := make([]types.NodeID, ptOwn), make([]types.NodeID, ptHubs)
			for j := range own {
				own[j] = node("P", "w"+strconv.Itoa(i)+"|p"+strconv.Itoa(j))
			}
			for j := range hubs {
				hubs[j] = node("H", "hub"+strconv.Itoa(j))
			}
			for x := from; x < to && errs[i] == nil; x++ {
				at := ptDay.Add(time.Duration(x%2)*24*time.Hour).UnixMilli() + int64(x*k+i)
				from := own[x%ptOwn]
				if x%8 == 0 {
					if _, err := g.Nodes().Add(ctx, []string{"V"}, map[string]any{"key": "w" + strconv.Itoa(i) + "|v" + strconv.Itoa(x), "tkg_valid_from": at}); err != nil {
						errs[i] = err
						return
					}
					from = node("P", "w"+strconv.Itoa(i)+"|n"+strconv.Itoa(x))
				}
				typ, to := "E", own[(x*7+1)%ptOwn]
				if x%4 == 1 {
					typ, to = "T", hubs[(x*13+i)%ptHubs]
				}
				props := map[string]any{"tkg_valid_from": at, "rec": "r" + strconv.Itoa(i) + "-" + strconv.Itoa(x)}
				if _, err := g.Rels().AddByID(ctx, typ, from, to, props); err != nil {
					errs[i] = err
				}
			}
		}()
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
}

// Writers in parts of a day leave the graph one part leaves, before and after a reopen: every node once, every
// edge at both its ends in the order of its valid start, read by key and by ID.
func TestParts_WritersLeaveTheGraphOfOnePart(t *testing.T) {
	testtier.Slow(t)
	const k, lines = 12, 120
	graphOf := func(parts int) ([]string, []string) {
		dir := t.TempDir()
		g, st := ptOpen(t, dir, parts)
		ptWrite(t, g, k, lines)
		got := ptRead(t, g)
		names := st.EventShardNamesForTest()
		if err := g.Close(); err != nil {
			t.Fatal(err)
		}
		g, _ = ptOpen(t, dir, parts)
		defer func() { _ = g.Close() }()
		if again := ptRead(t, g); !slices.Equal(again, got) {
			t.Fatalf("%d parts: %d lines after a reopen, %d before", parts, len(again), len(got))
		}
		return got, names
	}
	want, _ := graphOf(1)
	if len(want) < k*lines {
		t.Fatalf("one part reads %d lines of the graph, want at least %d", len(want), k*lines)
	}
	got, names := graphOf(3)
	if !slices.ContainsFunc(names, func(n string) bool { return strings.Contains(n, ".p02") }) {
		t.Fatalf("three parts for %d writers made the shards %v, none a third part", k, names)
	}
	if !slices.Equal(got, want) {
		for i := range min(len(got), len(want)) {
			if got[i] != want[i] {
				t.Fatalf("three parts: %d lines against %d of one part, the first that differs:\n got %s\nwant %s", len(got), len(want), got[i], want[i])
			}
		}
		t.Fatalf("three parts: %d lines of the graph, one part %d", len(got), len(want))
	}
}

// Writers in two parts that stop, reopen the store and go on leave the graph of one unbroken run.
func TestParts_StopReopenContinueIsOneRun(t *testing.T) {
	testtier.Slow(t)
	const k, lines = 8, 40
	dir := t.TempDir()
	g, _ := ptOpen(t, dir, 2)
	ptWrite(t, g, k, lines)
	want := ptRead(t, g)
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
	dir = t.TempDir()
	g, _ = ptOpen(t, dir, 2)
	ptWriteLines(t, g, k, 0, lines/2)
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
	g, _ = ptOpen(t, dir, 2)
	defer func() { _ = g.Close() }()
	ptWriteLines(t, g, k, lines/2, lines)
	if got := ptRead(t, g); !slices.Equal(got, want) {
		t.Fatalf("stopped and reopened: %d lines of the graph, one run %d", len(got), len(want))
	}
}

// ptRead reads the whole graph back by its keys, one sorted line per node and
// per edge seen from each of its ends, a node's edges in the order of their
// valid start.
func ptRead(t *testing.T, g *graphpkg.Graph) []string {
	t.Helper()
	ctx := context.Background()
	keys := map[types.NodeID]string{}
	var out []string
	for _, label := range []string{"P", "H", "V"} { // V: the event nodes
		nodes, err := g.Nodes().ByLabel(label, storepkg.QueryOpts{})
		if err != nil {
			t.Fatal(err)
		}
		for i, n := range nodes {
			if i > 0 && n.ID() <= nodes[i-1].ID() {
				t.Fatalf("the %s nodes are not read in the order of their IDs: %d after %d", label, n.ID(), nodes[i-1].ID())
			}
			key, _ := n.GetProperty("key")
			if _, twice := keys[n.ID()]; twice {
				t.Fatalf("node %v read twice", key)
			}
			keys[n.ID()] = label + ":" + fmt.Sprint(key)
			out = append(out, "node "+keys[n.ID()])
		}
	}
	all := storepkg.ValidStartRange{From: math.MinInt64, To: math.MaxInt64}
	for id, key := range keys {
		for _, typ := range []string{"E", "T"} {
			for _, incoming := range []bool{false, true} {
				place := 0
				err := g.Rels().ForEachAdjacentByValidStart(ctx, id, typ, incoming, all, false, func(r *types.Relationship) bool {
					got, err := g.Rels().Get(ctx, r.ID())
					if err != nil || got.StartNodeID() != r.StartNodeID() || got.EndNodeID() != r.EndNodeID() {
						t.Errorf("edge %d by its ID: %v", r.ID(), err)
					}
					from, _, _ := r.ValidRange()
					rec, _ := r.GetProperty("rec")
					out = append(out, fmt.Sprintf("edge at %s incoming %v place %06d: %s %s -> %s at %d rec %v",
						key, incoming, place, typ, keys[r.StartNodeID()], keys[r.EndNodeID()], from, rec))
					place++
					return true
				})
				if err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	for _, typ := range []string{"E", "T"} {
		n, err := g.Rels().CountByType(typ)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, fmt.Sprintf("count %s %d", typ, n))
	}
	slices.Sort(out)
	return out
}
