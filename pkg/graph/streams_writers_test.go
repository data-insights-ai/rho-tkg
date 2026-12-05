package graph_test

import (
	"context"
	"fmt"
	"math"
	"os"
	"runtime"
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

// A generated graph for several writers: each writer owns swOwn P nodes and
// adds new ones as it goes, and every writer creates the same swHubs H nodes by
// key, so a hub is made once by whichever writer comes first. An E edge joins
// two nodes of one writer, a T edge ends at a hub; the edges lie on two days.
const (
	swOwn  = 200
	swHubs = 16
)

var swDay = time.Date(2026, 3, 10, 0, 0, 0, 0, time.UTC)

// swOpen opens a new store of day shards on dir with the given write streams
// (0: one store).
func swOpen(t *testing.T, dir string, streams int) *graphpkg.Graph {
	t.Helper()
	g, _ := swOpenStore(t, dir, streams)
	return g
}

// swOpenStore is swOpen with the store below the graph.
func swOpenStore(t *testing.T, dir string, streams int) (*graphpkg.Graph, *tiered.Store) {
	t.Helper()
	st, err := tiered.New(tiered.Config{
		DataDir: dir, RefLabels: []string{"P", "H"},
		ShardWindow: 24 * time.Hour, ShardWindowLocation: time.UTC,
		MintAtValidFrom: true, RelsByMint: true, AdjacencyByValidStart: true,
		Clock:     func() time.Time { return swDay.Add(36 * time.Hour) },
		ColdAfter: 40 * 24 * time.Hour, IdleTimeout: 2 * time.Second, MaxOpenColdShards: 2,
		AdjacencyIndexOnDisk: true, LabelIndexOnDisk: true, PropertyIndexOnDisk: true,
		DisablePlannerStats: true, CacheBudgetBytes: 64 << 20, NoCompression: true,
		BlockCacheSizeFor: func(tiered.BlockCacheOpen) int64 { return 0 },
		MemTableSize:      32 << 20, WarmMemTableSize: 8 << 20, NumMemtables: 2, NumCompactors: 2, TableSizeMultiplier: 1,
		Streams: streams,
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
		if err := g.Constraints().CreateUnique(context.Background(), l, "key"); err != nil {
			_ = g.Close()
			t.Fatal(err)
		}
	}
	return g, st
}

// swWrite writes the generated graph of k writers and lines edges per writer,
// writer i on stream i of streams when the store has them, and returns the
// edges written per second.
func swWrite(t *testing.T, g *graphpkg.Graph, k, streams, lines int) float64 {
	t.Helper()
	errs := make([]error, k)
	var wg sync.WaitGroup
	t0 := time.Now()
	for i := range k {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx := context.Background()
			if streams > 1 {
				ctx = storepkg.WithStream(ctx, i%streams)
			}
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
			own, hubs := make([]types.NodeID, swOwn), make([]types.NodeID, swHubs)
			for j := range own {
				own[j] = node("P", "w"+strconv.Itoa(i)+"|p"+strconv.Itoa(j))
			}
			for j := range hubs {
				hubs[j] = node("H", "hub"+strconv.Itoa(j))
			}
			for x := 0; x < lines && errs[i] == nil; x++ {
				from := own[x%swOwn]
				if x%8 == 0 {
					from = node("P", "w"+strconv.Itoa(i)+"|n"+strconv.Itoa(x))
				}
				typ, to := "E", own[(x*7+1)%swOwn]
				if x%4 == 1 {
					typ, to = "T", hubs[(x*13+i)%swHubs]
				}
				at := swDay.Add(time.Duration(x%2)*24*time.Hour).UnixMilli() + int64(x*k+i)
				props := map[string]any{"tkg_valid_from": at, "rec": "r" + strconv.Itoa(i) + "-" + strconv.Itoa(x)}
				if _, err := g.Rels().AddByID(ctx, typ, from, to, props); err != nil {
					errs[i] = err
				}
			}
		}()
	}
	wg.Wait()
	wall := time.Since(t0)
	for _, err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	return float64(k*lines) / wall.Seconds()
}

// swRead reads the whole graph back by its keys, one sorted line per node and
// per edge seen from each of its ends, a node's edges in the order of their
// valid start.
func swRead(t *testing.T, g *graphpkg.Graph) []string {
	t.Helper()
	ctx := context.Background()
	keys := map[types.NodeID]string{}
	var out []string
	for _, label := range []string{"P", "H", "V"} { // V: the event nodes of ptWrite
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

// swGraph writes the generated graph into a new store and reads it back.
func swGraph(t *testing.T, k, streams, lines int) []string {
	t.Helper()
	g := swOpen(t, t.TempDir(), streams)
	defer func() { _ = g.Close() }()
	swWrite(t, g, k, streams, lines)
	return swRead(t, g)
}

// Writers on their own streams, and more writers than streams, leave the graph
// one writer leaves on one store: every node once, every edge at both its ends
// in the order of its valid start, read by key and by ID.
func TestStreams_WritersLeaveTheGraphOfOneStore(t *testing.T) {
	testtier.Slow(t)
	const k, lines = 4, 600
	want := swGraph(t, k, 0, lines)
	if len(want) < k*lines {
		t.Fatalf("one store reads %d lines of the graph, want at least %d", len(want), k*lines)
	}
	for _, streams := range []int{k, 2} {
		got := swGraph(t, k, streams, lines)
		if !slices.Equal(got, want) {
			for i := range min(len(got), len(want)) {
				if got[i] != want[i] {
					t.Fatalf("%d writers on %d streams: %d lines against %d of one store, the first that differs:\n got %s\nwant %s", k, streams, len(got), len(want), got[i], want[i])
				}
			}
			t.Fatalf("%d writers on %d streams: %d lines of the graph, one store %d", k, streams, len(got), len(want))
		}
	}
}

// The entity caches are the store's, not each stream's: after the same writes
// and a flush, eight streams keep at most 1.2 times the rows one store keeps.
func TestStreams_CachesHoldWhatOneStoreHolds(t *testing.T) {
	testtier.Slow(t)
	kept := func(streams int) int {
		g, st := swOpenStore(t, t.TempDir(), streams)
		defer func() { _ = g.Close() }()
		swWrite(t, g, 8, streams, 6000)
		if err := st.Flush(); err != nil {
			t.Fatal(err)
		}
		rows, err := g.Tier().EntityCacheStats()
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for _, r := range rows {
			n += r.Nodes.CleanEntries + r.Nodes.DirtyEntries + r.Rels.CleanEntries + r.Rels.DirtyEntries
		}
		return n
	}
	one, eight := kept(0), kept(8)
	if one == 0 || float64(eight) > 1.2*float64(one) {
		t.Errorf("eight streams keep %d rows in their caches, one store %d; want at most 1.2 times", eight, one)
	}
}

// Eight writers on a stream each write at least three times as fast as one
// writer on one store; the rate of eight writers on one store is printed
// beside it. RHO_MEASURE_DIR names where the stores lie, such as a tmpfs.
func TestStreams_EightWritersWriteThreeTimesOneStore(t *testing.T) {
	testtier.Slow(t)
	if isRaceEnabled() || runtime.GOMAXPROCS(0) < 8 {
		t.Skip("a rate, on eight threads without the race detector")
	}
	const k, edges, rounds, bar = 8, 640_000, 2, 3.0
	rate := func(writers, streams int) float64 {
		dir := t.TempDir()
		if d := os.Getenv("RHO_MEASURE_DIR"); d != "" {
			var err error
			if dir, err = os.MkdirTemp(d, "streams-writers-"); err != nil {
				t.Fatal(err)
			}
			defer func() { _ = os.RemoveAll(dir) }()
		}
		g := swOpen(t, dir, streams)
		defer func() { _ = g.Close() }()
		return swWrite(t, g, writers, streams, edges/writers)
	}
	rate(1, 0) // warms the process, not counted
	var one, eight, onStreams float64
	for r := range rounds {
		one, eight, onStreams = max(one, rate(1, 0)), max(eight, rate(k, 0)), max(onStreams, rate(k, k))
		load, _ := os.ReadFile("/proc/loadavg")
		t.Logf("round %d, best so far: one store %.0f edges/s with one writer, %.0f with eight; eight streams %.0f (load %s)", r, one, eight, onStreams, strings.SplitN(string(load), " ", 2)[0])
	}
	t.Logf("eight writers on eight streams: %.2f times one writer on one store, %.2f times eight writers on one store", onStreams/one, onStreams/eight)
	if onStreams < bar*one {
		t.Errorf("eight writers on eight streams write %.0f edges/s, %.2f times one writer's %.0f on one store; want at least %.1f times", onStreams, onStreams/one, one, bar)
	}
}
