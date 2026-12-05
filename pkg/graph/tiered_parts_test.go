package graph_test

import (
	"context"
	"errors"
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

// ptOpen opens the store of swOpen on dir, new or again, with a day written in up to parts parts.
func ptOpen(t *testing.T, dir string, parts int) (*graphpkg.Graph, *tiered.Store) {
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

// ptWrite writes swWrite's graph with k writers, each named by store.WithWriter, and an event node with every
// eighth edge.
func ptWrite(t *testing.T, g *graphpkg.Graph, k, lines int) {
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
			own, hubs := make([]types.NodeID, swOwn), make([]types.NodeID, swHubs)
			for j := range own {
				own[j] = node("P", "w"+strconv.Itoa(i)+"|p"+strconv.Itoa(j))
			}
			for j := range hubs {
				hubs[j] = node("H", "hub"+strconv.Itoa(j))
			}
			for x := 0; x < lines && errs[i] == nil; x++ {
				at := swDay.Add(time.Duration(x%2)*24*time.Hour).UnixMilli() + int64(x*k+i)
				from := own[x%swOwn]
				if x%8 == 0 {
					if _, err := g.Nodes().Add(ctx, []string{"V"}, map[string]any{"key": "w" + strconv.Itoa(i) + "|v" + strconv.Itoa(x), "tkg_valid_from": at}); err != nil {
						errs[i] = err
						return
					}
					from = node("P", "w"+strconv.Itoa(i)+"|n"+strconv.Itoa(x))
				}
				typ, to := "E", own[(x*7+1)%swOwn]
				if x%4 == 1 {
					typ, to = "T", hubs[(x*13+i)%swHubs]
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
		got := swRead(t, g)
		names := st.EventShardNamesForTest()
		if err := g.Close(); err != nil {
			t.Fatal(err)
		}
		g, _ = ptOpen(t, dir, parts)
		defer func() { _ = g.Close() }()
		if again := swRead(t, g); !slices.Equal(again, got) {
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
