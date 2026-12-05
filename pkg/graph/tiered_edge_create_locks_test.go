package graph_test

import (
	"bytes"
	"context"
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/data-insights-ai/rho-tkg/v4/internal/testtier"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/tiered"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

var ecDay = time.Date(2026, 3, 10, 0, 0, 0, 0, time.UTC)

// ecOpen opens a tiered store as a consumer's writer has it (in memory when dir is empty): nodes on the reference
// shard, edges on day shards by mint.
func ecOpen(t testing.TB, dir string) (*graph.Graph, *tiered.Store, *atomic.Int64) {
	t.Helper()
	clock := &atomic.Int64{}
	clock.Store(ecDay.Add(12 * time.Hour).UnixMilli())
	st, err := tiered.New(tiered.Config{
		DataDir: dir, InMemory: dir == "", RefLabels: []string{"P", "F", "S", "Ref"}, RefTypes: []string{"STATE"},
		ShardWindow: 24 * time.Hour, ShardWindowLocation: time.UTC,
		MintAtValidFrom: true, RelsByMint: true, AdjacencyByValidStart: true,
		Clock:     func() time.Time { return time.UnixMilli(clock.Load()) },
		ColdAfter: 24 * time.Hour, IdleTimeout: 2 * time.Second, MaxOpenColdShards: 2,
		AdjacencyIndexOnDisk: true, LabelIndexOnDisk: true, PropertyIndexOnDisk: true,
		ChangeLog: true, ChangeLogInMemory: true, DisablePlannerStats: true,
		CacheBudgetBytes: 64 << 20, NoCompression: true,
		BlockCacheSizeFor: func(tiered.BlockCacheOpen) int64 { return 0 },
		MemTableSize:      32 << 20, WarmMemTableSize: 8 << 20, NumMemtables: 2, NumCompactors: 2, TableSizeMultiplier: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	g, err := graph.New(graph.Config{Store: st, UntimedValidStart: graph.UntimedUnbounded})
	if err != nil {
		t.Fatal(err)
	}
	for _, l := range []string{"P", "F", "S"} {
		if err := g.Constraints().CreateUnique(context.Background(), l, "key"); err != nil {
			t.Fatal(err)
		}
	}
	return g, st, clock
}

// ecGoroutine is the calling goroutine's number.
func ecGoroutine() string {
	b := make([]byte, 32)
	b = b[:runtime.Stack(b, false)]
	return string(bytes.Fields(b)[1])
}

// TestEdgeCreateShardLockTakes: an edge create between two reference nodes takes the reference shard's lock at most
// twice, shared, and the day shard's once, for the first create and after many.
func TestEdgeCreateShardLockTakes(t *testing.T) {
	g, st, _ := ecOpen(t, "")
	defer func() { _ = g.Close() }()
	ctx := context.Background()
	at := ecDay.Add(time.Hour).UnixMilli()
	const nodes = 2_000
	var ps, fs []types.NodeID
	if err := g.Tx().RunContext(ctx, func(tx *graph.GraphTx) error {
		for j := range nodes {
			p, _, err := tx.GetOrCreateByKey("P", "key", fmt.Sprintf("p%d", j), nil)
			if err != nil {
				return err
			}
			f, _, err := tx.GetOrCreateByKey("F", "key", fmt.Sprintf("f%d", j), nil)
			if err != nil {
				return err
			}
			ps, fs = append(ps, p.ID()), append(fs, f.ID())
		}
		_, err := tx.AddRelationshipByID("E", ps[0], fs[0], map[string]any{"tkg_valid_from": at})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	// count runs one edge create in a transaction and counts the takes of each shard's lock on its goroutine.
	count := func(t *testing.T, from, to types.NodeID, x int) (refShared, refAlone, dayShared, dayAlone int64) {
		t.Helper()
		var rs, ra, ds, da atomic.Int64
		me := ecGoroutine()
		hook := func(shared, alone *atomic.Int64) func(bool) {
			return func(write bool) {
				if ecGoroutine() != me {
					return
				}
				if write {
					alone.Add(1)
				} else {
					shared.Add(1)
				}
			}
		}
		tx, err := g.Tx().Begin()
		if err != nil {
			t.Fatal(err)
		}
		r1 := st.RefShardForTest().SetShardLockHookForTest(hook(&rs, &ra))
		r2 := st.HotShardForTest().Store().SetShardLockHookForTest(hook(&ds, &da))
		_, err = tx.AddRelationshipByID("E", from, to, map[string]any{"tkg_valid_from": at + int64(x)})
		r1()
		r2()
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		return rs.Load(), ra.Load(), ds.Load(), da.Load()
	}
	check := func(t *testing.T, name string, from, to types.NodeID, x int) {
		t.Helper()
		rs, ra, ds, da := count(t, from, to, x)
		if rs > 2 || ra > 0 || ds > 1 || da > 0 {
			t.Errorf("%s: reference shard %d shared and %d alone, day shard %d shared and %d alone; want at most 2 shared on the reference shard and the row's one take shared on the day shard",
				name, rs, ra, ds, da)
		}
	}
	write := func(t *testing.T, n int) {
		t.Helper()
		for j := 0; j < n; j += 1_000 {
			if err := g.Tx().RunContext(ctx, func(tx *graph.GraphTx) error {
				for x := j; x < min(j+1_000, n); x++ {
					if _, err := tx.AddRelationshipByID("E", ps[x%nodes], fs[(x*7)%nodes], map[string]any{"tkg_valid_from": at + int64(x)}); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
	}
	check(t, "first create, ends never hashed", ps[1], fs[1], 1)
	check(t, "second create on the same ends", ps[1], fs[1], 2)
	write(t, 1_000)
	check(t, "after 1,000 creates", ps[3], fs[5], 3)
	t.Run("after 100,000 creates", func(t *testing.T) {
		testtier.Slow(t)
		write(t, 100_000)
		check(t, "after 100,000 creates, known ends", ps[3], fs[5], 4)
		check(t, "after 100,000 creates, other ends", ps[1_999], fs[1_998], 5)
	})
}
