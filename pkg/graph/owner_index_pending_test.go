package graph_test

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/data-insights-ai/rho-tkg/v4/internal/testtier"
	graphpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/tiered"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// pendingIndexGraph opens the by-start fixture's tiered store on dir with no
// background flush, so nothing reaches the global index until a flush.
func pendingIndexGraph(t *testing.T, dir string) *graphpkg.Graph {
	t.Helper()
	ts, err := tiered.New(tiered.Config{DataDir: dir, RefLabels: []string{"File", "Proc"},
		ShardWindow: 24 * time.Hour, ShardWindowLocation: time.UTC, ColdAfter: 48 * time.Hour,
		MintAtValidFrom: true, RelsByMint: true, AdjacencyByValidStart: true, MemTableSize: 8 << 20,
		FlushInterval: 1<<63 - 1, Clock: func() time.Time { return byStartClock }})
	if err != nil {
		t.Fatal(err)
	}
	g, err := graphpkg.New(graphpkg.Config{SnowflakeNodeID: 1, UntimedValidStart: graphpkg.UntimedUnbounded, Store: ts})
	if err != nil {
		_ = ts.Close()
		t.Fatal(err)
	}
	return g
}

// TestGlobalIndex_EntriesReadBeforeAnyFlush: a claim is found right after
// its create, in the same transaction and from another goroutine, and a
// day entry by the by-start read right after its write, while no batch has
// written either; after a reopen both are found.
func TestGlobalIndex_EntriesReadBeforeAnyFlush(t *testing.T) {
	testtier.Slow(t)
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	g := pendingIndexGraph(t, dir)
	if err := g.Constraints().CreateUnique(ctx, "File", "key"); err != nil {
		t.Fatal(err)
	}
	stats := func(g *graphpkg.Graph) tiered.ShardAccessStats {
		t.Helper()
		st, err := g.Tier().ShardAccessStats()
		if err != nil {
			t.Fatal(err)
		}
		return st
	}
	before := stats(g).OwnerIndexBatches
	var file types.NodeID
	if err := g.Tx().RunContext(ctx, func(tx *graphpkg.GraphTx) error {
		n, created, err := tx.GetOrCreateByKey("File", "key", "a", nil)
		if err != nil || !created {
			t.Fatalf("first GetOrCreateByKey: created %v, %v", created, err)
		}
		again, created, err := tx.GetOrCreateByKey("File", "key", "a", nil)
		if err != nil || created || again.ID() != n.ID() {
			t.Fatalf("GetOrCreateByKey again in the transaction: %v, created %v, %v; want %d found", again, created, err, n.ID())
		}
		file = n.ID()
		p, err := tx.AddNode([]string{"Proc"}, nil)
		if err != nil {
			return err
		}
		_, err = tx.AddRelationshipByID("LOAD", p.ID(), file, map[string]any{"tkg_valid_from": int64(byStartAt(1005))})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	type found struct {
		id      types.NodeID
		created bool
		err     error
	}
	ch := make(chan found)
	go func() {
		n, created, err := g.Nodes().GetOrCreateByKey(ctx, "File", "key", "a", nil)
		var id types.NodeID
		if n != nil {
			id = n.ID()
		}
		ch <- found{id, created, err}
	}()
	if f := <-ch; f.err != nil || f.created || f.id != file {
		t.Fatalf("GetOrCreateByKey from another goroutine: %d, created %v, %v; want %d found", f.id, f.created, f.err, file)
	}
	days := func(g *graphpkg.Graph) int {
		t.Helper()
		n := 0
		if err := g.Rels().ForEachAdjacentByValidStart(ctx, file, "LOAD", true, storepkg.ValidStartRange{From: math.MinInt64, To: math.MaxInt64}, false, func(*types.Relationship) bool {
			n++
			return true
		}); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if n := days(g); n != 1 {
		t.Fatalf("by-start read right after the write: %d rows, want 1", n)
	}
	if got := stats(g).OwnerIndexBatches - before; got != 0 {
		t.Fatalf("%d index batches before any flush, want 0: the reads must be answered from the pending entries", got)
	}
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
	g = pendingIndexGraph(t, dir)
	defer func() { _ = g.Close() }()
	n, created, err := g.Nodes().GetOrCreateByKey(ctx, "File", "key", "a", nil)
	if err != nil || created || n.ID() != file {
		t.Fatalf("GetOrCreateByKey after the reopen: %v, created %v, %v; want %d found", n, created, err, file)
	}
	if n := days(g); n != 1 {
		t.Fatalf("by-start read after the reopen: %d rows, want 1", n)
	}
}
