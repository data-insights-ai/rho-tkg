package graph_test

import (
	"context"
	"fmt"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/data-insights-ai/rho-tkg/v4/internal/testtier"
	graphpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/tiered"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// unitBase is the first valid start the unit tests write; unitClock lies after their two days.
var (
	unitBase  = time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	unitClock = unitBase.Add(3 * 24 * time.Hour)
)

// unitGraph opens a tiered store on dir with the change log, the by-start adjacency and a unique key on File.
func unitGraph(t *testing.T, dir string) *graphpkg.Graph {
	t.Helper()
	ts, err := tiered.New(tiered.Config{DataDir: dir, RefLabels: []string{"File"},
		ShardWindow: 24 * time.Hour, ShardWindowLocation: time.UTC, ColdAfter: 7 * 24 * time.Hour,
		MintAtValidFrom: true, RelsByMint: true, AdjacencyByValidStart: true, MemTableSize: 16 << 20,
		ChangeLog: true, Clock: func() time.Time { return unitClock }})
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
	return g
}

// unitEdge writes edge i: two keyed nodes found or made, and a relationship on its day.
func unitEdge(tx *graphpkg.GraphTx, i, n int) (types.RelID, error) {
	from, _, err := tx.GetOrCreateByKey("File", "key", fmt.Sprintf("f%d", (i*7919)%500), nil)
	if err != nil {
		return 0, err
	}
	to, _, err := tx.GetOrCreateByKey("File", "key", fmt.Sprintf("g%d", (i*104729)%500), nil)
	if err != nil {
		return 0, err
	}
	at := unitBase.Add(time.Duration(i) * 48 * time.Hour / time.Duration(n)).UnixMilli()
	r, err := tx.AddRelationshipByID("LOAD", from.ID(), to.ID(), map[string]any{"tkg_valid_from": at, "v": int64(i)})
	if err != nil {
		return 0, err
	}
	return r.InternalID(), nil
}

// unitFollow pulls the feed and drops what it read every few milliseconds, as a consumer does, until stop closes.
func unitFollow(g *graphpkg.Graph, stop <-chan struct{}, wg *sync.WaitGroup) {
	defer wg.Done()
	repl := g.Replication()
	var last uint64
	for {
		select {
		case <-stop:
			return
		case <-time.After(5 * time.Millisecond):
		}
		pulled := false
		if err := repl.ForEachChange(last, func(r storepkg.ChangeRecord) bool { last, pulled = r.LSN, true; return true }); err != nil {
			return
		}
		if pulled {
			_ = repl.DropChangesThrough(context.Background(), last)
		}
	}
}

// unitWrite writes n edges in transactions of k beside a follower and answers the writer's wall time.
func unitWrite(t *testing.T, n, k int) time.Duration {
	g := unitGraph(t, t.TempDir())
	defer func() { _ = g.Close() }()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go unitFollow(g, stop, &wg)
	start := time.Now()
	for i := 0; i < n; i += k {
		if err := g.Tx().RunContext(context.Background(), func(tx *graphpkg.GraphTx) error {
			for j := i; j < min(i+k, n); j++ {
				if _, err := unitEdge(tx, j, n); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	took := time.Since(start)
	close(stop)
	wg.Wait()
	return took
}

// The writer's time for N edges does not follow the number of transactions it cuts them into.
func TestWriterTimeDoesNotFollowCommitCount(t *testing.T) {
	testtier.Slow(t)
	const n = 20000
	small, large := time.Duration(math.MaxInt64), time.Duration(math.MaxInt64)
	for range 3 {
		small = min(small, unitWrite(t, n, 100))
		large = min(large, unitWrite(t, n, 10000))
	}
	t.Logf("%d edges: %v in transactions of 100, %v in transactions of 10000", n, small, large)
	if float64(small) > 1.2*float64(large) {
		t.Fatalf("%d edges took %v in transactions of 100 and %v in transactions of 10000: more than 1.2 times", n, small, large)
	}
}

// With a second writer beside it, a reader of the feed after each unit sees every record up to the unit's LSN, in
// order and without a gap, and the next transaction reads the unit's rows.
func TestFeedHoldsEveryRecordUpToCommittedLSN(t *testing.T) {
	testtier.Slow(t)
	g := unitGraph(t, t.TempDir())
	defer func() { _ = g.Close() }()
	const units, per = 200, 20
	ctx := context.Background()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { // the other writer
		defer wg.Done()
		for u := range units {
			if err := g.Tx().RunContext(ctx, func(tx *graphpkg.GraphTx) error {
				for j := range per {
					if _, err := unitEdge(tx, units*per+u*per+j, 2*units*per); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	repl := g.Replication()
	var cursor uint64
	var prev []types.RelID
	for u := range units {
		var made []types.RelID
		lsn, err := g.Tx().RunWithLSN(func(tx *graphpkg.GraphTx) error {
			for _, id := range prev {
				if _, err := tx.GetRelationship(id); err != nil {
					return fmt.Errorf("the previous transaction's relationship %d: %w", id, err)
				}
			}
			for j := range per {
				id, err := unitEdge(tx, u*per+j, 2*units*per)
				if err != nil {
					return err
				}
				made = append(made, id)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("unit %d: %v", u, err)
		}
		if err := repl.ForEachChange(cursor, func(r storepkg.ChangeRecord) bool {
			if r.LSN != cursor+1 {
				t.Fatalf("unit %d: record %d follows %d", u, r.LSN, cursor)
			}
			cursor = r.LSN
			return true
		}); err != nil {
			t.Fatal(err)
		}
		if cursor < lsn {
			t.Fatalf("unit %d returned LSN %d; the feed read after it ends at %d", u, lsn, cursor)
		}
		prev = made
	}
	wg.Wait()
	n := 0
	if err := g.Rels().ForEachAdjacentByValidStart(ctx, mustKey(t, g, "f0"), "LOAD", false, storepkg.ValidStartRange{From: math.MinInt64, To: math.MaxInt64}, false, func(*types.Relationship) bool {
		n++
		return true
	}); err != nil {
		t.Fatal(err)
	}
	if n == 0 {
		t.Fatal("the by-start read of a written node finds no relationship")
	}
}

func mustKey(t *testing.T, g *graphpkg.Graph, key string) types.NodeID {
	t.Helper()
	n, _, err := g.Nodes().GetOrCreateByKey(context.Background(), "File", "key", key, nil)
	if err != nil {
		t.Fatal(err)
	}
	return n.ID()
}
