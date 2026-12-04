package graph_test

// A read of a node's edges by valid start while the node's day entry is both pending in the global index and in
// its store.

import (
	"context"
	"math"
	"strings"
	"testing"
	"time"

	graphpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/tiered"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

var dayEntryBase = time.Date(2026, 6, 2, 3, 0, 0, 0, time.UTC)

// dayEntryGraph opens a tiered store of day shards with the ordered adjacency and no flush tick.
func dayEntryGraph(t *testing.T, dir string) *graphpkg.Graph {
	t.Helper()
	ts, err := tiered.New(tiered.Config{DataDir: dir, RefLabels: []string{"Channel", "Port"},
		ShardWindow: 24 * time.Hour, ShardWindowLocation: time.UTC, MintAtValidFrom: true, RelsByMint: true,
		AdjacencyByValidStart: true, Clock: func() time.Time { return dayEntryBase.Add(6 * time.Hour) },
		ColdAfter: 24 * time.Hour, AdjacencyIndexOnDisk: true, LabelIndexOnDisk: true, PropertyIndexOnDisk: true,
		ChangeLog: true, FlushInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	g, err := graphpkg.New(graphpkg.Config{Store: ts, UntimedValidStart: graphpkg.UntimedUnbounded})
	if err != nil {
		_ = ts.Close()
		t.Fatal(err)
	}
	for _, l := range []string{"Channel", "Port"} {
		if err := g.Constraints().CreateUnique(context.Background(), l, "key"); err != nil && !strings.Contains(err.Error(), "already exists") {
			t.Fatal(err)
		}
	}
	return g
}

// dayEntryAdd writes, in one transaction, one edge per named channel, starting at the given second.
func dayEntryAdd(t *testing.T, g *graphpkg.Graph, second int, channels ...string) {
	t.Helper()
	if err := g.Tx().RunContext(context.Background(), func(tx *graphpkg.GraphTx) error {
		port, _, err := tx.GetOrCreateByKey("Port", "key", "p", nil)
		if err != nil {
			return err
		}
		for _, c := range channels {
			ch, _, err := tx.GetOrCreateByKey("Channel", "key", c, nil)
			if err != nil {
				return err
			}
			if _, err := tx.AddRelationshipByID("TRY", ch.ID(), port.ID(), map[string]any{"tkg_valid_from": dayEntryBase.Add(time.Duration(second) * time.Second).UnixMilli()}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// dayEntryRead reads the channel's edges by valid start and answers how many it handed out and how many of them twice.
func dayEntryRead(t *testing.T, g *graphpkg.Graph, channel string, down bool) (edges, twice int) {
	t.Helper()
	ctx := context.Background()
	ch, _, err := g.Nodes().GetOrCreateByKey(ctx, "Channel", "key", channel, nil)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[types.RelID]bool{}
	if err := g.Rels().ForEachAdjacentByValidStart(ctx, ch.ID(), "TRY", false, storepkg.ValidStartRange{From: math.MinInt64, To: math.MaxInt64}, down, func(r *types.Relationship) bool {
		edges++
		if seen[r.ID()] {
			twice++
		}
		seen[r.ID()] = true
		return true
	}); err != nil {
		t.Fatal(err)
	}
	return edges, twice
}

// After a reopen the store has forgotten which day entries it wrote, so the next edge of the channel puts its day
// entry again: until the next flush it is pending and in the index's store.
func TestReadByValidStartHandsOutEachEdgeOnceWhileItsDayEntryIsPending(t *testing.T) {
	dir := t.TempDir()
	g := dayEntryGraph(t, dir)
	for s := range 5 {
		dayEntryAdd(t, g, s, "c")
	}
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
	g = dayEntryGraph(t, dir)
	defer g.Close()
	dayEntryAdd(t, g, 5, "c")
	upEdges, upTwice := dayEntryRead(t, g, "c", false)
	downEdges, downTwice := dayEntryRead(t, g, "c", true)
	t.Logf("6 edges written; ascending read: %d handed out, %d twice; descending read: %d handed out, %d twice", upEdges, upTwice, downEdges, downTwice)
	if _, err := g.Replication().LastCommittedLSN(); err != nil { // flushes the store
		t.Fatal(err)
	}
	e, tw := dayEntryRead(t, g, "c", true)
	t.Logf("after a flush the descending read hands out %d, %d twice", e, tw)
	if upEdges != 6 || upTwice != 0 || downEdges != 6 || downTwice != 0 {
		t.Fatalf("ascending %d edges (%d twice), descending %d edges (%d twice): want 6 edges, none twice", upEdges, upTwice, downEdges, downTwice)
	}
}

// A node's day entries that are only pending are read in pages of 2, 4, ...: the entry a page ends at is not
// taken again by the next page.
func TestReadByValidStartHandsOutEachEdgeOnceOverPagesOfPendingDayEntries(t *testing.T) {
	for _, days := range []int{3, 5, 9} {
		g := dayEntryGraph(t, t.TempDir())
		for d := range days {
			dayEntryAdd(t, g, -d*24*3600, "c")
		}
		upEdges, upTwice := dayEntryRead(t, g, "c", false)
		downEdges, downTwice := dayEntryRead(t, g, "c", true)
		if err := g.Close(); err != nil {
			t.Fatal(err)
		}
		if upEdges != days || upTwice != 0 || downEdges != days || downTwice != 0 {
			t.Errorf("%d days of one edge: ascending %d edges (%d twice), descending %d edges (%d twice): want %d, none twice", days, upEdges, upTwice, downEdges, downTwice, days)
		}
	}
}
