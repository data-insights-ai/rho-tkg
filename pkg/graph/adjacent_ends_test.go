package graph_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/data-insights-ai/rho-tkg/v4/internal/testtier"
	graphpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/tiered"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// A node's relationships of a type the store names in edge entries, read from the entries: for relationships
// on closed days, 1 and 16 days back, the read opens no shard and names the relationships, starts and other
// ends the row read gives, which opens the days; a type without entries is refused.
func TestAdjacentEnds_NameTheRowsAndOpenNoClosedDay(t *testing.T) {
	testtier.Slow(t)
	ts, err := tiered.New(tiered.Config{DataDir: t.TempDir(), RefLabels: []string{"File", "Proc"},
		ShardWindow: 24 * time.Hour, ShardWindowLocation: time.UTC, ColdAfter: 48 * time.Hour,
		MintAtValidFrom: true, RelsByMint: true, AdjacencyByValidStart: true, EdgeEntryTypes: []string{"CHILD"}, MemTableSize: 8 << 20,
		Clock: func() time.Time { return byStartClock }})
	if err != nil {
		t.Fatal(err)
	}
	g, err := graphpkg.New(graphpkg.Config{SnowflakeNodeID: 1, UntimedValidStart: graphpkg.UntimedUnbounded, AllowReset: true, Store: ts})
	if err != nil {
		t.Fatal(errors.Join(err, ts.Close()))
	}
	t.Cleanup(func() { _ = g.Close() })
	w := byStartOn(t, g, func() { byStartSeal(ts) }, func() { byStartSeal(ts) })
	var parents [3]types.NodeID
	w.tx(t, func(tx *graphpkg.GraphTx) error {
		for i, d := range []int{2, 2, 17} {
			p, err := tx.AddNode([]string{"Proc"}, nil)
			if err != nil {
				return err
			}
			parents[i] = p.ID()
			for _, typ := range []string{"CHILD", "LOAD"} {
				if _, err := tx.AddRelationshipByID(typ, p.ID(), w.hub, map[string]any{"tkg_valid_from": int64(byStartDay(d, 3+i))}); err != nil {
					return err
				}
			}
		}
		return nil
	})
	type row struct {
		rel   types.RelID
		start types.Instant
		other types.NodeID
	}
	say := func(rows []row) string {
		var s []string
		for _, r := range rows {
			s = append(s, fmt.Sprintf("%d@%d<-%d", r.rel, r.start, r.other))
		}
		return fmt.Sprint(s)
	}
	for _, c := range []struct {
		name   string
		starts storepkg.ValidStartRange
		desc   bool
		want   []types.NodeID
	}{
		{"every start", storepkg.ValidStartRange{From: math.MinInt64, To: math.MaxInt64}, false, parents[:]},
		{"the latest first", storepkg.ValidStartRange{From: math.MinInt64, To: math.MaxInt64}, true, []types.NodeID{parents[2], parents[1], parents[0]}},
		{"up to day 10", storepkg.ValidStartRange{From: math.MinInt64, To: byStartDay(10, 0)}, true, []types.NodeID{parents[1], parents[0]}},
		{"from day 10", storepkg.ValidStartRange{From: byStartDay(10, 0), To: math.MaxInt64}, false, parents[2:]},
	} {
		w.seal()
		before := ts.ShardAccessStats().ColdOpens
		var byRow []row
		if err := g.Rels().ForEachAdjacentByValidStart(context.Background(), w.hub, "CHILD", true, c.starts, c.desc, func(r *types.Relationship) bool {
			byRow = append(byRow, row{r.ID(), types.Instant(r.EffectiveValidFrom()), r.StartNodeID()})
			return true
		}); err != nil {
			t.Fatal(err)
		}
		rowOpens := ts.ShardAccessStats().ColdOpens - before
		w.seal()
		before = ts.ShardAccessStats().ColdOpens
		ctx, meter := storepkg.WithReadBudget(context.Background(), storepkg.ReadBudget{})
		var byEntry []row
		if err := g.Rels().ForEachAdjacentEnd(ctx, w.hub, "CHILD", true, c.starts, c.desc, func(e storepkg.AdjacentEnd) bool {
			byEntry = append(byEntry, row{e.Rel, e.Start, e.Other})
			return true
		}); err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		entryOpens := ts.ShardAccessStats().ColdOpens - before
		var others []types.NodeID
		for _, r := range byEntry {
			others = append(others, r.other)
		}
		if !slices.Equal(others, c.want) || say(byEntry) != say(byRow) {
			t.Errorf("%s: the entries name %s, the rows %s", c.name, say(byEntry), say(byRow))
		}
		if entryOpens != 0 || rowOpens == 0 || meter.Work().ShardOpens != 0 {
			t.Errorf("%s: the read of the entries opened %d shards (meter %d), the read of the rows %d; want 0 and some", c.name, entryOpens, meter.Work().ShardOpens, rowOpens)
		}
		if got := meter.Work().Candidates; got > uint64(len(c.want))+1 {
			t.Errorf("%s: %d candidates for %d entries", c.name, got, len(c.want))
		}
	}
	err = g.Rels().ForEachAdjacentEnd(context.Background(), w.hub, "LOAD", true, storepkg.ValidStartRange{From: math.MinInt64, To: math.MaxInt64}, false, func(storepkg.AdjacentEnd) bool { return true })
	if !errors.Is(err, storepkg.ErrAdjacentEndsUnsupported) {
		t.Errorf("a type without edge entries: %v, want ErrAdjacentEndsUnsupported", err)
	}
}
