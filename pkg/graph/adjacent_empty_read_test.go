package graph_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/data-insights-ai/rho-tkg/v4/internal/testtier"
	graphpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	badgerstore "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/badger"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/tiered"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// emptyReadCost is what one read did: its rows, candidates, shard opens and
// index seeks.
type emptyReadCost struct {
	rows                     []string
	candidates, opens, seeks uint64
}

// emptyReadWorld is a tiered store whose closed days hold LOAD and WRITE
// edges and whose reference shard holds TIE and LINK edges (reference types):
// lone has no edge, busy has WRITE on every day and a LINK, old has one LOAD
// on the first day and one TIE.
type emptyReadWorld struct {
	g               *graphpkg.Graph
	ts              *tiered.Store
	lone, busy, old types.NodeID
	seeks           *uint64
}

func emptyReadOpen(t *testing.T, days int) *emptyReadWorld {
	t.Helper()
	ts, err := tiered.New(tiered.Config{DataDir: t.TempDir(), RefLabels: []string{"File", "Proc"}, RefTypes: []string{"TIE", "LINK"},
		ShardWindow: 24 * time.Hour, ShardWindowLocation: time.UTC, ColdAfter: 48 * time.Hour,
		MintAtValidFrom: true, RelsByMint: true, AdjacencyByValidStart: true, MemTableSize: 8 << 20,
		Clock: func() time.Time { return byStartClock }})
	if err != nil {
		t.Fatal(err)
	}
	g, err := graphpkg.New(graphpkg.Config{SnowflakeNodeID: 1, UntimedValidStart: graphpkg.UntimedUnbounded, Store: ts})
	if err != nil {
		t.Fatal(errors.Join(err, ts.Close()))
	}
	t.Cleanup(func() { _ = g.Close() })
	w := &emptyReadWorld{g: g, ts: ts, seeks: new(uint64)}
	err = g.Tx().RunContext(context.Background(), func(tx *graphpkg.GraphTx) error {
		var nodes [6]types.NodeID
		for i := range nodes {
			label := "File"
			if i == 3 {
				label = "Proc"
			}
			n, err := tx.AddNode([]string{label}, nil)
			if err != nil {
				return err
			}
			nodes[i] = n.ID()
		}
		w.lone, w.busy, w.old = nodes[0], nodes[1], nodes[2]
		proc, other, third := nodes[3], nodes[4], nodes[5]
		at := func(d, h int) map[string]any { return map[string]any{"tkg_valid_from": int64(byStartDay(d, h))} }
		for d := range days {
			for _, e := range []struct {
				typ      string
				from, to types.NodeID
			}{{"LOAD", proc, other}, {"WRITE", proc, w.busy}, {"WRITE", proc, other}} {
				if _, err := tx.AddRelationshipByID(e.typ, e.from, e.to, at(d, 12)); err != nil {
					return err
				}
			}
		}
		for _, e := range []struct {
			typ      string
			from, to types.NodeID
			d        int
		}{{"TIE", other, third, 0}, {"LINK", w.busy, third, 0}, {"LOAD", proc, w.old, 0}, {"TIE", w.old, third, 0}} {
			if _, err := tx.AddRelationshipByID(e.typ, e.from, e.to, at(e.d, 6)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return w
}

// read reads typ at n over starts from the latest down, after closing the
// cold days, with ForEachAdjacentEnd when ends is set.
func (w *emptyReadWorld) read(t *testing.T, n types.NodeID, typ string, incoming bool, starts storepkg.ValidStartRange, ends bool) emptyReadCost {
	t.Helper()
	byStartSeal(w.ts)
	before := w.ts.ShardAccessStats().ColdOpens
	*w.seeks = 0
	w.ts.SetDaySeekHookForTest(func() { *w.seeks++ })
	restore := badgerstore.SetAdjByStartSeekHookForTest(func() { *w.seeks++ })
	defer func() {
		w.ts.SetDaySeekHookForTest(nil)
		restore()
	}()
	ctx, meter := storepkg.WithReadBudget(context.Background(), storepkg.ReadBudget{})
	var c emptyReadCost
	var err error
	if ends {
		err = w.g.Rels().ForEachAdjacentEnd(ctx, n, typ, incoming, starts, true, func(e storepkg.AdjacentEnd) bool {
			c.rows = append(c.rows, fmt.Sprint(e.Start))
			return true
		})
	} else {
		err = w.g.Rels().ForEachAdjacentByValidStart(ctx, n, typ, incoming, starts, true, func(r *types.Relationship) bool {
			c.rows = append(c.rows, fmt.Sprint(r.EffectiveValidFrom()))
			return true
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	c.candidates, c.opens, c.seeks = meter.Work().Candidates, w.ts.ShardAccessStats().ColdOpens-before, *w.seeks
	return c
}

// A read that finds nothing at a node, of a type held on the closed days or
// on the reference shard at other nodes, with and without edges of other
// types at the node, costs no candidate, opens no shard and seeks at most
// one index, with 1, 4 and 12 closed days alike; a node with one edge of the
// type on the first day, or on the reference shard, still finds it.
func TestAdjacentByValidStart_EmptyReadCostsNothing(t *testing.T) {
	testtier.Slow(t)
	all := storepkg.ValidStartRange{From: math.MinInt64, To: math.MaxInt64}
	reads := []struct {
		name     string
		typ      string
		incoming bool
		ends     bool
	}{{"LOAD in", "LOAD", true, false}, {"LOAD in, ends", "LOAD", true, true}, {"TIE out", "TIE", false, false}, {"TIE out, ends", "TIE", false, true}}
	seeks := map[string]uint64{}
	for _, days := range []int{1, 4, 12} {
		w := emptyReadOpen(t, days)
		for _, n := range []struct {
			name string
			id   types.NodeID
		}{{"lone", w.lone}, {"busy", w.busy}} {
			for _, r := range reads {
				c := w.read(t, n.id, r.typ, r.incoming, storepkg.ValidStartRange{From: math.MinInt64, To: byStartDay(days, 0)}, r.ends)
				what := fmt.Sprintf("%d days, %s, %s", days, n.name, r.name)
				if len(c.rows) != 0 || c.candidates != 0 || c.opens != 0 || c.seeks > 1 {
					t.Errorf("%s: %d rows, %d candidates, %d shards opened, %d seeks; want none, 0, 0, at most 1", what, len(c.rows), c.candidates, c.opens, c.seeks)
				}
				key := n.name + ", " + r.name
				if days == 1 {
					seeks[key] = c.seeks
				} else if float64(c.seeks) > 1.2*float64(seeks[key]) && c.seeks > 0 {
					t.Errorf("%s: %d seeks, %d at 1 day; want at most 1.2 times", what, c.seeks, seeks[key])
				}
			}
		}
		for _, r := range reads {
			if c := w.read(t, w.old, r.typ, r.incoming, all, r.ends); len(c.rows) != 1 {
				t.Errorf("%d days, old, %s: %v, want its one edge", days, r.name, c.rows)
			}
		}
	}
}
