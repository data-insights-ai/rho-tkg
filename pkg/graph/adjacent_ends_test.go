package graph_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/data-insights-ai/rho-tkg/v4/internal/testtier"
	graphpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/tiered"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// endsWorld is a hub with parents on closed days: CHILD relationships into it 2, 2 and 17 days after the
// fixture's first day.
type endsWorld struct {
	*byStartWorld
	ts      *tiered.Store
	parents [3]types.NodeID
	rels    [3]types.RelID
}

func endsOpen(t *testing.T) *endsWorld {
	t.Helper()
	testtier.Slow(t)
	w, ts := byStartTieredWorld(t)
	e := &endsWorld{byStartWorld: w, ts: ts}
	w.tx(t, func(tx *graphpkg.GraphTx) error {
		for i, d := range []int{2, 2, 17} {
			p, err := tx.AddNode([]string{"Proc"}, nil)
			if err != nil {
				return err
			}
			r, err := tx.AddRelationshipByID("CHILD", p.ID(), w.hub, map[string]any{"tkg_valid_from": int64(byStartDay(d, 3+i))})
			if err != nil {
				return err
			}
			e.parents[i], e.rels[i] = p.ID(), r.ID()
		}
		return nil
	})
	return e
}

var endsAll = storepkg.ValidStartRange{From: math.MinInt64, To: math.MaxInt64}

// rows reads the hub's CHILD relationships from their rows, each as the door of the entries would name it.
func (e *endsWorld) rows(t *testing.T, starts storepkg.ValidStartRange, desc bool) string {
	t.Helper()
	var out []string
	if err := e.g.Rels().ForEachAdjacentByValidStart(context.Background(), e.hub, "CHILD", true, starts, desc, func(r *types.Relationship) bool {
		_, txTo, deleted := r.TxStamps()
		out = append(out, fmt.Sprintf("%d@%d<-%d closed=%v", r.ID(), r.EffectiveValidFrom(), r.StartNodeID(), txTo != 0 || deleted != 0))
		return true
	}); err != nil {
		t.Fatal(err)
	}
	return fmt.Sprint(out)
}

// ends reads them through ForEachAdjacentEnd with every cold day closed before, and returns the closed days
// the read opened.
func (e *endsWorld) ends(t *testing.T, starts storepkg.ValidStartRange, desc bool) (string, uint64) {
	t.Helper()
	e.seal()
	before := e.ts.ShardAccessStats().ColdOpens
	var out []string
	if err := e.g.Rels().ForEachAdjacentEnd(context.Background(), e.hub, "CHILD", true, starts, desc, func(a storepkg.AdjacentEnd) bool {
		out = append(out, fmt.Sprintf("%d@%d<-%d closed=%v", a.Rel, a.Start, a.Other, a.Closed))
		return true
	}); err != nil {
		t.Fatal(err)
	}
	return fmt.Sprint(out), e.ts.ShardAccessStats().ColdOpens - before
}

// A read of a node's relationships on closed days through ForEachAdjacentEnd opens the days the first time and
// none the second time, and names each time the relationships, starts, other ends and order the row read
// gives: every start, the latest first, up to a day, from a day.
func TestAdjacentEnds_SecondReadOpensNoClosedDay(t *testing.T) {
	e := endsOpen(t)
	for _, c := range []struct {
		name   string
		starts storepkg.ValidStartRange
		desc   bool
	}{
		{"every start", endsAll, false},
		{"the latest first", endsAll, true},
		{"up to day 10", storepkg.ValidStartRange{From: math.MinInt64, To: byStartDay(10, 0)}, true},
		{"from day 10", storepkg.ValidStartRange{From: byStartDay(10, 0), To: math.MaxInt64}, false},
	} {
		want := e.rows(t, c.starts, c.desc)
		for i := range 2 {
			got, opens := e.ends(t, c.starts, c.desc)
			if got != want {
				t.Errorf("%s, read %d: the door names %s, the rows %s", c.name, i+1, got, want)
			}
			if c.name == "every start" && i == 0 && opens == 0 {
				t.Errorf("%s: the first read opened no closed day; the fixture's days are not closed", c.name)
			}
			if (c.name != "every start" || i == 1) && opens != 0 {
				t.Errorf("%s, read %d: opened %d closed days, want 0", c.name, i+1, opens)
			}
		}
	}
}

// After a write to a day the door has named (a relationship of the node deleted, a late one added, one of
// another node added) the door names what the row read gives, and the read after that opens no closed day.
func TestAdjacentEnds_WriteToANamedDayIsSeen(t *testing.T) {
	e := endsOpen(t)
	if _, opens := e.ends(t, endsAll, false); opens == 0 {
		t.Fatal("the first read opened no closed day")
	}
	steps := []struct {
		name  string
		write func(tx *graphpkg.GraphTx) error
	}{
		{"a relationship of the day deleted", func(tx *graphpkg.GraphTx) error { return tx.DeleteRelationship(e.rels[0]) }},
		{"a late relationship added to the day", func(tx *graphpkg.GraphTx) error {
			_, err := tx.AddRelationshipByID("CHILD", e.parents[2], e.hub, map[string]any{"tkg_valid_from": int64(byStartDay(2, 9))})
			return err
		}},
		{"a relationship of another node added to the day", func(tx *graphpkg.GraphTx) error {
			_, err := tx.AddRelationshipByID("CHILD", e.parents[0], e.parents[1], map[string]any{"tkg_valid_from": int64(byStartDay(2, 10))})
			return err
		}},
	}
	for _, s := range steps {
		e.tx(t, s.write)
		want := e.rows(t, endsAll, false)
		if got, _ := e.ends(t, endsAll, false); got != want {
			t.Errorf("%s: the door names %s, the rows %s", s.name, got, want)
		}
		if got, opens := e.ends(t, endsAll, false); got != want || opens != 0 {
			t.Errorf("%s, the read after: the door names %s (opened %d closed days), the rows %s", s.name, got, opens, want)
		}
	}
}

// A write that arrives while a read is naming the day it writes to: the read after it names what the rows
// give, not what the naming saw.
func TestAdjacentEnds_WriteBesideANamingIsSeen(t *testing.T) {
	e := endsOpen(t)
	wrote := make(chan error, 1)
	started := false
	tiered.SetNameGatheredHookForTest(e.ts, func() {
		if started {
			return
		}
		started = true
		go func() {
			wrote <- e.g.Tx().RunContext(context.Background(), func(tx *graphpkg.GraphTx) error { return tx.DeleteRelationship(e.rels[1]) })
		}()
		time.Sleep(50 * time.Millisecond) // the write is on its way to the day while the naming holds its rows
	})
	if _, opens := e.ends(t, endsAll, false); opens == 0 {
		t.Fatal("the first read opened no closed day")
	}
	if !started {
		t.Fatal("the read named no day")
	}
	if err := <-wrote; err != nil {
		t.Fatal(err)
	}
	tiered.SetNameGatheredHookForTest(e.ts, nil)
	want := e.rows(t, endsAll, false)
	if got, _ := e.ends(t, endsAll, false); got != want {
		t.Errorf("after a write beside the naming the door names %s, the rows %s", got, want)
	}
}

// A read that names a day while a write to that day waits for the day's readers: the read after the write
// names what the rows give.
func TestAdjacentEnds_NamingWhileAWriteWaitsIsSeen(t *testing.T) {
	e := endsOpen(t)
	e.seal()
	ctx := context.Background()
	waiting := make(chan struct{})
	var once sync.Once
	tiered.SetUpgradeWaitHookForTest(e.ts, func() { once.Do(func() { close(waiting) }) })
	wrote := make(chan error, 1)
	started, inWindow := false, false
	tiered.SetNameGatheredHookForTest(e.ts, func() {
		if started {
			return
		}
		started = true
		go func() { // the write to the day waits for this read, which holds the day's handle
			wrote <- e.g.Tx().RunContext(ctx, func(tx *graphpkg.GraphTx) error {
				_, err := tx.AddRelationshipByID("CHILD", e.parents[2], e.hub, map[string]any{"tkg_valid_from": int64(byStartDay(2, 9))})
				return err
			})
		}()
		select {
		case <-waiting:
		case <-time.After(10 * time.Second):
			return
		}
		inWindow = true
		if err := e.g.Rels().ForEachAdjacentEnd(ctx, e.hub, "CHILD", true, endsAll, false, func(storepkg.AdjacentEnd) bool { return true }); err != nil {
			t.Error(err)
		}
	})
	// Another node's read of the same day starts the write and holds the day while the hub's day is named.
	if err := e.g.Rels().ForEachAdjacentEnd(ctx, e.parents[0], "CHILD", false, endsAll, false, func(storepkg.AdjacentEnd) bool { return true }); err != nil {
		t.Fatal(err)
	}
	if err := <-wrote; err != nil {
		t.Fatal(err)
	}
	tiered.SetNameGatheredHookForTest(e.ts, nil)
	tiered.SetUpgradeWaitHookForTest(e.ts, nil)
	if !inWindow {
		t.Fatal("the write did not wait for the day's readers")
	}
	want := e.rows(t, endsAll, false)
	if got, _ := e.ends(t, endsAll, false); got != want {
		t.Errorf("after a naming while the write waited the door names %s, the rows %s", got, want)
	}
}

// Readers of a node's adjacent ends run while one relationship is written to a closed day; after they stop, the
// door names what the rows give. Each round's readers name the day again from its closed shard.
func TestAdjacentEnds_ReadersBesideOneWriteSeeIt(t *testing.T) {
	e := endsOpen(t)
	ctx := context.Background()
	add := func(at types.Instant) {
		e.tx(t, func(tx *graphpkg.GraphTx) error {
			_, err := tx.AddRelationshipByID("CHILD", e.parents[2], e.hub, map[string]any{"tkg_valid_from": int64(at)})
			return err
		})
	}
	for i := range 20 {
		add(byStartDay(2, 11) + types.Instant(i)) // the day's name goes stale
		e.seal()
		var stop atomic.Bool
		var wg sync.WaitGroup
		for r := range 3 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for !stop.Load() {
					if err := e.g.Rels().ForEachAdjacentEnd(ctx, e.hub, "CHILD", true, endsAll, r == 1, func(storepkg.AdjacentEnd) bool { return true }); err != nil {
						t.Error(err)
						return
					}
				}
			}()
		}
		time.Sleep(time.Millisecond)
		add(byStartDay(2, 10) + types.Instant(i))
		time.Sleep(20 * time.Millisecond)
		stop.Store(true)
		wg.Wait()
		want := e.rows(t, endsAll, false)
		if got, _ := e.ends(t, endsAll, false); got != want {
			t.Fatalf("round %d: after the readers stopped the door names %s, the rows %s", i, got, want)
		}
	}
}

// A day named by an earlier open of the store is read from its rows again: the door names what the rows give.
func TestAdjacentEnds_ReopenedStoreNamesAgain(t *testing.T) {
	testtier.Slow(t)
	dir := t.TempDir()
	open := func() (*graphpkg.Graph, *tiered.Store) {
		ts, err := byStartTiered(dir, true)
		if err != nil {
			t.Fatal(err)
		}
		g, err := graphpkg.New(graphpkg.Config{SnowflakeNodeID: 1, UntimedValidStart: graphpkg.UntimedUnbounded, AllowReset: true, Store: ts})
		if err != nil {
			t.Fatal(errors.Join(err, ts.Close()))
		}
		return g, ts
	}
	g, ts := open()
	e := &endsWorld{byStartWorld: byStartOn(t, g, func() { byStartSeal(ts) }, func() { byStartSeal(ts) }), ts: ts}
	e.tx(t, func(tx *graphpkg.GraphTx) error {
		p, err := tx.AddNode([]string{"Proc"}, nil)
		if err != nil {
			return err
		}
		_, err = tx.AddRelationshipByID("CHILD", p.ID(), e.hub, map[string]any{"tkg_valid_from": int64(byStartDay(2, 3))})
		return err
	})
	want := e.rows(t, endsAll, false)
	if got, _ := e.ends(t, endsAll, false); got != want {
		t.Fatalf("before the reopen the door names %s, the rows %s", got, want)
	}
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
	g, ts = open()
	defer func() { _ = g.Close() }()
	e.g, e.ts = g, ts
	e.seal = func() { byStartSeal(ts) }
	if got, opens := e.ends(t, endsAll, false); got != want || opens == 0 {
		t.Errorf("after the reopen the door names %s (opened %d closed days), the rows %s; want the rows and an open", got, opens, want)
	}
	if got, opens := e.ends(t, endsAll, false); got != want || opens != 0 {
		t.Errorf("the read after that names %s (opened %d closed days), the rows %s; want the rows and no open", got, opens, want)
	}
}

// On a store that holds a node's relationships with the node (memory) the door names what the row read gives.
func TestAdjacentEnds_MemoryStoreReadsTheRows(t *testing.T) {
	w := byStartOpen(t, "memory")
	e := &endsWorld{byStartWorld: w}
	w.tx(t, func(tx *graphpkg.GraphTx) error {
		for i, d := range []int{2, 2, 17} {
			if _, err := tx.AddRelationshipByID("CHILD", w.peer, w.hub, map[string]any{"tkg_valid_from": int64(byStartDay(d, 3+i))}); err != nil {
				return err
			}
		}
		return nil
	})
	for _, desc := range []bool{false, true} {
		var got []string
		if err := w.g.Rels().ForEachAdjacentEnd(context.Background(), w.hub, "CHILD", true, endsAll, desc, func(a storepkg.AdjacentEnd) bool {
			got = append(got, fmt.Sprintf("%d@%d<-%d closed=%v", a.Rel, a.Start, a.Other, a.Closed))
			return true
		}); err != nil {
			t.Fatal(err)
		}
		if want := e.rows(t, endsAll, desc); fmt.Sprint(got) != want || len(got) != 3 {
			t.Errorf("descending %v: the door names %v, the rows %s", desc, got, want)
		}
	}
}

// A relationship of a type the store keeps off cold days, written for a day that is cold, lies on the reference
// shard: the write opens no closed day, and the node's read gives it in the order of its start among the
// relationships on days. A relationship of another type for the same day is written to that day.
func TestColdDayRefTypes_LateRelationshipStaysOffItsColdDay(t *testing.T) {
	testtier.Slow(t)
	ts, err := tiered.New(tiered.Config{DataDir: t.TempDir(), RefLabels: []string{"File", "Proc"},
		ShardWindow: 24 * time.Hour, ShardWindowLocation: time.UTC, ColdAfter: 48 * time.Hour,
		MintAtValidFrom: true, RelsByMint: true, AdjacencyByValidStart: true, ColdDayRefTypes: []string{"CHILD"}, MemTableSize: 8 << 20,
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
	e := &endsWorld{byStartWorld: w, ts: ts}
	add := func(typ string, day, hour int) {
		t.Helper()
		w.tx(t, func(tx *graphpkg.GraphTx) error {
			_, err := tx.AddRelationshipByID(typ, w.peer, w.hub, map[string]any{"tkg_valid_from": int64(byStartDay(day, hour))})
			return err
		})
	}
	add("LOAD", 2, 1)
	w.seal()
	before := ts.ShardAccessStats()
	add("CHILD", 2, 3)
	add("CHILD", 5, 3)
	after := ts.ShardAccessStats()
	if opens := after.ColdOpens - before.ColdOpens; opens != 0 || ts.RelsByMintFallbacks() != 2 {
		t.Errorf("two late CHILD relationships: %d closed days opened, %d placed on the reference shard; want 0 and 2", opens, ts.RelsByMintFallbacks())
	}
	add("LOAD", 2, 5)
	if opens := ts.ShardAccessStats().ColdOpens - after.ColdOpens; opens == 0 {
		t.Error("a late LOAD relationship opened no closed day: it was not written to its day")
	}
	want := fmt.Sprintf("[%d %d]", byStartDay(2, 3), byStartDay(5, 3))
	var got []types.Instant
	if err := g.Rels().ForEachAdjacentEnd(context.Background(), w.hub, "CHILD", true, endsAll, false, func(a storepkg.AdjacentEnd) bool {
		got = append(got, a.Start)
		return true
	}); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(got) != want {
		t.Errorf("the node's CHILD relationships start at %v, want %s", got, want)
	}
	if rows := e.rows(t, endsAll, false); len(got) != 2 || rows == "[]" {
		t.Errorf("the row read gives %s", rows)
	}
}
