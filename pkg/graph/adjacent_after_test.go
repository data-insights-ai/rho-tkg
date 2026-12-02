package graph_test

import (
	"cmp"
	"context"
	"math"
	"slices"
	"testing"

	graphpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// afterRow is a relationship as the paged reads compare it: its start and its ID.
type afterRow = storepkg.ValidStartPos

// afterAll is every start.
var afterAll = storepkg.ValidStartRange{From: math.MinInt64, To: math.MaxInt64}

// afterBefore reports whether a comes before b in the order of (start, ID), descending when asked.
func afterBefore(a, b afterRow, desc bool) bool {
	c := cmp.Or(cmp.Compare(a.Start, b.Start), cmp.Compare(a.Rel, b.Rel))
	return c != 0 && (c < 0) != desc
}

// afterOracle is the live adjacency of the type at the hub in starts, in the read's order.
func (w *byStartWorld) afterOracle(t *testing.T, typ string, incoming bool, starts storepkg.ValidStartRange, desc bool) []afterRow {
	t.Helper()
	rels, err := w.g.Rels().Outgoing(w.hub, typ)
	if incoming {
		rels, err = w.g.Rels().Incoming(w.hub, typ)
	}
	if err != nil {
		t.Fatal(err)
	}
	var out []afterRow
	for _, r := range rels {
		if starts.Contains(r.EffectiveValidFrom()) {
			out = append(out, afterRow{Start: r.EffectiveValidFrom(), Rel: r.ID()})
		}
	}
	slices.SortFunc(out, func(a, b afterRow) int {
		if afterBefore(a, b, desc) {
			return -1
		}
		return 1
	})
	return out
}

// afterPage reads at most k rows after the place at (nil: from the start) through the rows door or the ends
// door, and the candidates it counted. With skip it passes over rows at or before the place, as a consumer
// without the place in the door would.
func (w *byStartWorld) afterPage(t *testing.T, typ string, incoming bool, starts storepkg.ValidStartRange, desc, ends bool, at *afterRow, k int, skip bool) ([]afterRow, uint64) {
	t.Helper()
	ctx, meter := storepkg.WithReadBudget(context.Background(), storepkg.ReadBudget{})
	starts.After = at
	var got []afterRow
	take := func(r afterRow) bool {
		if !skip || at == nil || afterBefore(*at, r, desc) {
			got = append(got, r)
		}
		return len(got) < k
	}
	var err error
	if ends {
		err = w.g.Rels().ForEachAdjacentEnd(ctx, w.hub, typ, incoming, starts, desc, func(a storepkg.AdjacentEnd) bool {
			return take(afterRow{Start: a.Start, Rel: a.Rel})
		})
	} else {
		err = w.g.Rels().ForEachAdjacentByValidStart(ctx, w.hub, typ, incoming, starts, desc, func(r *types.Relationship) bool {
			return take(afterRow{Start: r.EffectiveValidFrom(), Rel: r.ID()})
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	return got, meter.Work().Candidates
}

// afterPages reads the whole range in pages of k, each after the last row of the one before, a tiered
// store's cold days closed before each page; it stops after a page of fewer than k rows or at limit pages.
func (w *byStartWorld) afterPages(t *testing.T, typ string, incoming bool, starts storepkg.ValidStartRange, desc, ends bool, k, limit int) []afterRow {
	t.Helper()
	var all []afterRow
	var at *afterRow
	for range limit {
		if w.seal != nil {
			w.seal()
		}
		page, _ := w.afterPage(t, typ, incoming, starts, desc, ends, at, k, false)
		all = append(all, page...)
		if len(page) < k {
			break
		}
		at = &page[len(page)-1]
	}
	return all
}

// afterUntimed writes n relationships of typ without a valid time into the hub (or out of it).
func (w *byStartWorld) afterUntimed(t *testing.T, typ string, incoming bool, n int) {
	t.Helper()
	w.tx(t, func(tx *graphpkg.GraphTx) error {
		for i := range n {
			from, to := w.hub, w.peer
			if incoming {
				from, to = w.peer, w.hub
			}
			if _, err := tx.AddRelationshipByID(typ, from, to, map[string]any{"n": int64(i)}); err != nil {
				return err
			}
		}
		return nil
	})
}

// afterForms are the two forms of the read.
var afterForms = []struct {
	name string
	ends bool
}{{"rows", false}, {"ends", true}}

// Read in pages of 7, each after the last row of the one before, a node's relationships of one type are
// exactly the whole read, in order, none twice or missing: relationships without a valid time, which all
// share one start; starts in groups of four, the page boundaries inside the groups, half of them committed
// before the rest (a range of starts too, and a place before it); both orders, both forms, every store.
func TestAdjacentByValidStart_PagesAfterAPlaceAreTheWholeRead(t *testing.T) {
	for _, kind := range byStartKinds {
		t.Run(kind, func(t *testing.T) {
			w := byStartOpen(t, kind)
			w.afterUntimed(t, "CHILD", true, 60)
			w.afterUntimed(t, "CHILD", false, 9)
			w.flush()
			w.afterUntimed(t, "CHILD", true, 40)
			for half := range 2 {
				w.tx(t, func(tx *graphpkg.GraphTx) error {
					for i := range 48 {
						if _, err := w.add(tx, "LOAD", true, 1000+2*(i/4)+half, 100*half+i); err != nil {
							return err
						}
						if _, err := w.add(tx, "WRITE", true, 1000+2*(i/4)+half, 100*half+i); err != nil {
							return err
						}
					}
					return nil
				})
				w.flush()
			}
			if rows := w.afterOracle(t, "CHILD", true, afterAll, false); len(rows) != 100 || rows[0].Start != rows[99].Start {
				t.Fatalf("the untimed relationships: %d, starts %v and %v; want 100 sharing one start", len(rows), rows[0].Start, rows[len(rows)-1].Start)
			}
			for _, c := range []struct {
				name     string
				typ      string
				incoming bool
				starts   storepkg.ValidStartRange
			}{
				{"untimed in", "CHILD", true, afterAll},
				{"untimed out", "CHILD", false, afterAll},
				{"groups", "LOAD", true, afterAll},
				{"groups in a range", "LOAD", true, byStartSteps(1005, 1015)},
			} {
				for _, desc := range []bool{false, true} {
					for _, f := range afterForms {
						want := w.afterOracle(t, c.typ, c.incoming, c.starts, desc)
						got := w.afterPages(t, c.typ, c.incoming, c.starts, desc, f.ends, 7, len(want)/7+2)
						if !slices.Equal(got, want) {
							t.Errorf("%s desc=%v %s: the pages hand out %d rows, the whole read %d\n got %v\nwant %v", c.name, desc, f.name, len(got), len(want), got, want)
						}
						if c.starts == afterAll {
							continue
						}
						out := w.afterOracle(t, c.typ, c.incoming, afterAll, desc)[0]
						if c.starts.Contains(out.Start) {
							t.Fatalf("%s: the place %v lies in the range", c.name, out)
						}
						if got, _ := w.afterPage(t, c.typ, c.incoming, c.starts, desc, f.ends, &out, 7, false); !slices.Equal(got, want[:7]) {
							t.Errorf("%s desc=%v %s: a page after a place before the range: %v, want %v", c.name, desc, f.name, got, want[:7])
						}
					}
				}
			}
		})
	}
}

// A page of 10 after a place at the node's first, middle and last third, among 600 relationships of one start
// and as many of another type, counts at the last at most 1.2 times the candidates it counts at the first;
// both orders and forms, every store.
func TestAdjacentByValidStart_APageAfterAPlaceCostsAlikeEverywhere(t *testing.T) {
	const n, k = 600, 10
	for _, kind := range byStartKinds {
		t.Run(kind, func(t *testing.T) {
			w := byStartOpen(t, kind)
			w.afterUntimed(t, "CHILD", true, n)
			w.afterUntimed(t, "OTHER", true, n)
			w.flush()
			if w.seal != nil {
				w.seal()
			}
			for _, desc := range []bool{false, true} {
				for _, f := range afterForms {
					want := w.afterOracle(t, "CHILD", true, afterAll, desc)
					var cost [3]uint64
					for i, at := range []int{0, n / 2, n - k - 1} {
						got, c := w.afterPage(t, "CHILD", true, afterAll, desc, f.ends, &want[at], k, true)
						if !slices.Equal(got, want[at+1:at+1+k]) {
							t.Fatalf("desc=%v %s: the page after row %d: %v, want %v", desc, f.name, at, got, want[at+1:at+1+k])
						}
						cost[i] = c
					}
					t.Logf("desc=%v %s: candidates of a page of %d after row 0 / %d / %d: %d / %d / %d", desc, f.name, k, n/2, n-k-1, cost[0], cost[1], cost[2])
					if cost[0] == 0 || float64(cost[2]) > 1.2*float64(cost[0]) {
						t.Errorf("desc=%v %s: a page at the last third counts %d candidates, at the first %d: want at most 1.2 times", desc, f.name, cost[2], cost[0])
					}
				}
			}
		})
	}
}

// A place whose relationship was deleted between two pages: the next page begins after where it lay;
// starts in groups, the place inside a group, its delete committed and buffered over a committed entry;
// both orders and forms, every store.
func TestAdjacentByValidStart_APlaceWhoseRelationshipIsGone(t *testing.T) {
	const k = 5
	for _, kind := range byStartKinds {
		t.Run(kind, func(t *testing.T) {
			w := byStartOpen(t, kind)
			w.tx(t, func(tx *graphpkg.GraphTx) error {
				for i := range 60 {
					if _, err := w.add(tx, "LOAD", true, 1000+i/3, i); err != nil {
						return err
					}
				}
				return nil
			})
			w.flush()
			page := 0
			for _, desc := range []bool{false, true} {
				for _, f := range afterForms {
					var at *afterRow
					for range page { // each case deletes a row further on
						if w.seal != nil {
							w.seal()
						}
						got, _ := w.afterPage(t, "LOAD", true, afterAll, desc, f.ends, at, k, false)
						at = &got[len(got)-1]
					}
					page++
					got, _ := w.afterPage(t, "LOAD", true, afterAll, desc, f.ends, at, k, false)
					gone := got[len(got)-1]
					w.tx(t, func(tx *graphpkg.GraphTx) error { return tx.DeleteRelationship(gone.Rel) })
					if w.seal != nil {
						w.seal()
					}
					var want []afterRow
					for _, r := range w.afterOracle(t, "LOAD", true, afterAll, desc) {
						if afterBefore(gone, r, desc) && len(want) < k {
							want = append(want, r)
						}
					}
					if next, _ := w.afterPage(t, "LOAD", true, afterAll, desc, f.ends, &gone, k, false); !slices.Equal(next, want) {
						t.Errorf("desc=%v %s: the page after the deleted %v: %v, want %v", desc, f.name, gone, next, want)
					}
				}
			}
		})
	}
}

// On the tiered store, relationships on five closed days (each day three starts of two relationships, one
// day 70 of one start, more than a day names) and untimed ones read in pages of 5 across the day boundaries
// are the whole read; both orders and forms, the days closed before each page. A page after a place on the
// fifth day counts at most 1.2 times the candidates of one after a place on the first.
func TestAdjacentByValidStart_PagesAcrossClosedDays(t *testing.T) {
	w, _ := byStartTieredWorld(t)
	w.tx(t, func(tx *graphpkg.GraphTx) error {
		for d := 2; d < 7; d++ {
			for i := range 6 {
				if _, err := tx.AddRelationshipByID("LOAD", w.peer, w.hub, map[string]any{"tkg_valid_from": int64(byStartDay(d, 3+i/2)), "n": int64(10*d + i)}); err != nil {
					return err
				}
			}
		}
		for i := range 70 {
			if _, err := tx.AddRelationshipByID("LOAD", w.peer, w.hub, map[string]any{"tkg_valid_from": int64(byStartDay(8, 1)), "n": int64(100 + i)}); err != nil {
				return err
			}
		}
		return nil
	})
	w.afterUntimed(t, "LOAD", true, 8)
	for _, desc := range []bool{false, true} {
		for _, f := range afterForms {
			want := w.afterOracle(t, "LOAD", true, afterAll, desc)
			if len(want) != 108 {
				t.Fatalf("the fixture holds %d relationships, want 108", len(want))
			}
			got := w.afterPages(t, "LOAD", true, afterAll, desc, f.ends, 5, len(want)/5+2)
			if !slices.Equal(got, want) {
				t.Errorf("desc=%v %s: the pages hand out %d rows, the whole read %d\n got %v\nwant %v", desc, f.name, len(got), len(want), got, want)
			}
		}
	}
	asc := w.afterOracle(t, "LOAD", true, afterAll, false)
	for _, f := range afterForms {
		var cost [2]uint64
		for i, d := range []int{2, 6} {
			at := slices.IndexFunc(asc, func(r afterRow) bool { return r.Start == byStartDay(d, 3) })
			w.seal()
			got, c := w.afterPage(t, "LOAD", true, afterAll, false, f.ends, &asc[at], 5, true)
			if !slices.Equal(got, asc[at+1:at+6]) {
				t.Fatalf("%s: the page after the first row of day %d: %v, want %v", f.name, d, got, asc[at+1:at+6])
			}
			cost[i] = c
		}
		t.Logf("%s: candidates of a page of 5 after a place on the first and the fifth day: %d / %d", f.name, cost[0], cost[1])
		if cost[0] == 0 || float64(cost[1]) > 1.2*float64(cost[0]) {
			t.Errorf("%s: a page on the fifth day counts %d candidates, on the first %d: want at most 1.2 times", f.name, cost[1], cost[0])
		}
	}
}
