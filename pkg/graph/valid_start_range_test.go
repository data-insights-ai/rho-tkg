package graph_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	graphpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	badgerstore "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/badger"
	tieredpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/tiered"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// Valid-start filter (VALIDSTART). Sigma probes a node's source edges with an
// overlap window and keeps only the edges starting at the probe's instant;
// edges with an open end overlap every later window, so without the filter
// every day shard holding the type is read. The fixture is ai-soc's v6 store
// (day shards minted at valid time, rels by mint, a reference label): PROCESS
// edges in and out of one node over six days, with history versions (two day-3
// edges with three and two versions inside one day), a day whose shard was hot
// at a restart (its range is unknown) and late writes into a sealed day. The
// same writes go to a memory and a badger store (no shards: at and seal only
// move the clock).

var vsStart = time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)

func vsDay(d int, h int) types.Instant {
	return types.Instant(vsStart.Add(time.Duration(d)*24*time.Hour + time.Duration(h)*time.Hour).UnixMilli())
}

// vsStores are the stores the fixture is written to.
var vsStores = []string{"memory", "badger", "tiered"}

type vsWorld struct {
	store string // one of vsStores
	dir   string
	clock *atomic.Int64
	g     *graphpkg.Graph
	ts    *tieredpkg.Store // tiered only
	src   types.NodeID
	peers []types.NodeID
	byDay map[int][]types.RelID // the edges minted on each day
}

func (w *vsWorld) open(t *testing.T) {
	t.Helper()
	cfg := graphpkg.Config{SnowflakeNodeID: 1, UntimedValidStart: graphpkg.UntimedUnbounded}
	switch w.store {
	case "badger":
		bs, err := badgerstore.New(badgerstore.Config{Dir: w.dir})
		if err != nil {
			t.Fatal(err)
		}
		cfg.Store = bs
	case "tiered":
		ts, err := tieredpkg.New(tieredpkg.Config{DataDir: w.dir, RefLabels: []string{"Proc"},
			ShardWindow: 24 * time.Hour, ShardWindowLocation: time.UTC, ColdAfter: 48 * time.Hour, MaxOpenColdShards: 16,
			MintAtValidFrom: true, RelsByMint: true, Clock: func() time.Time { return time.UnixMilli(w.clock.Load()) }})
		if err != nil {
			t.Fatal(err)
		}
		cfg.Store, w.ts = ts, ts
	}
	g, err := graphpkg.New(cfg)
	if err != nil {
		if cfg.Store != nil {
			err = errors.Join(err, cfg.Store.Close())
		}
		t.Fatal(err)
	}
	w.g = g
}

func (w *vsWorld) at(t *testing.T, d, h int) {
	t.Helper()
	w.clock.Store(int64(vsDay(d, h)))
	if w.ts == nil {
		return
	}
	if err := w.ts.CheckRotationForTest(); err != nil {
		t.Fatal(err)
	}
}

func (w *vsWorld) tx(t *testing.T, fn func(tx *graphpkg.GraphTx) error) {
	t.Helper()
	if err := w.g.Tx().RunContext(context.Background(), fn); err != nil {
		t.Fatal(err)
	}
}

// edges writes day d's edges: peer i to the source (odd i) or back, starting
// at hour i of the day, open-ended.
func (w *vsWorld) edges(t *testing.T, d int) {
	t.Helper()
	w.tx(t, func(tx *graphpkg.GraphTx) error {
		for i, p := range w.peers {
			from, to := w.src, p
			if i%2 == 1 {
				from, to = p, w.src
			}
			r, err := tx.AddRelationshipByID("PROCESS", from, to, map[string]any{"tkg_valid_from": int64(vsDay(d, i+1))})
			if err != nil {
				return err
			}
			w.byDay[d] = append(w.byDay[d], r.ID())
		}
		return nil
	})
}

func (w *vsWorld) version(t *testing.T, id types.RelID, from types.Instant) {
	t.Helper()
	w.tx(t, func(tx *graphpkg.GraphTx) error {
		_, err := tx.SetRelVersionInterval(id, from, 0, map[string]any{"v": int64(from)})
		return err
	})
}

// seal closes every open cold shard, one touched this millisecond too (a
// negative idle timeout): each seals its counts.
func (w *vsWorld) seal() {
	if w.ts == nil {
		return
	}
	w.ts.SetIdleTimeoutForTest(-time.Millisecond)
	w.ts.CloseIdleShardsForTest()
}

func vsOpen(t *testing.T, store string) *vsWorld {
	t.Helper()
	w := &vsWorld{store: store, dir: t.TempDir(), clock: &atomic.Int64{}, byDay: map[int][]types.RelID{}}
	w.clock.Store(int64(vsDay(0, 0)))
	w.open(t)
	w.tx(t, func(tx *graphpkg.GraphTx) error {
		n, err := tx.AddNode([]string{"Proc"}, nil)
		if err != nil {
			return err
		}
		w.src = n.ID()
		for range 4 {
			p, err := tx.AddNode([]string{"Proc"}, nil)
			if err != nil {
				return err
			}
			w.peers = append(w.peers, p.ID())
		}
		return nil
	})
	// Day 0 is written, then the store restarts while day 0 is hot: its shard
	// opens with rows, so its range of starts stays unknown (memory keeps
	// nothing over a restart and runs on).
	w.at(t, 0, 12)
	w.edges(t, 0)
	if store != "memory" {
		if err := w.g.Close(); err != nil {
			t.Fatal(err)
		}
		w.open(t)
	}
	t.Cleanup(func() {
		if err := w.g.Close(); err != nil {
			t.Error(err)
		}
	})
	for d := 1; d <= 5; d++ {
		w.at(t, d, 12)
		w.edges(t, d)
		if d == 3 {
			// Day 3's first edges get later versions on the same day: three
			// versions (out) and two (in), every one open until the next.
			w.version(t, w.byDay[3][0], vsDay(3, 5))
			w.version(t, w.byDay[3][0], vsDay(3, 9))
			w.version(t, w.byDay[3][1], vsDay(3, 7))
		}
	}
	w.version(t, w.byDay[2][0], vsDay(4, 9)) // day 2's shard holds a row starting on day 4
	w.at(t, 9, 12)
	w.seal()
	// Late writes into sealed day 1: a new edge and a history version.
	w.tx(t, func(tx *graphpkg.GraphTx) error {
		r, err := tx.AddRelationshipByID("PROCESS", w.peers[1], w.src, map[string]any{"tkg_valid_from": int64(vsDay(1, 20))})
		if err == nil {
			w.byDay[1] = append(w.byDay[1], r.ID())
		}
		return err
	})
	w.version(t, w.byDay[1][1], vsDay(1, 22))
	w.seal()
	return w
}

// read collects the versions the door hands out as "id/version/start".
func (w *vsWorld) read(t *testing.T, incoming bool, opts storepkg.QueryOpts) []string {
	t.Helper()
	var out []string
	err := w.g.Rels().ForEachAdjacentRelAt(w.src, "PROCESS", incoming, opts, func(r *types.Relationship) bool {
		out = append(out, fmt.Sprintf("%d/%d/%d", r.ID(), r.Version(), r.EffectiveValidFrom()))
		return true
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func (w *vsWorld) coldOpens(t *testing.T) uint64 {
	t.Helper()
	s, err := w.g.Tier().ShardAccessStats()
	if err != nil {
		t.Fatal(err)
	}
	return s.ColdOpens
}

func withStarts(opts storepkg.QueryOpts, from, to types.Instant) storepkg.QueryOpts {
	opts.ValidStartFrom, opts.ValidStartTo, opts.ValidStartRangeSet = from, to, true
	return opts
}

// oracle is the answer the door owes, built from every version of every edge
// (History and the live row): per edge on the read's side, among its versions
// whose effective valid start lies in [lo, hi], the one opts resolves (the
// most recent in (start, version) order meeting the window or holding the
// instant), as "id/version/start" in ascending ID order. A version runs from
// its start to its own end, else to the next version's start, else open.
func (w *vsWorld) oracle(t *testing.T, incoming bool, opts storepkg.QueryOpts, lo, hi types.Instant) []string {
	t.Helper()
	var ids []types.RelID
	for _, day := range w.byDay {
		ids = append(ids, day...)
	}
	slices.Sort(ids)
	var out []string
	for _, id := range ids {
		rows, err := w.g.Rels().History(id)
		if err != nil {
			t.Fatal(err)
		}
		cur, err := w.g.Rels().Get(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}
		rows = append(slices.Clone(rows), cur)
		slices.SortFunc(rows, func(a, b *types.Relationship) int {
			return cmp.Or(cmp.Compare(a.EffectiveValidFrom(), b.EffectiveValidFrom()), cmp.Compare(a.Version(), b.Version()))
		})
		rows = slices.CompactFunc(rows, func(a, b *types.Relationship) bool { return a.Version() == b.Version() })
		for i := len(rows) - 1; i >= 0; i-- {
			r := rows[i]
			if incoming && r.EndNodeID() != w.src || !incoming && r.StartNodeID() != w.src {
				continue
			}
			start, end := r.EffectiveValidFrom(), types.InfiniteValidTo
			if _, to, _ := r.ValidRange(); to != 0 && to != types.InfiniteValidTo {
				end = to
			} else if i+1 < len(rows) {
				end = rows[i+1].EffectiveValidFrom()
			}
			meets := start < opts.ValidEnd && end > opts.ValidStart
			if opts.ValidAtSet {
				meets = start <= opts.ValidAt && opts.ValidAt < end
			}
			if meets && start >= lo && start <= hi {
				out = append(out, fmt.Sprintf("%d/%d/%d", id, r.Version(), start))
				break
			}
		}
	}
	return out
}

// TestValidStartRange_AnswerEqualsFilteredOverlap: on every store, over
// random windows, start ranges and directions and over each version's own
// start, the filtered read hands out per edge the version the oracle resolves
// among the versions starting in the range (an older version when only it
// starts there), through the plain doors and the budgeted endpoint door. The
// oracle without a range is the unfiltered read.
func TestValidStartRange_AnswerEqualsFilteredOverlap(t *testing.T) {
	for _, store := range vsStores {
		t.Run(store, func(t *testing.T) {
			w := vsOpen(t, store)
			check := func(name string, incoming bool, opts storepkg.QueryOpts, lo, hi types.Instant, budgeted bool) int {
				t.Helper()
				if all := w.oracle(t, incoming, opts, math.MinInt64, math.MaxInt64); !slices.Equal(all, w.read(t, incoming, opts)) {
					t.Fatalf("%s: the oracle without a range %v is not the unfiltered read %v", name, all, w.read(t, incoming, opts))
				}
				want := w.oracle(t, incoming, opts, lo, hi)
				if got := w.read(t, incoming, withStarts(opts, lo, hi)); !slices.Equal(got, want) {
					t.Fatalf("%s (opts %+v, starts %d..%d, incoming %v): got %v, want %v", name, opts, lo, hi, incoming, got, want)
				}
				if budgeted {
					mctx, _ := storepkg.WithReadBudget(context.Background(), storepkg.ReadBudget{})
					var ids []string
					err := w.g.Rels().ForEachAdjacentEndpointAtCtx(mctx, w.src, "PROCESS", incoming, withStarts(opts, lo, hi), func(rel types.RelID, _ types.NodeID) bool {
						ids = append(ids, fmt.Sprint(rel))
						return true
					})
					if err != nil {
						t.Fatal(err)
					}
					var wantIDs []string
					for _, v := range want {
						var id int64
						_, _ = fmt.Sscanf(v, "%d/", &id)
						wantIDs = append(wantIDs, fmt.Sprint(id))
					}
					if !slices.Equal(ids, wantIDs) {
						t.Fatalf("%s budgeted: got %v, want %v", name, ids, wantIDs)
					}
				}
				return len(want)
			}
			rng := rand.New(rand.NewPCG(7, 11))
			span := int64(vsDay(7, 0) - vsDay(0, 0))
			nonEmpty := 0
			for i := range 300 {
				var opts storepkg.QueryOpts
				if i%5 == 0 {
					opts = storepkg.QueryOpts{ValidAt: vsDay(0, 0) + types.Instant(rng.Int64N(span)), ValidAtSet: true}
				} else {
					ws := vsDay(0, 0) + types.Instant(rng.Int64N(span))
					opts = storepkg.QueryOpts{ValidStart: ws, ValidEnd: ws + 1 + types.Instant(rng.Int64N(span)), ValidWindowSet: true}
				}
				lo := vsDay(0, 0) + types.Instant(rng.Int64N(span))
				hi := lo + types.Instant(rng.Int64N(span/3))
				nonEmpty += min(check(fmt.Sprintf("case %d", i), rng.IntN(2) == 0, opts, lo, hi, i%10 == 0), 1)
			}
			if nonEmpty < 50 {
				t.Fatalf("only %d of 300 cases kept a version: the fixture does not exercise the filter", nonEmpty)
			}
			// Each day-3 version's own start, under the whole run's window and
			// at an instant inside that version: the edge answers with that
			// version although a later one meets the window too.
			whole := storepkg.QueryOpts{ValidStart: vsDay(0, 0), ValidEnd: vsDay(9, 0), ValidWindowSet: true}
			for _, c := range []struct {
				edge    int // day 3's edge 0 (out, three versions) or 1 (in, two)
				start   types.Instant
				version uint32
			}{{0, vsDay(3, 1), 0}, {0, vsDay(3, 5), 1}, {0, vsDay(3, 9), 2}, {1, vsDay(3, 2), 0}, {1, vsDay(3, 7), 1}} {
				name := fmt.Sprintf("day 3 start %d", c.start)
				incoming := c.edge == 1
				want := []string{fmt.Sprintf("%d/%d/%d", w.byDay[3][c.edge], c.version, c.start)}
				if got := w.oracle(t, incoming, whole, c.start, c.start); !slices.Equal(got, want) {
					t.Fatalf("%s: the oracle answers %v, want %v", name, got, want)
				}
				check(name, incoming, whole, c.start, c.start, true)
				check(name+" at an instant inside", incoming, storepkg.QueryOpts{ValidAt: c.start + 1, ValidAtSet: true}, c.start, c.start, true)
			}
		})
	}
}

// TestValidStartRange_OlderVersionAnswers: on every store and the whole-axis
// valid time, an edge whose versions start at 1, 5 and 8 (and one with 1 and
// 5, and one without history starting at 1) answers a start range holding only
// an older start with that version, under a window every version meets and at
// an instant: the start check selects among the versions, it does not test
// the version the read picks without it (the live-row and single-version
// shortcuts included).
func TestValidStartRange_OlderVersionAnswers(t *testing.T) {
	const t1, t5, t8 = types.Instant(1_000), types.Instant(5_000), types.Instant(8_000)
	for _, store := range vsStores {
		t.Run(store, func(t *testing.T) {
			cfg := graphpkg.Config{SnowflakeNodeID: 1, UntimedValidStart: graphpkg.UntimedWholeAxis}
			switch store {
			case "badger":
				bs, err := badgerstore.New(badgerstore.Config{InMemory: true})
				if err != nil {
					t.Fatal(err)
				}
				cfg.Store = bs
			case "tiered":
				ts, err := tieredpkg.New(tieredpkg.Config{InMemory: true, RefLabels: []string{"Proc"}, ShardWindow: 24 * time.Hour, FlushInterval: 1<<63 - 1})
				if err != nil {
					t.Fatal(err)
				}
				cfg.Store = ts
			}
			g, err := graphpkg.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = g.Close() })
			ctx := context.Background()
			var src types.NodeID
			var three, two, one types.RelID
			if err := g.Tx().RunContext(ctx, func(tx *graphpkg.GraphTx) error {
				var ns []types.NodeID
				for range 4 {
					n, err := tx.AddNode([]string{"Proc"}, nil)
					if err != nil {
						return err
					}
					ns = append(ns, n.ID())
				}
				src = ns[0]
				for i, id := range []*types.RelID{&three, &two, &one} {
					r, err := tx.AddRelationshipByID("PROCESS", src, ns[i+1], map[string]any{"tkg_valid_from": int64(t1)})
					if err != nil {
						return err
					}
					*id = r.ID()
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			for _, v := range []struct {
				id   types.RelID
				from types.Instant
			}{{three, t5}, {three, t8}, {two, t5}} {
				if err := g.Tx().RunContext(ctx, func(tx *graphpkg.GraphTx) error {
					_, err := tx.SetRelVersionInterval(v.id, v.from, types.InfiniteValidTo, map[string]any{"v": int64(v.from)})
					return err
				}); err != nil {
					t.Fatal(err)
				}
			}
			window := storepkg.QueryOpts{ValidStart: t1, ValidEnd: math.MaxInt64, ValidWindowSet: true}
			at := func(i types.Instant) storepkg.QueryOpts { return storepkg.QueryOpts{ValidAt: i, ValidAtSet: true} }
			for _, c := range []struct {
				name   string
				opts   storepkg.QueryOpts
				starts types.Instant
				want   []string // "id/version" in ID order
			}{
				{"window, start 1", window, t1, []string{fmt.Sprintf("%d/0", three), fmt.Sprintf("%d/0", two), fmt.Sprintf("%d/0", one)}},
				{"window, start 5", window, t5, []string{fmt.Sprintf("%d/1", three), fmt.Sprintf("%d/1", two)}},
				{"window, start 8", window, t8, []string{fmt.Sprintf("%d/2", three)}},
				{"at 2, start 1", at(t1 + 1), t1, []string{fmt.Sprintf("%d/0", three), fmt.Sprintf("%d/0", two), fmt.Sprintf("%d/0", one)}},
				{"at 6, start 1", at(t5 + 1), t1, []string{fmt.Sprintf("%d/0", one)}},
				{"at 9, start 8", at(t8 + 1), t8, []string{fmt.Sprintf("%d/2", three)}},
				{"at 9, start 5", at(t8 + 1), t5, []string{fmt.Sprintf("%d/1", two)}},
			} {
				opts := withStarts(c.opts, c.starts, c.starts)
				var got, gotIDs, wantIDs []string
				if err := g.Rels().ForEachAdjacentRelAt(src, "PROCESS", false, opts, func(r *types.Relationship) bool {
					got = append(got, fmt.Sprintf("%d/%d", r.ID(), r.Version()))
					return true
				}); err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(got, c.want) {
					t.Fatalf("%s: ForEachAdjacentRelAt %v, want %v", c.name, got, c.want)
				}
				for _, w := range c.want {
					var id int64
					_, _ = fmt.Sscanf(w, "%d/", &id)
					wantIDs = append(wantIDs, fmt.Sprint(id))
				}
				endpoint := func(rel types.RelID, _ types.NodeID) bool { gotIDs = append(gotIDs, fmt.Sprint(rel)); return true }
				if err := g.Rels().ForEachAdjacentEndpointAt(src, "PROCESS", false, opts, endpoint); err != nil {
					t.Fatal(err)
				}
				mctx, _ := storepkg.WithReadBudget(ctx, storepkg.ReadBudget{})
				if err := g.Rels().ForEachAdjacentEndpointAtCtx(mctx, src, "PROCESS", false, opts, endpoint); err != nil {
					t.Fatal(err)
				}
				if want := append(slices.Clone(wantIDs), wantIDs...); !slices.Equal(gotIDs, want) {
					t.Fatalf("%s: ForEachAdjacentEndpointAt and its budgeted door %v, want %v", c.name, gotIDs, want)
				}
			}
		})
	}
}

// TestValidStartRange_ReadsOnlyMeetingShards: a filtered read opens the closed
// day shards whose sealed starts meet the range and the one whose range is
// unknown (day 0, hot at the restart), no other; the unfiltered read opens
// every day. Day 2 holds a version starting on day 4 and is read for day 4;
// day 1, written after its seal, was resealed with the late starts.
func TestValidStartRange_ReadsOnlyMeetingShards(t *testing.T) {
	w := vsOpen(t, "tiered")
	window := storepkg.QueryOpts{ValidStart: vsDay(0, 0), ValidEnd: vsDay(8, 0), ValidWindowSet: true}
	entry := func(d int) tieredpkg.ShardEntry {
		for _, e := range w.ts.CatalogForTest().EventShards() {
			if e.TimeStart.Equal(vsStart.Add(time.Duration(d) * 24 * time.Hour)) {
				return e
			}
		}
		t.Fatalf("no shard for day %d", d)
		return tieredpkg.ShardEntry{}
	}
	if e := entry(0); e.RelHull != nil {
		t.Fatalf("day 0 (hot at the restart) recorded the hull %+v, want none", *e.RelHull)
	}
	if e := entry(1); e.RelHull == nil || e.RelHull.StartLo != vsDay(1, 1) || e.RelHull.StartHi != vsDay(1, 22) {
		t.Fatalf("day 1 resealed with the hull %+v, want starts %d..%d (the late writes widened it)", e.RelHull, vsDay(1, 1), vsDay(1, 22))
	}
	if e := entry(2); e.RelHull == nil || e.RelHull.StartHi != vsDay(4, 9) {
		t.Fatalf("day 2 sealed with the hull %+v, want its history row's day-4 start", e.RelHull)
	}
	for _, c := range []struct {
		name     string
		filtered bool
		from, to types.Instant
		opens    uint64
		answer   int // versions handed out, both directions; -1: not checked here (the equality test does)
	}{
		{"day 3", true, vsDay(3, 0), vsDay(4, 0) - 1, 3, 4},              // day 3, day 2 (its starts span days 2 to 4), day 0
		{"day 4", true, vsDay(4, 0), vsDay(5, 0) - 1, 3, -1},             // day 4, day 2 (its history row), day 0
		{"day 5", true, vsDay(5, 0), vsDay(6, 0) - 1, 2, 4},              // day 5 and day 0
		{"day 1's late starts", true, vsDay(1, 19), vsDay(1, 23), 2, -1}, // day 1 (resealed wider) and day 0
		{"before any start", true, vsDay(-3, 0), vsDay(-1, 0), 1, 0},     // day 0 alone
		{"unfiltered", false, 0, 0, 6, -1},                               // every day
	} {
		opts := window
		if c.filtered {
			opts = withStarts(window, c.from, c.to)
		}
		w.seal()
		before := w.coldOpens(t)
		n := len(w.read(t, false, opts))
		n += len(w.read(t, true, opts))
		if got := w.coldOpens(t) - before; got != c.opens {
			t.Fatalf("%s: opened %d closed shards, want %d", c.name, got, c.opens)
		}
		if c.answer >= 0 && n != c.answer {
			t.Fatalf("%s: %d versions, want %d", c.name, n, c.answer)
		}
		// The budgeted door charges the same opens.
		w.seal()
		mctx, meter := storepkg.WithReadBudget(context.Background(), storepkg.ReadBudget{})
		if err := w.g.Rels().ForEachAdjacentEndpointAtCtx(mctx, w.src, "PROCESS", true, opts, func(types.RelID, types.NodeID) bool { return true }); err != nil {
			t.Fatal(err)
		}
		if got := meter.Work().ShardOpens; got != c.opens {
			t.Fatalf("%s budgeted: charged %d shard opens, want %d", c.name, got, c.opens)
		}
	}
}

// TestValidStartRange_RefusedElsewhere: a door that does not take the filter
// refuses it, as does the adjacency door without a temporal filter; an empty
// range is an invalid time range.
func TestValidStartRange_RefusedElsewhere(t *testing.T) {
	g, err := graphpkg.New(graphpkg.Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = g.Close() }()
	ctx := context.Background()
	var a, b types.NodeID
	if err := g.Tx().RunContext(ctx, func(tx *graphpkg.GraphTx) error {
		na, err := tx.AddNode([]string{"Proc"}, nil)
		if err != nil {
			return err
		}
		nb, err := tx.AddNode([]string{"Proc"}, nil)
		if err != nil {
			return err
		}
		a, b = na.ID(), nb.ID()
		_, err = tx.AddRelationshipByID("PROCESS", a, b, map[string]any{"tkg_valid_from": int64(10)})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	starts := withStarts(storepkg.QueryOpts{}, 0, 100)
	if _, err := g.Rels().ByType("PROCESS", starts); !errors.Is(err, graphpkg.ErrValidStartRangeUnsupported) {
		t.Fatalf("ByType: %v, want ErrValidStartRangeUnsupported", err)
	}
	if _, err := g.Nodes().ByLabel("Proc", withStarts(storepkg.QueryOpts{ValidAt: 50, ValidAtSet: true}, 0, 100)); !errors.Is(err, graphpkg.ErrValidStartRangeUnsupported) {
		t.Fatalf("ByLabel: %v, want ErrValidStartRangeUnsupported", err)
	}
	visit := func(*types.Relationship) bool { return true }
	if err := g.Rels().ForEachAdjacentRelAt(a, "PROCESS", false, starts, visit); !errors.Is(err, graphpkg.ErrValidStartRangeUnsupported) {
		t.Fatalf("ForEachAdjacentRelAt without a temporal filter: %v, want ErrValidStartRangeUnsupported", err)
	}
	empty := withStarts(storepkg.QueryOpts{ValidAt: 50, ValidAtSet: true}, 100, 0)
	if err := g.Rels().ForEachAdjacentRelAt(a, "PROCESS", false, empty, visit); !errors.Is(err, storepkg.ErrInvalidTimeRange) {
		t.Fatalf("an empty range: %v, want ErrInvalidTimeRange", err)
	}
	n := 0
	if err := g.Rels().ForEachAdjacentEndpointAt(b, "PROCESS", true, withStarts(storepkg.QueryOpts{ValidAt: 50, ValidAtSet: true}, 10, 10), func(types.RelID, types.NodeID) bool { n++; return true }); err != nil || n != 1 {
		t.Fatalf("memory store, start in range: %d, %v; want the edge", n, err)
	}
}
