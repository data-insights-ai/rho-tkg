package graph_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	graphpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	tieredpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/tiered"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// Valid-start filter (VALIDSTART). Sigma probes a node's source edges with an
// overlap window and keeps only the edges starting at the probe's instant;
// edges with an open end overlap every later window, so without the filter
// every day shard holding the type is read. The fixture is ai-soc's v6 store
// (day shards minted at valid time, rels by mint, a reference label): PROCESS
// edges in and out of one node over six days, with history versions, a day
// whose shard was hot at a restart (its range is unknown) and late writes into
// a sealed day.

var vsStart = time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)

func vsDay(d int, h int) types.Instant {
	return types.Instant(vsStart.Add(time.Duration(d)*24*time.Hour + time.Duration(h)*time.Hour).UnixMilli())
}

type vsWorld struct {
	dir   string
	clock *atomic.Int64
	g     *graphpkg.Graph
	ts    *tieredpkg.Store
	src   types.NodeID
	peers []types.NodeID
	byDay map[int][]types.RelID // the edges minted on each day
}

func (w *vsWorld) open(t *testing.T) {
	t.Helper()
	ts, err := tieredpkg.New(tieredpkg.Config{DataDir: w.dir, RefLabels: []string{"Proc"},
		ShardWindow: 24 * time.Hour, ShardWindowLocation: time.UTC, ColdAfter: 48 * time.Hour, MaxOpenColdShards: 16,
		MintAtValidFrom: true, RelsByMint: true, Clock: func() time.Time { return time.UnixMilli(w.clock.Load()) }})
	if err != nil {
		t.Fatal(err)
	}
	g, err := graphpkg.New(graphpkg.Config{Store: ts, SnowflakeNodeID: 1, UntimedValidStart: graphpkg.UntimedUnbounded})
	if err != nil {
		t.Fatal(errors.Join(err, ts.Close()))
	}
	w.g, w.ts = g, ts
}

func (w *vsWorld) at(t *testing.T, d, h int) {
	t.Helper()
	w.clock.Store(int64(vsDay(d, h)))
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
	w.ts.SetIdleTimeoutForTest(-time.Millisecond)
	w.ts.CloseIdleShardsForTest()
}

func vsOpen(t *testing.T) *vsWorld {
	t.Helper()
	w := &vsWorld{dir: t.TempDir(), clock: &atomic.Int64{}, byDay: map[int][]types.RelID{}}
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
	// opens with rows, so its range of starts stays unknown.
	w.at(t, 0, 12)
	w.edges(t, 0)
	if err := w.g.Close(); err != nil {
		t.Fatal(err)
	}
	w.open(t)
	t.Cleanup(func() {
		if err := w.g.Close(); err != nil {
			t.Error(err)
		}
	})
	for d := 1; d <= 5; d++ {
		w.at(t, d, 12)
		w.edges(t, d)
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

// TestValidStartRange_AnswerEqualsFilteredOverlap: over random windows, start
// ranges and directions, the filtered read hands out exactly the versions of
// the unfiltered read whose effective valid start lies in the range, through
// the plain doors and the budgeted endpoint door.
func TestValidStartRange_AnswerEqualsFilteredOverlap(t *testing.T) {
	w := vsOpen(t)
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
		incoming := rng.IntN(2) == 0
		var want []string
		for _, v := range w.read(t, incoming, opts) {
			var id, ver, start int64
			if _, err := fmt.Sscanf(v, "%d/%d/%d", &id, &ver, &start); err != nil {
				t.Fatal(err)
			}
			if types.Instant(start) >= lo && types.Instant(start) <= hi {
				want = append(want, v)
			}
		}
		got := w.read(t, incoming, withStarts(opts, lo, hi))
		if !slices.Equal(got, want) {
			t.Fatalf("case %d (opts %+v, starts %d..%d, incoming %v): got %v, want %v", i, opts, lo, hi, incoming, got, want)
		}
		nonEmpty += min(len(want), 1)
		if i%10 == 0 {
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
				t.Fatalf("case %d budgeted: got %v, want %v", i, ids, wantIDs)
			}
		}
	}
	if nonEmpty < 50 {
		t.Fatalf("only %d of 300 cases kept a version: the fixture does not exercise the filter", nonEmpty)
	}
}

// TestValidStartRange_ReadsOnlyMeetingShards: a filtered read opens the closed
// day shards whose sealed starts meet the range and the one whose range is
// unknown (day 0, hot at the restart), no other; the unfiltered read opens
// every day. Day 2 holds a version starting on day 4 and is read for day 4;
// day 1, written after its seal, was resealed with the late starts.
func TestValidStartRange_ReadsOnlyMeetingShards(t *testing.T) {
	w := vsOpen(t)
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
	if e := entry(0); e.RelStarts {
		t.Fatalf("day 0 (hot at the restart) recorded starts %d..%d, want none", e.RelStartLo, e.RelStartHi)
	}
	if e := entry(1); !e.RelStarts || e.RelStartLo != int64(vsDay(1, 1)) || e.RelStartHi != int64(vsDay(1, 22)) {
		t.Fatalf("day 1 resealed with starts %v %d..%d, want %d..%d (the late writes widened it)", e.RelStarts, e.RelStartLo, e.RelStartHi, vsDay(1, 1), vsDay(1, 22))
	}
	if e := entry(2); !e.RelStarts || e.RelStartHi != int64(vsDay(4, 9)) {
		t.Fatalf("day 2 sealed with starts %v ..%d, want its history row's day-4 start", e.RelStarts, e.RelStartHi)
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
