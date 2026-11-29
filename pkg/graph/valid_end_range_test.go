package graph_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	graphpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	tieredpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/tiered"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// Valid-end pruning (VALIDEND). Sigma probes an indexed edge source by
// property under a valid-time window; the source's edges are closed (valid
// one hour each), so a day shard whose edges of the type all ended before the
// window holds no answer, while another type's open-ended edges on the same
// shard answer every later window. The fixture is ai-soc's store layout (day
// shards minted at valid time, rels by mint, a reference label, at most two
// open cold shards): BACKGROUND edges on days 1 to 3, one of day 1's with a
// later version on the same day, and an open-ended PROCESS edge on day 1.

type veWorld struct {
	dir   string
	clock *atomic.Int64
	g     *graphpkg.Graph
	ts    *tieredpkg.Store
	a, b  types.NodeID
	bg    map[int][]types.RelID // BACKGROUND edges by day
	proc  types.RelID
}

func (w *veWorld) open(t *testing.T) {
	t.Helper()
	ts, err := tieredpkg.New(tieredpkg.Config{DataDir: w.dir, RefLabels: []string{"Host"},
		ShardWindow: 24 * time.Hour, ShardWindowLocation: time.UTC, ColdAfter: 48 * time.Hour, MaxOpenColdShards: 2,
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

func (w *veWorld) at(t *testing.T, d, h int) {
	t.Helper()
	w.clock.Store(int64(vsDay(d, h)))
	if err := w.ts.CheckRotationForTest(); err != nil {
		t.Fatal(err)
	}
}

func (w *veWorld) tx(t *testing.T, fn func(tx *graphpkg.GraphTx) error) {
	t.Helper()
	if err := w.g.Tx().RunContext(context.Background(), fn); err != nil {
		t.Fatal(err)
	}
}

// edge writes a typ edge with k = "x" valid [from, to) (to 0: open-ended).
func (w *veWorld) edge(t *testing.T, typ string, from, to types.Instant) types.RelID {
	t.Helper()
	props := map[string]any{"k": "x", "tkg_valid_from": int64(from)}
	if to != 0 {
		props["tkg_valid_to"] = int64(to)
	}
	var id types.RelID
	w.tx(t, func(tx *graphpkg.GraphTx) error {
		r, err := tx.AddRelationshipByID(typ, w.a, w.b, props)
		if err == nil {
			id = r.ID()
		}
		return err
	})
	return id
}

func (w *veWorld) seal() {
	w.ts.SetIdleTimeoutForTest(-time.Millisecond)
	w.ts.CloseIdleShardsForTest()
}

func veOpen(t *testing.T) *veWorld {
	t.Helper()
	w := &veWorld{dir: t.TempDir(), clock: &atomic.Int64{}, bg: map[int][]types.RelID{}}
	w.clock.Store(int64(vsDay(0, 0)))
	w.open(t)
	t.Cleanup(func() {
		if err := w.g.Close(); err != nil {
			t.Error(err)
		}
	})
	for _, typ := range []string{"BACKGROUND", "PROCESS"} {
		if err := w.g.Index().CreateRelProperty(typ, "k"); err != nil {
			t.Fatal(err)
		}
	}
	w.tx(t, func(tx *graphpkg.GraphTx) error {
		a, err := tx.AddNode([]string{"Host"}, nil)
		if err != nil {
			return err
		}
		b, err := tx.AddNode([]string{"Host"}, nil)
		w.a, w.b = a.ID(), b.ID()
		return err
	})
	for d := 1; d <= 3; d++ {
		w.at(t, d, 12)
		for h := 1; h <= 3; h++ {
			w.bg[d] = append(w.bg[d], w.edge(t, "BACKGROUND", vsDay(d, h), vsDay(d, h+1)))
		}
		if d == 1 {
			w.proc = w.edge(t, "PROCESS", vsDay(1, 4), 0)
			// A later version inside day 1 widens the day's BACKGROUND ends.
			w.tx(t, func(tx *graphpkg.GraphTx) error {
				_, err := tx.SetRelVersionInterval(w.bg[1][0], vsDay(1, 6), vsDay(1, 7), map[string]any{"k": "x"})
				return err
			})
		}
	}
	w.at(t, 6, 12)
	w.seal()
	return w
}

// probe runs the property lookup under the window [from, to), plain and
// budgeted, and returns the IDs (both doors must agree) and the closed shards
// each opened.
func (w *veWorld) probe(t *testing.T, typ string, from, to types.Instant) (ids []types.RelID, opens, charged uint64) {
	t.Helper()
	opts := storepkg.QueryOpts{ValidStart: from, ValidEnd: to, ValidWindowSet: true}
	w.seal()
	before, err := w.g.Tier().ShardAccessStats()
	if err != nil {
		t.Fatal(err)
	}
	rels, err := w.g.Rels().ByTypeAndProperty(typ, "k", "x", opts)
	if err != nil {
		t.Fatal(err)
	}
	after, err := w.g.Tier().ShardAccessStats()
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rels {
		ids = append(ids, r.ID())
	}
	w.seal()
	mctx, meter := storepkg.WithReadBudget(context.Background(), storepkg.ReadBudget{})
	budgeted, err := w.g.Rels().ByTypeAndPropertyCtx(mctx, typ, "k", "x", opts)
	if err != nil {
		t.Fatal(err)
	}
	var bids []types.RelID
	for _, r := range budgeted {
		bids = append(bids, r.ID())
	}
	if !slices.Equal(bids, ids) {
		t.Fatalf("%s [%d, %d): budgeted door %v, plain %v", typ, from, to, bids, ids)
	}
	return ids, after.ColdOpens - before.ColdOpens, meter.Work().ShardOpens
}

type veCase struct {
	name     string
	typ      string
	from, to types.Instant
	want     func(w *veWorld) []types.RelID
	opens    uint64 // closed shards opened with the recorded hulls
	old      uint64 // closed shards an old catalog, without them, reads at least: every day
}

var veCases = []veCase{
	// Day 3's window: days 1 and 2 hold BACKGROUND edges that all ended.
	{"background day 3", "BACKGROUND", vsDay(3, 0), vsDay(3, 12), func(w *veWorld) []types.RelID { return w.bg[3] }, 1, 3},
	// The later version on day 1 is the only one meeting [1h6, 1h7).
	{"background day 1's version", "BACKGROUND", vsDay(1, 6), vsDay(1, 7), func(w *veWorld) []types.RelID { return w.bg[1][:1] }, 1, 3},
	// After every BACKGROUND edge ended: no shard is opened.
	{"background day 4", "BACKGROUND", vsDay(4, 0), vsDay(5, 0), func(*veWorld) []types.RelID { return nil }, 0, 3},
	// The open-ended PROCESS edge keeps day 1 in every later window of its
	// type; days 2 and 3 hold no PROCESS row.
	{"process day 3", "PROCESS", vsDay(3, 0), vsDay(3, 12), func(w *veWorld) []types.RelID { return []types.RelID{w.proc} }, 1, 3},
}

// TestValidEndRange_PropertyLookupSkipsEndedShards: a property lookup under a
// valid-time window opens only the closed day shards whose rows of the type
// can meet it, answers what the unpruned read (an old catalog without the
// recorded hulls, which reads every shard) answers, and both doors charge the
// same opens.
func TestValidEndRange_PropertyLookupSkipsEndedShards(t *testing.T) {
	w := veOpen(t)
	sorted := func(ids []types.RelID) []types.RelID {
		ids = slices.Clone(ids)
		slices.Sort(ids)
		return ids
	}
	got := map[string][]types.RelID{}
	for _, c := range veCases {
		ids, opens, charged := w.probe(t, c.typ, c.from, c.to)
		if !slices.Equal(sorted(ids), sorted(c.want(w))) {
			t.Fatalf("%s: got %v, want %v", c.name, ids, c.want(w))
		}
		if opens != c.opens || charged != c.opens {
			t.Fatalf("%s: opened %d closed shards (charged %d), want %d", c.name, opens, charged, c.opens)
		}
		got[c.name] = ids
	}

	// The store's own windowed doors pick their shards in the same place: all
	// relationships under day 4's window read day 1 (its open PROCESS edge)
	// and no other day.
	w.seal()
	before, err := w.g.Tier().ShardAccessStats()
	if err != nil {
		t.Fatal(err)
	}
	all, err := w.ts.AllRelationships(storepkg.QueryOpts{ValidStart: vsDay(4, 0), ValidEnd: vsDay(5, 0), ValidWindowSet: true})
	if err != nil {
		t.Fatal(err)
	}
	after, err := w.g.Tier().ShardAccessStats()
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 1 || all[0].ID() != w.proc || after.ColdOpens-before.ColdOpens != 1 {
		t.Fatalf("all relationships in day 4: %d rows, %d closed shards opened; want the PROCESS edge from one", len(all), after.ColdOpens-before.ColdOpens)
	}

	// An old catalog: the entries carry no recorded hull, so every shard is
	// read, with the same answers.
	if err := w.g.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(w.dir, "meta", "shard_catalog.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var cat map[string]any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber() // the IDs and instants keep every digit
	if err := dec.Decode(&cat); err != nil {
		t.Fatal(err)
	}
	stripped := 0
	for _, s := range cat["shards"].([]any) {
		e := s.(map[string]any)
		if _, ok := e["rel_hull"]; ok {
			stripped++
		}
		delete(e, "rel_hull")
	}
	if stripped < 3 {
		t.Fatalf("%d catalog entries recorded a hull, want the three day shards", stripped)
	}
	if raw, err = json.Marshal(cat); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	w.open(t)
	for _, c := range veCases {
		ids, opens, _ := w.probe(t, c.typ, c.from, c.to)
		if !slices.Equal(ids, got[c.name]) {
			t.Fatalf("%s on the old catalog: got %v, want %v", c.name, ids, got[c.name])
		}
		if opens < c.old {
			t.Fatalf("%s on the old catalog: opened %d closed shards, want at least %d", c.name, opens, c.old)
		}
	}
}
