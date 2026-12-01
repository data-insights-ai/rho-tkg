package graph_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/data-insights-ai/rho-tkg/v4/internal/testtier"
	graphpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/storeutil"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	badgerstore "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/badger"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/tiered"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
	badgerv4 "github.com/dgraph-io/badger/v4"
)

// byStartKinds are the stores that keep the adjacency ordered by valid start:
// the memory store; a badger store made with the option, read with its edges
// still in the write buffer and after a flush; a tiered store made with the
// option, with day shards minted at valid time, edges by mint and its cold
// days closed before each read.
var byStartKinds = []string{"memory", "badger", "badger flushed", "tiered"}

// byStartBase is the first day of the fixture's time.
var byStartBase = time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)

// byStartAt is step s of the fixture's time: step 1000 is the first day's
// midnight, a step is 20 minutes, so the writes of a test span several days.
func byStartAt(s int) types.Instant {
	return types.Instant(byStartBase.Add(time.Duration(s-1000) * 20 * time.Minute).UnixMilli())
}

// byStartClock is a tiered store's clock: after every day written, so each
// written day is cold.
var byStartClock = byStartBase.Add(60 * 24 * time.Hour)

// byStartTiered opens the tiered store of the fixture on dir.
func byStartTiered(dir string, option bool) (*tiered.Store, error) {
	return tiered.New(tiered.Config{DataDir: dir, RefLabels: []string{"File", "Proc"},
		ShardWindow: 24 * time.Hour, ShardWindowLocation: time.UTC, ColdAfter: 48 * time.Hour,
		MintAtValidFrom: true, RelsByMint: true, AdjacencyByValidStart: option, MemTableSize: 8 << 20,
		Clock: func() time.Time { return byStartClock }})
}

// byStartSeal closes every open cold shard of ts.
func byStartSeal(ts *tiered.Store) {
	ts.SetIdleTimeoutForTest(-time.Millisecond)
	ts.CloseIdleShardsForTest()
}

// byStartWorld is one hub node with relationships of two types in and out of
// it, each with a claimed valid start.
type byStartWorld struct {
	g     *graphpkg.Graph
	hub   types.NodeID
	peer  types.NodeID
	flush func() // commits a badger store's write buffer when its kind says so; closes a tiered store's cold days
	seal  func() // closes a tiered store's cold days; nil for the other kinds
}

// byStartGraph opens a graph of kind, on dir for a badger or tiered store (""
// for a new one), the store with or without the option. It returns the
// world's flush and seal.
func byStartGraph(t *testing.T, kind, dir string, option bool) (*graphpkg.Graph, func(), func()) {
	t.Helper()
	cfg := graphpkg.Config{SnowflakeNodeID: 1, UntimedValidStart: graphpkg.UntimedUnbounded, AllowReset: true}
	flush := func() {}
	var seal func()
	if dir == "" && kind != "memory" {
		dir = t.TempDir()
	}
	switch kind {
	case "tiered":
		ts, err := byStartTiered(dir, option)
		if err != nil {
			t.Fatal(err)
		}
		cfg.Store = ts
		seal = func() { byStartSeal(ts) }
		flush = seal
	case "badger", "badger flushed":
		bs, err := badgerstore.New(badgerstore.Config{Dir: dir, AdjacencyByValidStart: option, FlushInterval: time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		cfg.Store = bs
		if kind == "badger flushed" {
			flush = func() {
				if err := bs.Flush(); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	g, err := graphpkg.New(cfg)
	if err != nil {
		if cfg.Store != nil {
			err = errors.Join(err, cfg.Store.Close())
		}
		t.Fatal(err)
	}
	return g, flush, seal
}

// byStartOn puts the hub and its peer into g.
func byStartOn(t *testing.T, g *graphpkg.Graph, flush, seal func()) *byStartWorld {
	t.Helper()
	w := &byStartWorld{g: g, flush: flush, seal: seal}
	w.tx(t, func(tx *graphpkg.GraphTx) error {
		h, err := tx.AddNode([]string{"File"}, nil)
		if err != nil {
			return err
		}
		p, err := tx.AddNode([]string{"Proc"}, nil)
		w.hub, w.peer = h.ID(), p.ID()
		return err
	})
	return w
}

func byStartOpen(t *testing.T, kind string) *byStartWorld {
	t.Helper()
	if kind == "tiered" {
		testtier.Slow(t) // its reads open the closed days again and again
	}
	g, flush, seal := byStartGraph(t, kind, "", true)
	t.Cleanup(func() { _ = g.Close() })
	return byStartOn(t, g, flush, seal)
}

func (w *byStartWorld) tx(t *testing.T, fn func(tx *graphpkg.GraphTx) error) {
	t.Helper()
	if err := w.g.Tx().RunContext(context.Background(), fn); err != nil {
		t.Fatal(err)
	}
}

// add writes relationship number n of typ into the hub (or out of it)
// starting at step start (byStartAt).
func (w *byStartWorld) add(tx *graphpkg.GraphTx, typ string, incoming bool, start int, n int) (types.RelID, error) {
	from, to := w.hub, w.peer
	if incoming {
		from, to = w.peer, w.hub
	}
	r, err := tx.AddRelationshipByID(typ, from, to, map[string]any{"tkg_valid_from": int64(byStartAt(start)), "n": int64(n)})
	if err != nil {
		return 0, err
	}
	return r.ID(), nil
}

// byStartRow is a row as the tests compare it: its start and its number.
func byStartRow(r *types.Relationship) string {
	n, _ := r.GetProperty("n")
	return fmt.Sprintf("%d/%v", r.EffectiveValidFrom(), n)
}

// read is the door's answer, and the candidates the read counted.
func (w *byStartWorld) read(t *testing.T, typ string, incoming bool, starts storepkg.ValidStartRange, descending bool, limit int) ([]string, uint64) {
	t.Helper()
	ctx, meter := storepkg.WithReadBudget(context.Background(), storepkg.ReadBudget{})
	var got []string
	err := w.g.Rels().ForEachAdjacentByValidStart(ctx, w.hub, typ, incoming, starts, descending, func(r *types.Relationship) bool {
		got = append(got, byStartRow(r))
		return limit == 0 || len(got) < limit
	})
	if err != nil {
		t.Fatal(err)
	}
	return got, meter.Work().Candidates
}

// oracle is the live adjacency of the type at the hub, filtered by start and
// sorted by (start, ID).
func (w *byStartWorld) oracle(t *testing.T, typ string, incoming bool, starts storepkg.ValidStartRange, descending bool) []string {
	t.Helper()
	rows, err := w.g.Rels().Outgoing(w.hub, typ)
	if incoming {
		rows, err = w.g.Rels().Incoming(w.hub, typ)
	}
	if err != nil {
		t.Fatal(err)
	}
	rows = slices.DeleteFunc(slices.Clone(rows), func(r *types.Relationship) bool { return !starts.Contains(r.EffectiveValidFrom()) })
	slices.SortFunc(rows, func(a, b *types.Relationship) int {
		if c := cmp.Compare(a.EffectiveValidFrom(), b.EffectiveValidFrom()); c != 0 {
			return c
		}
		return cmp.Compare(a.ID(), b.ID())
	})
	if descending {
		slices.Reverse(rows)
	}
	var out []string
	for _, r := range rows {
		out = append(out, byStartRow(r))
	}
	return out
}

// byStartSteps is the range of starts from step a to step b.
func byStartSteps(a, b int) storepkg.ValidStartRange {
	return storepkg.ValidStartRange{From: byStartAt(a), To: byStartAt(b)}
}

var byStartRanges = []storepkg.ValidStartRange{
	{From: math.MinInt64, To: math.MaxInt64}, byStartSteps(1000, 1000), byStartSteps(1040, 1070),
	byStartSteps(900, 999), byStartSteps(1119, 1300), byStartSteps(2000, 3000),
}

// answers is the door's answer for every type, direction, order and range,
// each checked against the oracle, also when ended after three rows.
func (w *byStartWorld) answers(t *testing.T) []string {
	t.Helper()
	if w.seal != nil {
		w.seal()
	}
	var all []string
	for _, typ := range []string{"LOAD", "WRITE"} {
		for _, incoming := range []bool{false, true} {
			for _, descending := range []bool{false, true} {
				for _, starts := range byStartRanges {
					want := w.oracle(t, typ, incoming, starts, descending)
					got, _ := w.read(t, typ, incoming, starts, descending, 0)
					if !slices.Equal(got, want) {
						t.Errorf("%s incoming=%v descending=%v starts=[%d, %d]: %d rows, want %d\n got %v\nwant %v", typ, incoming, descending, starts.From, starts.To, len(got), len(want), got, want)
					}
					if len(want) > 3 {
						if got, _ := w.read(t, typ, incoming, starts, descending, 3); !slices.Equal(got, want[:3]) {
							t.Errorf("%s incoming=%v descending=%v starts=[%d, %d], ended after 3 rows: %v, want %v", typ, incoming, descending, starts.From, starts.To, got, want[:3])
						}
					}
					all = append(all, got...)
				}
			}
		}
	}
	return all
}

// The work of a read by valid start does not grow with the node: the latest
// relationship of a type before an instant costs, at a node of 1,000 of them
// among as many of another type, at most 1.2 times the candidates it costs at
// 10; on badger with every edge in the write buffer, and after a flush. The
// node has one relationship of each type two weeks earlier, so on tiered every
// size has an earlier day.
func TestAdjacentByValidStart_WorkDoesNotGrowWithTheNode(t *testing.T) {
	for _, kind := range byStartKinds {
		t.Run(kind, func(t *testing.T) {
			w := byStartOpen(t, kind)
			w.tx(t, func(tx *graphpkg.GraphTx) error {
				for _, typ := range []string{"LOAD", "WRITE"} {
					if _, err := w.add(tx, typ, true, 0, -1); err != nil {
						return err
					}
				}
				return nil
			})
			n := 0
			var cost [3]uint64
			for i, size := range []int{10, 100, 1000} {
				w.tx(t, func(tx *graphpkg.GraphTx) error {
					for ; n < size; n++ {
						if _, err := w.add(tx, "LOAD", true, 1000+n, n); err != nil {
							return err
						}
						if _, err := w.add(tx, "WRITE", true, 1000+n, n); err != nil {
							return err
						}
					}
					return nil
				})
				w.flush()
				got, c := w.read(t, "LOAD", true, storepkg.ValidStartRange{From: math.MinInt64, To: byStartAt(1000 + n/2)}, true, 1)
				if want := fmt.Sprintf("%d/%d", byStartAt(1000+n/2), n/2); len(got) != 1 || got[0] != want {
					t.Fatalf("at %d relationships: the latest before the instant: %v, want [%s]", size, got, want)
				}
				cost[i] = c
			}
			t.Logf("candidates of the latest-before read at 10 / 100 / 1,000 relationships: %d / %d / %d", cost[0], cost[1], cost[2])
			if cost[0] == 0 || float64(cost[2]) > 1.2*float64(cost[0]) {
				t.Errorf("the latest-before read counts %d candidates at 1,000 relationships, %d at 10: want at most 1.2 times", cost[2], cost[0])
			}
		})
	}
}

// byStartWrites writes numbered relationships at random starts and then
// changes some of them; it keeps their IDs per direction.
type byStartWrites struct {
	ids map[bool][]types.RelID
}

// create writes relationships from to to of the one sequence of 300, so a
// run can stop half way and go on.
func (bw *byStartWrites) create(t *testing.T, w *byStartWorld, from, to int) {
	t.Helper()
	if bw.ids == nil {
		bw.ids = map[bool][]types.RelID{}
	}
	rng := rand.New(rand.NewPCG(1, 2))
	w.tx(t, func(tx *graphpkg.GraphTx) error {
		for i := range to {
			typ := []string{"LOAD", "WRITE"}[i%2]
			incoming := i%3 != 0
			start := 1000 + rng.IntN(120)
			if i < from {
				continue
			}
			id, err := w.add(tx, typ, incoming, start, i)
			if err != nil {
				return err
			}
			bw.ids[incoming] = append(bw.ids[incoming], id)
		}
		return nil
	})
}

// batch writes 40 relationships of each type, numbered from 1000, in one
// batch write per type.
func (bw *byStartWrites) batch(t *testing.T, w *byStartWorld) {
	t.Helper()
	rng := rand.New(rand.NewPCG(5, 6))
	w.tx(t, func(tx *graphpkg.GraphTx) error {
		for k, typ := range []string{"LOAD", "WRITE"} {
			specs := make([]graphpkg.RelCreate, 40)
			for i := range specs {
				specs[i] = graphpkg.RelCreate{StartID: w.peer, EndID: w.hub, Props: map[string]any{"tkg_valid_from": int64(byStartAt(1000 + rng.IntN(120))), "n": int64(1000 + 40*k + i)}}
				if k == 1 {
					specs[i].StartID, specs[i].EndID = w.hub, w.peer
				}
			}
			if _, err := tx.AddRelationships(typ, specs); err != nil {
				return err
			}
		}
		return nil
	})
}

// change moves the start of some relationships, updates others keeping the
// start, deletes and retracts others.
func (bw *byStartWrites) change(t *testing.T, w *byStartWorld) {
	t.Helper()
	rng := rand.New(rand.NewPCG(3, 4))
	w.tx(t, func(tx *graphpkg.GraphTx) error {
		for _, incoming := range []bool{false, true} {
			for i, id := range bw.ids[incoming] {
				start := byStartAt(900 + rng.IntN(400))
				var err error
				switch i % 7 {
				case 1:
					_, err = tx.SetRelVersionInterval(id, start, 0, map[string]any{"v": int64(i)})
				case 2:
					_, err = tx.UpdateRelationship(id, map[string]any{"tkg_valid_to": int64(byStartAt(5000 + i))})
				case 3:
					err = tx.DeleteRelationship(id)
				case 4:
					err = tx.RetractRelationship(id)
				case 5:
					_, err = tx.UpdateRelationship(id, map[string]any{"tkg_valid_from": int64(byStartAt(1400 + i))}) // after every start written
				}
				if err != nil {
					return err
				}
			}
		}
		return nil
	})
}

// The door's answer is the live adjacency of the type, filtered by start and
// sorted by (start, ID): both directions and orders, after writes out of time
// order, equal starts, a start moved in place and by an update, an update that
// keeps the start, a
// retraction and deletes; on badger the changes are buffered over committed
// entries.
func TestAdjacentByValidStart_EqualsSortedFilteredAdjacency(t *testing.T) {
	for _, kind := range byStartKinds {
		t.Run(kind, func(t *testing.T) {
			w := byStartOpen(t, kind)
			var bw byStartWrites
			bw.create(t, w, 0, 300)
			w.flush()
			bw.batch(t, w)
			bw.change(t, w)
			w.answers(t)
		})
	}
}

// Stopping half way, closing the badger or tiered store and reopening it,
// then writing the rest (changes of rows of the first half among them), gives
// the answers of an unbroken run; the marker keeps the entries when the
// reopen leaves the option out.
func TestAdjacentByValidStart_ReopenEqualsUnbroken(t *testing.T) {
	for _, kind := range []string{"badger", "tiered"} {
		t.Run(kind, func(t *testing.T) {
			unbroken := byStartOpen(t, kind)
			var ub byStartWrites
			ub.create(t, unbroken, 0, 150)
			ub.create(t, unbroken, 150, 300)
			ub.batch(t, unbroken)
			ub.change(t, unbroken)
			want := unbroken.answers(t)

			dir := t.TempDir()
			g, _, seal := byStartGraph(t, kind, dir, true)
			w := byStartOn(t, g, func() {}, seal)
			var bw byStartWrites
			bw.create(t, w, 0, 150)
			if err := g.Close(); err != nil {
				t.Fatal(err)
			}
			w.g, _, w.seal = byStartGraph(t, kind, dir, false)
			t.Cleanup(func() { _ = w.g.Close() })
			ctx, meter := storepkg.WithReadBudget(context.Background(), storepkg.ReadBudget{})
			if err := w.g.Rels().ForEachAdjacentByValidStart(ctx, w.hub, "LOAD", true, byStartRanges[0], false, func(*types.Relationship) bool { return true }); err != nil {
				t.Fatal(err)
			}
			if meter.Work().DecodedBytes == 0 {
				t.Error("the read of rows not yet in the cache after the reopen counted no decoded bytes")
			}
			bw.create(t, w, 150, 300)
			bw.batch(t, w)
			bw.change(t, w)
			if got := w.answers(t); !slices.Equal(got, want) {
				t.Errorf("after a reopen: %d answers, want the unbroken run's %d", len(got), len(want))
			}
		})
	}
}

// A reset wipes the entries with the rows and keeps the marker: after it, a
// store written again holds two entries per relationship and the format
// marker of the entries, raised again at an open that finds it lower, and
// the door answers after a reopen without the option.
func TestAdjacentByValidStart_ResetKeepsTheMarker(t *testing.T) {
	dir := t.TempDir()
	g, flush, _ := byStartGraph(t, "badger flushed", dir, true)
	w := byStartOn(t, g, func() {}, nil)
	var bw byStartWrites
	bw.create(t, w, 0, 60)
	flush()
	if err := g.Admin().Reset(); err != nil {
		t.Fatal(err)
	}
	w = byStartOn(t, g, func() {}, nil)
	bw = byStartWrites{}
	bw.create(t, w, 0, 30)
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
	marker := func() uint16 {
		var v uint16
		rawWrite(t, dir, func(txn *badgerv4.Txn) error {
			item, err := txn.Get(storeutil.WireFormatVersionKey)
			if err != nil {
				return err
			}
			return item.Value(func(b []byte) error { v = uint16(b[0])<<8 | uint16(b[1]); return nil })
		})
		return v
	}
	if got := marker(); got != storeutil.AdjacencyByValidStartStoreFormatVersion {
		t.Errorf("format marker after the reset %d, want %d", got, storeutil.AdjacencyByValidStartStoreFormatVersion)
	}
	entries := 0
	rawWrite(t, dir, func(txn *badgerv4.Txn) error {
		for _, tag := range []byte{storeutil.KeyOutByStart, storeutil.KeyInByStart} {
			it := txn.NewIterator(badgerv4.IteratorOptions{Prefix: []byte{tag}})
			for it.Rewind(); it.Valid(); it.Next() {
				entries++
			}
			it.Close()
		}
		return txn.Set(storeutil.WireFormatVersionKey, []byte{0, byte(storeutil.BinaryHashStoreFormatVersion)})
	})
	if entries != 60 {
		t.Errorf("%d entries after the reset and 30 relationships, want 60", entries)
	}
	w.g, _, _ = byStartGraph(t, "badger", dir, false)
	w.answers(t)
	if err := w.g.Close(); err != nil {
		t.Fatal(err)
	}
	if got := marker(); got != storeutil.AdjacencyByValidStartStoreFormatVersion {
		t.Errorf("format marker after an open that found it lower %d, want %d", got, storeutil.AdjacencyByValidStartStoreFormatVersion)
	}
}

// After an unclean history (an entry removed, an entry of a relationship
// whose row is gone, an entry at a start its row does not have), the open
// that rebuilds from the rows (no open image) and the open that applies the
// changes since the image both write the removed entry again and delete the
// other two; a read-only open repairs nothing and answers no row the
// adjacency lacks.
func TestAdjacentByValidStart_RebuildRepairsTheEntries(t *testing.T) {
	for _, mode := range []string{"rebuild", "delta", "read-only"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			g, _, _ := byStartGraph(t, "badger", dir, true)
			w := byStartOn(t, g, func() {}, nil)
			var bw byStartWrites
			bw.create(t, w, 0, 60)
			want := w.answers(t)
			if err := g.Close(); err != nil {
				t.Fatal(err)
			}
			var removed, ghost, moved []byte
			rawWrite(t, dir, func(txn *badgerv4.Txn) error {
				it := txn.NewIterator(badgerv4.IteratorOptions{Prefix: []byte{storeutil.KeyInByStart}})
				for it.Rewind(); it.Valid() && moved == nil; it.Next() {
					if k := it.Item().KeyCopy(nil); removed == nil {
						removed = k
					} else {
						moved = k
					}
				}
				it.Close()
				if moved == nil {
					return errors.New("fewer than two incoming entries")
				}
				ghost = slices.Clone(moved)
				storeutil.PutUint64(ghost, 19, 1<<40) // a relationship without a row
				node, typ := storeutil.ParseIDFromKey(moved, 1), uint16(moved[9])<<8|uint16(moved[10])
				moved = storeutil.AdjByStartKey(true, node, typ, storeutil.AdjByStartOfKey(moved)+1, storeutil.ParseRelIDFromAdjKey(moved))
				if mode == "rebuild" {
					if err := badgerstore.DeleteOpenStateForTest(txn); err != nil {
						return err
					}
				}
				return errors.Join(txn.Delete(removed), txn.Set(ghost, nil), txn.Set(moved, nil))
			})
			if mode == "read-only" {
				bs, err := badgerstore.New(badgerstore.Config{Dir: dir, ReadOnly: true})
				if err != nil {
					t.Fatal(err)
				}
				ro, err := graphpkg.New(graphpkg.Config{Store: bs})
				if err != nil {
					t.Fatal(errors.Join(err, bs.Close()))
				}
				defer func() { _ = ro.Close() }()
				w.g = ro
				for _, typ := range []string{"LOAD", "WRITE"} {
					for _, descending := range []bool{false, true} {
						for _, starts := range byStartRanges {
							oracle := w.oracle(t, typ, true, starts, descending)
							got, _ := w.read(t, typ, true, starts, descending, 0)
							i := 0 // got is the oracle less some rows: each row once, in its order
							for _, row := range got {
								for i < len(oracle) && oracle[i] != row {
									i++
								}
								if i == len(oracle) {
									t.Errorf("%s descending=%v starts=[%d, %d]: %v is not the adjacency %v less some rows", typ, descending, starts.From, starts.To, got, oracle)
									break
								}
								i++
							}
						}
					}
				}
				return
			}
			w.g, _, _ = byStartGraph(t, "badger", dir, true)
			if got := w.answers(t); !slices.Equal(got, want) {
				t.Errorf("after the repair: %d answers, want %d", len(got), len(want))
			}
			if err := w.g.Close(); err != nil {
				t.Fatal(err)
			}
			rawWrite(t, dir, func(txn *badgerv4.Txn) error {
				for _, c := range []struct {
					key  []byte
					want bool
				}{{removed, true}, {ghost, false}, {moved, false}} {
					_, err := txn.Get(c.key)
					if has := err == nil; has != c.want {
						t.Errorf("entry %x present %v after the open, want %v (%v)", c.key, has, c.want, err)
					}
				}
				return nil
			})
		})
	}
}

// A store without the ordered adjacency refuses the door: a badger or tiered
// store made without the option; the option on a badger store that holds
// relationships and no marker, or on a tiered store made without it, fails
// New; a store with the entries refuses a split relationship write, on
// tiered a relationship whose legs lie on two shards. An unknown type answers nothing; an empty range
// is an error.
func TestAdjacentByValidStart_Refusals(t *testing.T) {
	w := byStartOpen(t, "memory")
	all := storepkg.ValidStartRange{From: math.MinInt64, To: math.MaxInt64}
	none := func(*types.Relationship) bool { t.Error("a row from a read that has none"); return true }
	ctx := context.Background()
	if err := w.g.Rels().ForEachAdjacentByValidStart(ctx, w.hub, "NEVER_WRITTEN", true, all, false, none); err != nil {
		t.Errorf("a type never written: %v, want no rows and no error", err)
	}
	if err := w.g.Rels().ForEachAdjacentByValidStart(ctx, w.hub, "LOAD", true, storepkg.ValidStartRange{From: 2, To: 1}, false, none); !errors.Is(err, graphpkg.ErrInvalidTimeRange) {
		t.Errorf("a range that ends before it starts: %v, want ErrInvalidTimeRange", err)
	}

	dir := t.TempDir()
	g, _, _ := byStartGraph(t, "badger", dir, false)
	n, err := g.Nodes().Add(ctx, []string{"File"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	p, err := g.Nodes().Add(ctx, []string{"Proc"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := g.Rels().Add(ctx, "LOAD", p, n, nil); err != nil {
		t.Fatal(err)
	}
	if err := g.Rels().ForEachAdjacentByValidStart(ctx, n.ID(), "LOAD", true, all, false, none); !errors.Is(err, graphpkg.ErrAdjacencyByValidStartUnsupported) {
		t.Errorf("a badger store without the option: %v, want ErrAdjacencyByValidStartUnsupported", err)
	}
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
	if bs, err := badgerstore.New(badgerstore.Config{Dir: dir, AdjacencyByValidStart: true}); !errors.Is(err, graphpkg.ErrAdjacencyByValidStartUnsupported) {
		if err == nil {
			_ = bs.Close()
		}
		t.Errorf("the option on a store with relationships and no marker: %v, want ErrAdjacencyByValidStartUnsupported", err)
	}

	tdir := t.TempDir()
	tg, _, _ := byStartGraph(t, "tiered", tdir, false)
	tn, err := tg.Nodes().Add(ctx, []string{"File"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	tp, err := tg.Nodes().Add(ctx, []string{"Proc"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tg.Rels().Add(ctx, "LOAD", tp, tn, map[string]any{"tkg_valid_from": int64(byStartAt(1000))}); err != nil {
		t.Fatal(err)
	}
	if err := tg.Rels().ForEachAdjacentByValidStart(ctx, tn.ID(), "LOAD", true, all, false, none); !errors.Is(err, graphpkg.ErrAdjacencyByValidStartUnsupported) {
		t.Errorf("a tiered store without the option: %v, want ErrAdjacencyByValidStartUnsupported", err)
	}
	if err := tg.Close(); err != nil {
		t.Fatal(err)
	}
	if ts, err := byStartTiered(tdir, true); !errors.Is(err, graphpkg.ErrAdjacencyByValidStartUnsupported) {
		if err == nil {
			_ = ts.Close()
		}
		t.Errorf("the option on a tiered store made without it: %v, want ErrAdjacencyByValidStartUnsupported", err)
	}
	tg, _, seal := byStartGraph(t, "tiered", "", true)
	defer func() { _ = tg.Close() }()
	tn, err = tg.Nodes().Add(ctx, []string{"File"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	tp, err = tg.Nodes().Add(ctx, []string{"Proc"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ev, err := tg.Nodes().Add(ctx, []string{"Event"}, nil) // not a reference label: an event shard's node
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tg.Rels().Add(ctx, "LOAD", ev, tn, nil); !errors.Is(err, graphpkg.ErrAdjacencyByValidStartUnsupported) {
		t.Errorf("a relationship whose legs lie on two shards: %v, want ErrAdjacencyByValidStartUnsupported", err)
	}
	// The refused batch leaves nothing a read of the node opens a closed day
	// for.
	if err := tg.Tx().RunContext(ctx, func(tx *graphpkg.GraphTx) error {
		_, err := tx.AddRelationships("LOAD", []graphpkg.RelCreate{
			{StartID: tp.ID(), EndID: tn.ID(), Props: map[string]any{"tkg_valid_from": int64(byStartAt(1000))}},
			{StartID: ev.ID(), EndID: tn.ID()},
		})
		return err
	}); !errors.Is(err, graphpkg.ErrAdjacencyByValidStartUnsupported) {
		t.Errorf("a batch with a relationship whose legs lie on two shards: %v, want ErrAdjacencyByValidStartUnsupported", err)
	}
	seal()
	rctx, meter := storepkg.WithReadBudget(ctx, storepkg.ReadBudget{})
	if err := tg.Rels().ForEachAdjacentByValidStart(rctx, tn.ID(), "LOAD", true, all, false, none); err != nil {
		t.Fatal(err)
	}
	if opens := meter.Work().ShardOpens; opens != 0 {
		t.Errorf("a read after the refused batch opened %d shards, want none", opens)
	}
	gone, err := tg.Nodes().Add(ctx, []string{"File"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := tg.Nodes().Delete(ctx, gone.ID()); err != nil {
		t.Fatal(err)
	}
	if err := tg.Rels().ForEachAdjacentByValidStart(ctx, gone.ID(), "LOAD", true, all, false, none); !errors.Is(err, graphpkg.ErrNodeNotFound) {
		t.Errorf("a deleted node: %v, want ErrNodeNotFound", err)
	}

	bs, err := badgerstore.New(badgerstore.Config{Dir: t.TempDir(), AdjacencyByValidStart: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = bs.Close() }()
	if err := bs.PutRelIncoming(2, 1, 1, 3); !errors.Is(err, graphpkg.ErrAdjacencyByValidStartUnsupported) {
		t.Errorf("the incoming half of a split write: %v, want ErrAdjacencyByValidStartUnsupported", err)
	}
	if _, err := bs.DeleteRelEntityAndOut(3); !errors.Is(err, graphpkg.ErrAdjacencyByValidStartUnsupported) {
		t.Errorf("the entity half of a split delete: %v, want ErrAdjacencyByValidStartUnsupported", err)
	}
}

// byStartDay is hour h of day d of the fixture's time.
func byStartDay(d, h int) types.Instant {
	return types.Instant(byStartBase.Add(time.Duration(d)*24*time.Hour + time.Duration(h)*time.Hour).UnixMilli())
}

// byStartTieredWorld opens a new tiered store with the option and puts the
// hub and its peer into it; it returns the store too.
func byStartTieredWorld(t *testing.T) (*byStartWorld, *tiered.Store) {
	t.Helper()
	testtier.Slow(t)
	ts, err := byStartTiered(t.TempDir(), true)
	if err != nil {
		t.Fatal(err)
	}
	g, err := graphpkg.New(graphpkg.Config{SnowflakeNodeID: 1, UntimedValidStart: graphpkg.UntimedUnbounded, AllowReset: true, Store: ts})
	if err != nil {
		t.Fatal(errors.Join(err, ts.Close()))
	}
	t.Cleanup(func() { _ = g.Close() })
	seal := func() { byStartSeal(ts) }
	return byStartOn(t, g, seal, seal), ts
}

// The latest relationship before an instant whose answer lies 1, 4 and 16
// days back, every earlier day closed and holding the type at other nodes,
// opens at the last at most 1.2 times the shards and counts at most 1.2
// times the candidates it does at the first; a node without an earlier
// relationship opens no shard.
func TestAdjacentByValidStart_DaysBackOpenTheSameShards(t *testing.T) {
	w, ts := byStartTieredWorld(t)
	var lone types.NodeID
	w.tx(t, func(tx *graphpkg.GraphTx) error {
		others := make([]types.NodeID, 2)
		for i := range others {
			n, err := tx.AddNode([]string{"Proc"}, nil)
			if err != nil {
				return err
			}
			others[i] = n.ID()
		}
		n, err := tx.AddNode([]string{"File"}, nil)
		if err != nil {
			return err
		}
		lone = n.ID()
		for d := range 20 {
			if _, err := tx.AddRelationshipByID("LOAD", others[0], others[1], map[string]any{"tkg_valid_from": int64(byStartDay(d, 12))}); err != nil {
				return err
			}
		}
		for _, h := range []int{3, 6} {
			if _, err := tx.AddRelationshipByID("LOAD", w.peer, w.hub, map[string]any{"tkg_valid_from": int64(byStartDay(2, h)), "n": int64(h)}); err != nil {
				return err
			}
		}
		_, err = tx.AddRelationshipByID("LOAD", w.peer, lone, map[string]any{"tkg_valid_from": int64(byStartDay(19, 1))})
		return err
	})
	read := func(node types.NodeID, to types.Instant) ([]string, storepkg.ReadWork, uint64) {
		w.seal()
		before := ts.ShardAccessStats().ColdOpens
		ctx, meter := storepkg.WithReadBudget(context.Background(), storepkg.ReadBudget{})
		var got []string
		if err := w.g.Rels().ForEachAdjacentByValidStart(ctx, node, "LOAD", true, storepkg.ValidStartRange{From: math.MinInt64, To: to}, true, func(r *types.Relationship) bool {
			got = append(got, byStartRow(r))
			return false
		}); err != nil {
			t.Fatal(err)
		}
		return got, meter.Work(), ts.ShardAccessStats().ColdOpens - before
	}
	var opens, cands [3]uint64
	for i, back := range []int{1, 4, 16} {
		got, work, cold := read(w.hub, byStartDay(2+back, 12))
		if want := fmt.Sprintf("%d/6", byStartDay(2, 6)); len(got) != 1 || got[0] != want {
			t.Fatalf("%d days back: %v, want [%s]", back, got, want)
		}
		if cold != work.ShardOpens {
			t.Errorf("%d days back: the meter counts %d shard opens, the shards %d", back, work.ShardOpens, cold)
		}
		opens[i], cands[i] = cold, work.Candidates
	}
	t.Logf("shard opens 1 / 4 / 16 days back: %d / %d / %d; candidates: %d / %d / %d", opens[0], opens[1], opens[2], cands[0], cands[1], cands[2])
	if opens[0] == 0 || float64(opens[2]) > 1.2*float64(opens[0]) {
		t.Errorf("16 days back opens %d shards, 1 day back %d: want at most 1.2 times", opens[2], opens[0])
	}
	if float64(cands[2]) > 1.2*float64(cands[0]) {
		t.Errorf("16 days back counts %d candidates, 1 day back %d: want at most 1.2 times", cands[2], cands[0])
	}
	if got, work, cold := read(lone, byStartDay(18, 0)); len(got) != 0 || cold != 0 || work.ShardOpens != 0 {
		t.Errorf("a node without an earlier relationship: %v, %d shards opened (meter %d), want none", got, cold, work.ShardOpens)
	}
}

// An edge written into a closed day, starts moved to a later and an earlier
// day, and edges without a valid time: the door equals the live adjacency
// filtered and sorted, both directions and orders, with the days closed.
func TestAdjacentByValidStart_LateAndMovedEdges(t *testing.T) {
	w, _ := byStartTieredWorld(t)
	var ids []types.RelID
	w.tx(t, func(tx *graphpkg.GraphTx) error {
		for d := range 6 {
			for h := range 4 {
				id, err := w.add(tx, "LOAD", h%2 == 0, 1000+72*d+3*h, 10*d+h)
				if err != nil {
					return err
				}
				ids = append(ids, id)
			}
		}
		return nil
	})
	w.seal()
	w.tx(t, func(tx *graphpkg.GraphTx) error {
		for i, incoming := range []bool{false, true} {
			if _, err := w.add(tx, "LOAD", incoming, 1000+72+40, 100+i); err != nil { // day 1, closed
				return err
			}
			from, to := w.peer, w.hub
			if !incoming {
				from, to = w.hub, w.peer
			}
			if _, err := tx.AddRelationshipByID("LOAD", from, to, map[string]any{"n": int64(200 + i)}); err != nil { // untimed
				return err
			}
		}
		for i, step := range map[int]int{8: 1000 + 72*4 + 5, 9: 1000 + 72*4 + 7, 18: 1000 + 72*5 + 50} {
			if _, err := tx.UpdateRelationship(ids[i], map[string]any{"tkg_valid_from": int64(byStartAt(step))}); err != nil {
				return err
			}
		}
		_, err := tx.SetRelVersionInterval(ids[13], byStartAt(1001), 0, map[string]any{"n": int64(300)}) // to an earlier day
		return err
	})
	ranges := []storepkg.ValidStartRange{
		{From: math.MinInt64, To: math.MaxInt64}, {From: math.MinInt64, To: byStartAt(999)},
		byStartSteps(1072, 1143), byStartSteps(1000, 1144), byStartSteps(1216, 1300), byStartSteps(1100, 1500),
	}
	for _, incoming := range []bool{false, true} {
		for _, descending := range []bool{false, true} {
			for _, starts := range ranges {
				w.seal()
				want := w.oracle(t, "LOAD", incoming, starts, descending)
				got, _ := w.read(t, "LOAD", incoming, starts, descending, 0)
				if !slices.Equal(got, want) {
					t.Errorf("incoming=%v descending=%v starts=[%d, %d]:\n got %v\nwant %v", incoming, descending, starts.From, starts.To, got, want)
				}
			}
		}
	}
}

// A day entry is written before its row: at its write the store holds no row
// of the edge, and when the write fails the create fails and leaves no row
// the door would miss. A repeat of a written entry writes nothing.
func TestAdjacentByValidStart_DayEntryBeforeTheRow(t *testing.T) {
	w, ts := byStartTieredWorld(t)
	var rowsAtEntry []int
	ts.SetDayEntryFaultForTest(func() error {
		rows, err := ts.IncomingRelationships(w.hub, 0)
		rowsAtEntry = append(rowsAtEntry, len(rows))
		return err
	})
	w.tx(t, func(tx *graphpkg.GraphTx) error {
		_, err := w.add(tx, "LOAD", true, 1000+72, 0)
		return err
	})
	// A relationship imported under its ID takes the create with the
	// duplicate probe.
	ctx := context.Background()
	id, _, err := ts.MintRelIDAt(w.peer, byStartAt(1000+144), true)
	if err != nil {
		t.Fatal(err)
	}
	peer, err := w.g.Nodes().Get(ctx, w.peer)
	if err != nil {
		t.Fatal(err)
	}
	hub, err := w.g.Nodes().Get(ctx, w.hub)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.g.Rels().Import(ctx, id, "LOAD", peer, hub, map[string]any{"tkg_valid_from": int64(byStartAt(1000 + 144)), "n": int64(9)}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(rowsAtEntry, []int{0, 1}) {
		t.Errorf("rows of the hub at the day entries' writes: %v, want [0 1]", rowsAtEntry)
	}
	fault := errors.New("day entry write failed")
	ts.SetDayEntryFaultForTest(func() error { return fault })
	err = w.g.Tx().RunContext(ctx, func(tx *graphpkg.GraphTx) error {
		_, err := w.add(tx, "LOAD", true, 1000, 1)
		return err
	})
	ts.SetDayEntryFaultForTest(nil)
	if !errors.Is(err, fault) {
		t.Fatalf("a create whose day entry fails: %v, want the fault", err)
	}
	// A repeat of a written entry writes nothing: with the index write
	// failing, a second edge of the node, type and day is created.
	w.tx(t, func(tx *graphpkg.GraphTx) error {
		_, err := w.add(tx, "LOAD", false, 1000, 2)
		return err
	})
	ts.SetDayEntryFaultForTest(func() error { return fault })
	w.tx(t, func(tx *graphpkg.GraphTx) error {
		_, err := w.add(tx, "LOAD", false, 1001, 3)
		return err
	})
	ts.SetDayEntryFaultForTest(nil)
	all := storepkg.ValidStartRange{From: math.MinInt64, To: math.MaxInt64}
	w.seal()
	if got, _ := w.read(t, "LOAD", false, all, false, 0); len(got) != 2 {
		t.Errorf("the two edges written after the fault: %v, want both", got)
	}
	if want, got := w.oracle(t, "LOAD", true, all, false), func() []string { g, _ := w.read(t, "LOAD", true, all, false, 0); return g }(); len(want) != 2 || !slices.Equal(got, want) {
		t.Errorf("after the failed create: adjacency %v, door %v, want the two edges before it", want, got)
	}
}

// Day entries of days whose edges all moved away are passed over and
// counted before the shards they name are opened: a read over eight such
// days answers nothing, and under a limit of eight candidates it is refused
// before it opens half of the days.
func TestAdjacentByValidStart_StaleDaysAreCounted(t *testing.T) {
	w, ts := byStartTieredWorld(t)
	var ids []types.RelID
	w.tx(t, func(tx *graphpkg.GraphTx) error {
		for d := range 8 {
			id, err := w.add(tx, "LOAD", true, 1000+72*d+1, d)
			if err != nil {
				return err
			}
			ids = append(ids, id)
		}
		return nil
	})
	w.tx(t, func(tx *graphpkg.GraphTx) error {
		for _, id := range ids {
			if _, err := tx.UpdateRelationship(id, map[string]any{"tkg_valid_from": int64(byStartAt(1000 + 72*10))}); err != nil {
				return err
			}
		}
		return nil
	})
	w.seal()
	eight := byStartSteps(1000, 1000+72*8-1)
	if got, _ := w.read(t, "LOAD", true, eight, false, 0); len(got) != 0 {
		t.Errorf("a read over eight days whose edges moved away: %v, want no rows", got)
	}
	w.seal()
	before := ts.ShardAccessStats().ColdOpens
	ctx, _ := storepkg.WithReadBudget(context.Background(), storepkg.ReadBudget{Candidates: 8})
	if err := w.g.Rels().ForEachAdjacentByValidStart(ctx, w.hub, "LOAD", true, eight, false, func(*types.Relationship) bool { return true }); !errors.Is(err, storepkg.ErrReadBudget) {
		t.Errorf("the read under a limit of 8 candidates: %v, want ErrReadBudget", err)
	}
	if opened := ts.ShardAccessStats().ColdOpens - before; opened > 4 {
		t.Errorf("the refused read opened %d of the eight days, want at most 4", opened)
	}
}

// A reset wipes the days of the nodes with the rows: nodes imported again
// under their IDs and their edges written again on the same day are read,
// and the day of an edge before the reset opens no shard.
func TestAdjacentByValidStart_TieredResetListsTheDaysAgain(t *testing.T) {
	w, _ := byStartTieredWorld(t)
	ctx := context.Background()
	write := func(steps ...int) {
		t.Helper()
		for _, n := range []struct {
			id    types.NodeID
			label string
		}{{w.hub, "File"}, {w.peer, "Proc"}} {
			if _, err := w.g.Nodes().Import(ctx, n.id, []string{n.label}, nil); err != nil && !errors.Is(err, graphpkg.ErrNodeExists) {
				t.Fatal(err)
			}
		}
		w.tx(t, func(tx *graphpkg.GraphTx) error {
			for _, step := range steps {
				if _, err := w.add(tx, "LOAD", true, step, 7); err != nil {
					return err
				}
			}
			return nil
		})
	}
	write(1000+72*2+5, 1000+72*4+5)
	w.seal()
	if got, _ := w.read(t, "LOAD", true, byStartRanges[0], false, 0); len(got) != 2 {
		t.Fatalf("before the reset: %v, want two rows", got)
	}
	if err := w.g.Admin().Reset(); err != nil {
		t.Fatal(err)
	}
	write(1000 + 72*2 + 5)
	w.seal()
	want := w.oracle(t, "LOAD", true, byStartRanges[0], false)
	if got, _ := w.read(t, "LOAD", true, byStartRanges[0], false, 0); len(want) != 1 || !slices.Equal(got, want) {
		t.Errorf("after the reset: %v, want %v", got, want)
	}
	w.seal()
	rctx, meter := storepkg.WithReadBudget(ctx, storepkg.ReadBudget{})
	if err := w.g.Rels().ForEachAdjacentByValidStart(rctx, w.hub, "LOAD", true, byStartSteps(1000+72*4, 1000+72*5-1), false, func(*types.Relationship) bool { return true }); err != nil {
		t.Fatal(err)
	}
	if opens := meter.Work().ShardOpens; opens != 0 {
		t.Errorf("a read of the day written only before the reset opened %d shards, want none", opens)
	}
}

// A relationship whose ID lies in no shard's window is held on the hot shard
// of its create: one minted while the store's clock is months behind, and one
// imported under an ID ten days before the first window. After a rotation
// moves the hot shard on, a replace through either store door that moves the
// start to a later day keeps it in the door's answer.
func TestAdjacentByValidStart_MovedStartOfARowHeldAwayFromItsID(t *testing.T) {
	for _, imported := range []bool{false, true} {
		t.Run(fmt.Sprintf("imported=%v", imported), func(t *testing.T) {
			now := byStartBase
			if imported {
				now = time.Now()
			}
			ts, err := tiered.New(tiered.Config{DataDir: t.TempDir(), RefLabels: []string{"File", "Proc"},
				ShardWindow: 24 * time.Hour, ShardWindowLocation: time.UTC,
				RelsByMint: true, AdjacencyByValidStart: true, MemTableSize: 8 << 20,
				Clock: func() time.Time { return now }})
			if err != nil {
				t.Fatal(err)
			}
			g, err := graphpkg.New(graphpkg.Config{SnowflakeNodeID: 1, UntimedValidStart: graphpkg.UntimedUnbounded, Store: ts})
			if err != nil {
				t.Fatal(errors.Join(err, ts.Close()))
			}
			defer func() { _ = g.Close() }()
			w := byStartOn(t, g, func() {}, nil)
			ctx := context.Background()
			start := now.Add(-10 * 24 * time.Hour).UnixMilli()
			var id types.RelID
			w.tx(t, func(tx *graphpkg.GraphTx) error {
				r, err := tx.AddRelationshipByID("LOAD", w.peer, w.hub, map[string]any{"tkg_valid_from": start, "n": int64(1)})
				id = r.ID()
				return err
			})
			if imported {
				shift := 0
				for (id + types.RelID(1)<<shift).MintInstant() == id.MintInstant() {
					shift++
				}
				old := id - types.RelID(int64(10*24*time.Hour/time.Millisecond))<<shift
				peer, err := g.Nodes().Get(ctx, w.peer)
				if err != nil {
					t.Fatal(err)
				}
				hub, err := g.Nodes().Get(ctx, w.hub)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := g.Rels().Import(ctx, old, "LOAD", peer, hub, map[string]any{"tkg_valid_from": start, "n": int64(2)}); err != nil {
					t.Fatal(err)
				}
				id = old
			}
			now = now.Add(26 * time.Hour)
			if err := ts.CheckRotationForTest(); err != nil {
				t.Fatal(err)
			}
			check := func(what string) {
				t.Helper()
				for _, incoming := range []bool{true, false} {
					node := w.hub
					if !incoming {
						w.hub = w.peer
					}
					want := w.oracle(t, "LOAD", incoming, byStartRanges[0], false)
					got, _ := w.read(t, "LOAD", incoming, byStartRanges[0], false, 0)
					w.hub = node
					if len(want) == 0 || !slices.Equal(got, want) {
						t.Errorf("%s, incoming=%v: door %v, want the adjacency %v", what, incoming, got, want)
					}
				}
			}
			w.tx(t, func(tx *graphpkg.GraphTx) error {
				_, err := tx.UpdateRelationship(id, map[string]any{"tkg_valid_from": start + int64(3*24*time.Hour/time.Millisecond)})
				return err
			})
			check("moved through ReplaceRelWithHistory")
			if _, err := g.Rels().UpdateInPlace(ctx, id, map[string]any{"tkg_valid_from": start + int64(5*24*time.Hour/time.Millisecond)}); err != nil {
				t.Fatal(err)
			}
			check("moved through ReplaceRelationship")
		})
	}
}

// The door answers alike on every store: a store made without the option
// refuses it for a type written and one never written, at a live node and a
// missing one; a store with it answers a missing node with ErrNodeNotFound
// under either type.
func TestAdjacentByValidStart_RefusalsAlikeOnEveryStore(t *testing.T) {
	ctx := context.Background()
	all := storepkg.ValidStartRange{From: math.MinInt64, To: math.MaxInt64}
	for _, kind := range []string{"memory", "badger", "tiered"} {
		for _, option := range []bool{true, false} {
			if kind == "memory" && !option {
				continue
			}
			t.Run(fmt.Sprintf("%s option=%v", kind, option), func(t *testing.T) {
				g, _, _ := byStartGraph(t, kind, "", option)
				defer func() { _ = g.Close() }()
				w := byStartOn(t, g, nil, nil)
				w.tx(t, func(tx *graphpkg.GraphTx) error {
					_, err := w.add(tx, "LOAD", true, 1000, 1)
					return err
				})
				missing := w.hub + 12345
				for _, typ := range []string{"LOAD", "NEVER_WRITTEN"} {
					for _, node := range []types.NodeID{w.hub, missing} {
						err := g.Rels().ForEachAdjacentByValidStart(ctx, node, typ, true, all, false, func(*types.Relationship) bool { return true })
						var want error
						switch {
						case !option:
							want = graphpkg.ErrAdjacencyByValidStartUnsupported
						case node == missing:
							want = graphpkg.ErrNodeNotFound
						}
						if want == nil && err != nil || want != nil && !errors.Is(err, want) {
							t.Errorf("type %s, missing node %v: %v, want %v", typ, node == missing, err, want)
						}
					}
				}
			})
		}
	}
}

// On a tiered store with the option, Archive of a node with a relationship on
// the reference shard is refused before any effect: no archive shard is made
// and the node and its relationships read as before. A node whose
// relationships all lie on mint shards is archived and its door answers as
// before.
func TestAdjacentByValidStart_ArchiveRefusedBeforeAnyEffect(t *testing.T) {
	ts, err := tiered.New(tiered.Config{DataDir: t.TempDir(), RefLabels: []string{"File", "Proc"},
		ShardWindow: 24 * time.Hour, ShardWindowLocation: time.UTC, ColdAfter: 48 * time.Hour,
		MintAtValidFrom: true, RelsByMint: true, RefTypes: []string{"OWNS"}, AdjacencyByValidStart: true, MemTableSize: 8 << 20,
		Clock: func() time.Time { return byStartClock }})
	if err != nil {
		t.Fatal(err)
	}
	g, err := graphpkg.New(graphpkg.Config{SnowflakeNodeID: 1, UntimedValidStart: graphpkg.UntimedUnbounded, Store: ts})
	if err != nil {
		t.Fatal(errors.Join(err, ts.Close()))
	}
	defer func() { _ = g.Close() }()
	w := byStartOn(t, g, nil, nil)
	var away types.NodeID
	w.tx(t, func(tx *graphpkg.GraphTx) error {
		n, err := tx.AddNode([]string{"File"}, nil)
		if err != nil {
			return err
		}
		away = n.ID()
		for _, e := range []struct {
			typ      string
			from, to types.NodeID
		}{{"OWNS", w.hub, w.peer}, {"LOAD", w.hub, w.peer}, {"LOAD", away, w.peer}} {
			if _, err := tx.AddRelationshipByID(e.typ, e.from, e.to, map[string]any{"tkg_valid_from": int64(byStartDay(1, 1)), "n": int64(1)}); err != nil {
				return err
			}
		}
		return nil
	})
	all := byStartRanges[0]
	answers := func(node types.NodeID, typs ...string) []string {
		t.Helper()
		var out []string
		for _, typ := range typs {
			hub := w.hub
			w.hub = node
			want := w.oracle(t, typ, false, all, false)
			got, _ := w.read(t, typ, false, all, false, 0)
			w.hub = hub
			if len(want) != 1 || !slices.Equal(got, want) {
				t.Errorf("node %d %s: door %v, adjacency %v, want one row in both", node, typ, got, want)
			}
			out = append(out, got...)
		}
		return out
	}
	before := answers(w.hub, "OWNS", "LOAD")
	if err := g.Tier().Archive(w.hub); !errors.Is(err, graphpkg.ErrAdjacencyByValidStartUnsupported) {
		t.Errorf("Archive of a node with a relationship on the reference shard to another node: %v, want ErrAdjacencyByValidStartUnsupported", err)
	}
	if ts.HasArchiveShardForTest() {
		t.Error("the refused Archive made the archive shard")
	}
	if after := answers(w.hub, "OWNS", "LOAD"); !slices.Equal(after, before) {
		t.Errorf("after the refused Archive: %v, want %v", after, before)
	}
	before = answers(away, "LOAD")
	if err := g.Tier().Archive(away); err != nil {
		t.Fatalf("Archive of a node whose relationships lie on mint shards: %v", err)
	}
	if after := answers(away, "LOAD"); !slices.Equal(after, before) {
		t.Errorf("after the Archive of the node: %v, want %v", after, before)
	}
}
