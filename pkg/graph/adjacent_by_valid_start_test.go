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

	graphpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/storeutil"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	badgerstore "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/badger"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/tiered"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
	badgerv4 "github.com/dgraph-io/badger/v4"
)

// byStartKinds are the stores that keep the adjacency ordered by valid start:
// the memory store, and a badger store made with the option, read with its
// edges still in the write buffer and after a flush.
var byStartKinds = []string{"memory", "badger", "badger flushed"}

// byStartWorld is one hub node with relationships of two types in and out of
// it, each with a claimed valid start.
type byStartWorld struct {
	g     *graphpkg.Graph
	hub   types.NodeID
	peer  types.NodeID
	flush func() // commits a badger store's write buffer when its kind says so
}

// byStartGraph opens a graph of kind, on dir for a badger store ("" for a new
// one), the badger store with or without the option.
func byStartGraph(t *testing.T, kind, dir string, option bool) (*graphpkg.Graph, func()) {
	t.Helper()
	cfg := graphpkg.Config{SnowflakeNodeID: 1, UntimedValidStart: graphpkg.UntimedUnbounded, AllowReset: true}
	flush := func() {}
	if kind != "memory" {
		if dir == "" {
			dir = t.TempDir()
		}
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
		t.Fatal(err)
	}
	return g, flush
}

// byStartOn puts the hub and its peer into g.
func byStartOn(t *testing.T, g *graphpkg.Graph, flush func()) *byStartWorld {
	t.Helper()
	w := &byStartWorld{g: g, flush: flush}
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
	g, flush := byStartGraph(t, kind, "", true)
	t.Cleanup(func() { _ = g.Close() })
	return byStartOn(t, g, flush)
}

func (w *byStartWorld) tx(t *testing.T, fn func(tx *graphpkg.GraphTx) error) {
	t.Helper()
	if err := w.g.Tx().RunContext(context.Background(), fn); err != nil {
		t.Fatal(err)
	}
}

// add writes relationship number n of typ into the hub (or out of it)
// starting at start.
func (w *byStartWorld) add(tx *graphpkg.GraphTx, typ string, incoming bool, start types.Instant, n int) (types.RelID, error) {
	from, to := w.hub, w.peer
	if incoming {
		from, to = w.peer, w.hub
	}
	r, err := tx.AddRelationshipByID(typ, from, to, map[string]any{"tkg_valid_from": int64(start), "n": int64(n)})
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

var byStartRanges = []storepkg.ValidStartRange{
	{From: math.MinInt64, To: math.MaxInt64}, {From: 1000, To: 1000}, {From: 1040, To: 1070},
	{From: 900, To: 999}, {From: 1119, To: 1300}, {From: 2000, To: 3000},
}

// answers is the door's answer for every type, direction, order and range,
// each checked against the oracle, also when ended after three rows.
func (w *byStartWorld) answers(t *testing.T) []string {
	t.Helper()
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
// 10; on badger with every edge in the write buffer, and after a flush.
func TestAdjacentByValidStart_WorkDoesNotGrowWithTheNode(t *testing.T) {
	for _, kind := range byStartKinds {
		t.Run(kind, func(t *testing.T) {
			w := byStartOpen(t, kind)
			n := 0
			var cost [3]uint64
			for i, size := range []int{10, 100, 1000} {
				w.tx(t, func(tx *graphpkg.GraphTx) error {
					for ; n < size; n++ {
						if _, err := w.add(tx, "LOAD", true, types.Instant(1000+n), n); err != nil {
							return err
						}
						if _, err := w.add(tx, "WRITE", true, types.Instant(1000+n), n); err != nil {
							return err
						}
					}
					return nil
				})
				w.flush()
				got, c := w.read(t, "LOAD", true, storepkg.ValidStartRange{From: math.MinInt64, To: types.Instant(1000 + n/2)}, true, 1)
				if want := fmt.Sprintf("%d/%d", 1000+n/2, n/2); len(got) != 1 || got[0] != want {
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
			start := types.Instant(1000 + rng.IntN(120))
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
				specs[i] = graphpkg.RelCreate{StartID: w.peer, EndID: w.hub, Props: map[string]any{"tkg_valid_from": int64(1000 + rng.IntN(120)), "n": int64(1000 + 40*k + i)}}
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
				start := types.Instant(900 + rng.IntN(400))
				var err error
				switch i % 7 {
				case 1:
					_, err = tx.SetRelVersionInterval(id, start, 0, map[string]any{"v": int64(i)})
				case 2:
					_, err = tx.UpdateRelationship(id, map[string]any{"tkg_valid_to": int64(5000 + i)})
				case 3:
					err = tx.DeleteRelationship(id)
				case 4:
					err = tx.RetractRelationship(id)
				case 5:
					_, err = tx.UpdateRelationship(id, map[string]any{"tkg_valid_from": int64(1400 + i)}) // after every start written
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

// Stopping half way, closing the badger store and reopening it, then writing
// the rest (changes of rows of the first half among them), gives the answers
// of an unbroken run; the marker keeps the entries when the reopen leaves the
// option out.
func TestAdjacentByValidStart_ReopenEqualsUnbroken(t *testing.T) {
	unbroken := byStartOpen(t, "badger")
	var ub byStartWrites
	ub.create(t, unbroken, 0, 150)
	ub.create(t, unbroken, 150, 300)
	ub.batch(t, unbroken)
	ub.change(t, unbroken)
	want := unbroken.answers(t)

	dir := t.TempDir()
	g, _ := byStartGraph(t, "badger", dir, true)
	w := byStartOn(t, g, func() {})
	var bw byStartWrites
	bw.create(t, w, 0, 150)
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
	w.g, _ = byStartGraph(t, "badger", dir, false)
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
}

// A reset wipes the entries with the rows and keeps the marker: after it, a
// store written again holds two entries per relationship and the format
// marker of the entries, raised again at an open that finds it lower, and
// the door answers after a reopen without the option.
func TestAdjacentByValidStart_ResetKeepsTheMarker(t *testing.T) {
	dir := t.TempDir()
	g, flush := byStartGraph(t, "badger flushed", dir, true)
	w := byStartOn(t, g, func() {})
	var bw byStartWrites
	bw.create(t, w, 0, 60)
	flush()
	if err := g.Admin().Reset(); err != nil {
		t.Fatal(err)
	}
	w = byStartOn(t, g, func() {})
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
	w.g, _ = byStartGraph(t, "badger", dir, false)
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
			g, _ := byStartGraph(t, "badger", dir, true)
			w := byStartOn(t, g, func() {})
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
			w.g, _ = byStartGraph(t, "badger", dir, true)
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

// A store without the ordered adjacency refuses the door: a badger store made
// without the option, a tiered store; the option on a badger store that holds
// relationships and no marker fails New; a store with the entries refuses a
// split relationship write. An unknown type answers nothing; an empty range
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
	g, _ := byStartGraph(t, "badger", dir, false)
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

	ts, err := tiered.New(tiered.Config{InMemory: true, RefLabels: []string{"File"}})
	if err != nil {
		t.Fatal(err)
	}
	tg, err := graphpkg.New(graphpkg.Config{SnowflakeNodeID: 1, Store: ts})
	if err != nil {
		t.Fatal(errors.Join(err, ts.Close()))
	}
	defer func() { _ = tg.Close() }()
	tn, err := tg.Nodes().Add(ctx, []string{"File"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := tg.Rels().ForEachAdjacentByValidStart(ctx, tn.ID(), "LOAD", true, all, false, none); !errors.Is(err, graphpkg.ErrAdjacencyByValidStartUnsupported) {
		t.Errorf("a tiered store: %v, want ErrAdjacencyByValidStartUnsupported", err)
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
