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

	graphpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	badgerstore "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/badger"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// byStartWorld is one hub node with relationships of two types in and out of
// it, each with a claimed valid start.
type byStartWorld struct {
	g    *graphpkg.Graph
	hub  types.NodeID
	peer types.NodeID
}

func byStartOpen(t *testing.T) *byStartWorld {
	t.Helper()
	g, err := graphpkg.New(graphpkg.Config{SnowflakeNodeID: 1, UntimedValidStart: graphpkg.UntimedUnbounded})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = g.Close() })
	w := &byStartWorld{g: g}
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

func (w *byStartWorld) tx(t *testing.T, fn func(tx *graphpkg.GraphTx) error) {
	t.Helper()
	if err := w.g.Tx().RunContext(context.Background(), fn); err != nil {
		t.Fatal(err)
	}
}

// add writes one relationship of typ into the hub (or out of it) starting at start.
func (w *byStartWorld) add(tx *graphpkg.GraphTx, typ string, incoming bool, start types.Instant) (types.RelID, error) {
	from, to := w.hub, w.peer
	if incoming {
		from, to = w.peer, w.hub
	}
	r, err := tx.AddRelationshipByID(typ, from, to, map[string]any{"tkg_valid_from": int64(start)})
	if err != nil {
		return 0, err
	}
	return r.ID(), nil
}

// read is the door's answer as "start/id", and the candidates the read counted.
func (w *byStartWorld) read(t *testing.T, typ string, incoming bool, starts storepkg.ValidStartRange, descending bool, limit int) ([]string, uint64) {
	t.Helper()
	ctx, meter := storepkg.WithReadBudget(context.Background(), storepkg.ReadBudget{})
	var got []string
	err := w.g.Rels().ForEachAdjacentByValidStart(ctx, w.hub, typ, incoming, starts, descending, func(r *types.Relationship) bool {
		got = append(got, fmt.Sprintf("%d/%d", r.EffectiveValidFrom(), r.ID()))
		return limit == 0 || len(got) < limit
	})
	if err != nil {
		t.Fatal(err)
	}
	return got, meter.Work().Candidates
}

// The work of a read by valid start does not grow with the node: the latest
// relationship of a type before an instant costs, at a node of 1,000 of them
// among as many of another type, at most 1.2 times the candidates it costs at 10.
func TestAdjacentByValidStart_WorkDoesNotGrowWithTheNode(t *testing.T) {
	w := byStartOpen(t)
	n := 0
	var cost [3]uint64
	for i, size := range []int{10, 100, 1000} {
		w.tx(t, func(tx *graphpkg.GraphTx) error {
			for ; n < size; n++ {
				if _, err := w.add(tx, "LOAD", true, types.Instant(1000+n)); err != nil {
					return err
				}
				if _, err := w.add(tx, "WRITE", true, types.Instant(1000+n)); err != nil {
					return err
				}
			}
			return nil
		})
		got, c := w.read(t, "LOAD", true, storepkg.ValidStartRange{From: math.MinInt64, To: types.Instant(1000 + n/2)}, true, 1)
		if len(got) != 1 {
			t.Fatalf("at %d relationships: the latest before the instant: %v, want one row", size, got)
		}
		cost[i] = c
	}
	t.Logf("candidates of the latest-before read at 10 / 100 / 1,000 relationships: %d / %d / %d", cost[0], cost[1], cost[2])
	if float64(cost[2]) > 1.2*float64(max(cost[0], 1)) {
		t.Errorf("the latest-before read counts %d candidates at 1,000 relationships, %d at 10: want at most 1.2 times", cost[2], cost[0])
	}
}

// The door's answer is the live adjacency of the type, filtered by start and
// sorted by (start, ID): both directions and orders, after writes out of time
// order, equal starts, a moved start, an update that keeps the start, a
// retraction and deletes.
func TestAdjacentByValidStart_EqualsSortedFilteredAdjacency(t *testing.T) {
	w := byStartOpen(t)
	rng := rand.New(rand.NewPCG(1, 2))
	ids := map[bool][]types.RelID{}
	w.tx(t, func(tx *graphpkg.GraphTx) error {
		for i := range 300 {
			typ := []string{"LOAD", "WRITE"}[i%2]
			incoming := i%3 != 0
			id, err := w.add(tx, typ, incoming, types.Instant(1000+rng.IntN(120)))
			if err != nil {
				return err
			}
			ids[incoming] = append(ids[incoming], id)
		}
		return nil
	})
	w.tx(t, func(tx *graphpkg.GraphTx) error {
		for _, incoming := range []bool{false, true} {
			set := ids[incoming]
			for i, id := range set {
				var err error
				switch i % 7 {
				case 1:
					_, err = tx.SetRelVersionInterval(id, types.Instant(900+rng.IntN(400)), 0, map[string]any{"v": int64(i)})
				case 2:
					_, err = tx.UpdateRelationship(id, map[string]any{"tkg_valid_to": int64(5000 + i)})
				case 3:
					err = tx.DeleteRelationship(id)
				case 4:
					err = tx.RetractRelationship(id)
				}
				if err != nil {
					return err
				}
			}
		}
		return nil
	})
	oracle := func(typ string, incoming bool, starts storepkg.ValidStartRange, descending bool) []string {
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
			out = append(out, fmt.Sprintf("%d/%d", r.EffectiveValidFrom(), r.ID()))
		}
		return out
	}
	ranges := []storepkg.ValidStartRange{
		{From: math.MinInt64, To: math.MaxInt64}, {From: 1000, To: 1000}, {From: 1040, To: 1070},
		{From: 900, To: 999}, {From: 1119, To: 1300}, {From: 2000, To: 3000},
	}
	for _, typ := range []string{"LOAD", "WRITE"} {
		for _, incoming := range []bool{false, true} {
			for _, descending := range []bool{false, true} {
				for _, starts := range ranges {
					want := oracle(typ, incoming, starts, descending)
					got, _ := w.read(t, typ, incoming, starts, descending, 0)
					if !slices.Equal(got, want) {
						t.Errorf("%s incoming=%v descending=%v starts=[%d, %d]: %d rows, want %d\n got %v\nwant %v", typ, incoming, descending, starts.From, starts.To, len(got), len(want), got, want)
					}
					if len(want) > 3 {
						if got, _ := w.read(t, typ, incoming, starts, descending, 3); !slices.Equal(got, want[:3]) {
							t.Errorf("%s incoming=%v descending=%v starts=[%d, %d], ended after 3 rows: %v, want %v", typ, incoming, descending, starts.From, starts.To, got, want[:3])
						}
					}
				}
			}
		}
	}
}

// A store without the ordered adjacency refuses the door; an unknown type
// answers nothing; an empty range is an error.
func TestAdjacentByValidStart_Refusals(t *testing.T) {
	w := byStartOpen(t)
	all := storepkg.ValidStartRange{From: math.MinInt64, To: math.MaxInt64}
	none := func(*types.Relationship) bool { t.Error("a row from a read that has none"); return true }
	ctx := context.Background()
	if err := w.g.Rels().ForEachAdjacentByValidStart(ctx, w.hub, "NEVER_WRITTEN", true, all, false, none); err != nil {
		t.Errorf("a type never written: %v, want no rows and no error", err)
	}
	if err := w.g.Rels().ForEachAdjacentByValidStart(ctx, w.hub, "LOAD", true, storepkg.ValidStartRange{From: 2, To: 1}, false, none); !errors.Is(err, graphpkg.ErrInvalidTimeRange) {
		t.Errorf("a range that ends before it starts: %v, want ErrInvalidTimeRange", err)
	}
	bs, err := badgerstore.New(badgerstore.Config{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	g, err := graphpkg.New(graphpkg.Config{SnowflakeNodeID: 1, Store: bs})
	if err != nil {
		t.Fatal(errors.Join(err, bs.Close()))
	}
	defer func() { _ = g.Close() }()
	n, err := g.Nodes().Add(ctx, []string{"File"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := g.Rels().ForEachAdjacentByValidStart(ctx, n.ID(), "LOAD", true, all, false, none); !errors.Is(err, graphpkg.ErrAdjacencyByValidStartUnsupported) {
		t.Errorf("a badger store: %v, want ErrAdjacencyByValidStartUnsupported", err)
	}
}
