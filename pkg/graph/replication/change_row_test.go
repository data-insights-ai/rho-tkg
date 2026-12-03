package replication_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"

	graphpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// rowOf is what a reader of a relationship uses: its ends, type, valid
// interval, properties and version, and whether it is believed.
func rowOf(g *graphpkg.Graph, r *types.Relationship) string {
	if r == nil {
		return "none"
	}
	from, to, _ := r.ValidRange()
	txFrom, txTo, deleted := r.TxStamps()
	return fmt.Sprintf("%d %d->%d %s valid [%d,%d) props %v version %d tx [%d,%d) deleted %d", r.ID(), r.StartNodeID(), r.EndNodeID(),
		g.Rels().Type(r), from, to, r.PropertiesMap(), r.Version(), txFrom, txTo, deleted)
}

// rows gives, for every record of g's feed after lsn, the relationship it
// holds as rowOf renders it, by ID; a record that holds none is listed under 0.
func rows(t *testing.T, g *graphpkg.Graph, lsn uint64) map[types.RelID][]string {
	t.Helper()
	out := map[types.RelID][]string{}
	var failed error
	if err := g.Replication().ForEachChange(lsn, func(rec store.ChangeRecord) bool {
		id, typ, r, err := g.Replication().ChangeRelationship(rec, nil)
		if err != nil {
			failed = err
			return false
		}
		if r != nil && (r.ID() != id || g.Rels().Type(r) != typ) {
			failed = fmt.Errorf("record %d: row %d of type %q, door says %d of %q", rec.LSN, r.ID(), g.Rels().Type(r), id, typ)
			return false
		}
		out[id] = append(out[id], rowOf(g, r))
		return true
	}); err != nil {
		t.Fatalf("ForEachChange: %v", err)
	}
	if failed != nil {
		t.Fatalf("ChangeRelationship: %v", failed)
	}
	return out
}

// The relationship a create's record holds equals the one a fetch gives right
// after the write and after a flush, on every store kind and shard placement.
func TestChangeRelationship_IsTheFetchedRow(t *testing.T) {
	ctx := context.Background()
	for _, s := range typeStores {
		t.Run(s.name, func(t *testing.T) {
			st := s.open(t)
			w := writeTypeWorld(t, st.g)
			ids := []types.RelID{w.runs, w.connects, w.connects2, w.touches, timedRel(t, st.g)}
			fetch := func() map[types.RelID][]string {
				out := map[types.RelID][]string{}
				for _, id := range ids {
					r, err := st.g.Rels().Get(ctx, id)
					if err != nil {
						t.Fatalf("Get(%d): %v", id, err)
					}
					out[id] = []string{rowOf(st.g, r)}
				}
				return out
			}
			buffered := fetch()
			st.flush()
			flushed := fetch()
			got := rows(t, st.g, 0)
			delete(got, 0)
			if !maps.EqualFunc(got, buffered, slices.Equal[[]string]) || !maps.EqualFunc(got, flushed, slices.Equal[[]string]) {
				t.Fatalf("records hold\n%v\nfetch after the write\n%v\nafter the flush\n%v", got, buffered, flushed)
			}
		})
	}
}

// timedRel adds a relationship with a valid interval between two new events.
func timedRel(t *testing.T, g *graphpkg.Graph) types.RelID {
	t.Helper()
	ctx := context.Background()
	a, err := g.Nodes().Add(ctx, []string{"Event"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	b, err := g.Nodes().Add(ctx, []string{"Event"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	r, err := g.Rels().AddByID(ctx, "TIMED", a.ID(), b.ID(), map[string]any{"tkg_valid_from": int64(1000), "tkg_valid_to": int64(2000), "rec": "r1"})
	if err != nil {
		t.Fatalf("add TIMED: %v", err)
	}
	return r.ID()
}

// An in-place update's record holds the updated row; a retract's and a
// delete's record hold none, as a fetch then finds none.
func TestChangeRelationship_UpdateRetractDelete(t *testing.T) {
	ctx := context.Background()
	for _, s := range typeStores {
		t.Run(s.name, func(t *testing.T) {
			st := s.open(t)
			w := writeTypeWorld(t, st.g)
			st.flush()
			lsn, err := st.g.Replication().LastCommittedLSN()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := st.g.Rels().UpdateInPlace(ctx, w.connects, map[string]any{"w": int64(2)}); err != nil {
				t.Fatalf("UpdateInPlace: %v", err)
			}
			st.flush()
			updated, err := st.g.Rels().Get(ctx, w.connects)
			if err != nil {
				t.Fatal(err)
			}
			if got, want := rows(t, st.g, lsn), []string{rowOf(st.g, updated)}; !slices.Equal[[]string](got[w.connects], want) || len(got) != 1 {
				t.Fatalf("in-place update: records hold %v; want %v", got, want)
			}
			if lsn, err = st.g.Replication().LastCommittedLSN(); err != nil {
				t.Fatal(err)
			}
			if err := st.g.Rels().Retract(ctx, w.connects2); err != nil {
				t.Fatalf("Retract: %v", err)
			}
			if err := st.g.Rels().Delete(ctx, w.touches); err != nil {
				t.Fatalf("Delete: %v", err)
			}
			st.flush()
			got := rows(t, st.g, lsn)
			want := map[types.RelID][]string{0: {"none", "none"}}
			if !maps.EqualFunc(got, want, slices.Equal[[]string]) {
				t.Fatalf("retract and delete: records hold %v; want %v", got, want)
			}
			for _, id := range []types.RelID{w.connects2, w.touches} {
				if r, err := st.g.Rels().Get(ctx, id); !errors.Is(err, store.ErrRelNotFound) {
					t.Fatalf("Get(%d) after a retract or delete = %s, %v; want ErrRelNotFound", id, rowOf(st.g, r), err)
				}
			}
		})
	}
}

// A consumer that asks for one type gets the type of every record and the row
// of that type only, from one decode: a record of another type allocates at
// most 1.2 times what ChangeIdentity allocates, a row of the type at most 1.2
// times what ChangeIdentity and a fetch of the relationship allocate.
func TestChangeRelationship_TypeFirstCostsOneDecode(t *testing.T) {
	for _, s := range typeStores {
		t.Run(s.name, func(t *testing.T) { typeFirstCostsOneDecode(t, s.open(t)) })
	}
}

func typeFirstCostsOneDecode(t *testing.T, st typeStore) {
	g := st.g
	ctx := context.Background()
	a, err := g.Nodes().Add(ctx, []string{"Host"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	b, err := g.Nodes().Add(ctx, []string{"Host"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 512 {
		typ := [...]string{"RUNS", "CONNECTS"}[i%2]
		if _, err := g.Rels().AddByID(ctx, typ, a.ID(), b.ID(), map[string]any{"w": int64(i), "s": "value", "rec": fmt.Sprint(i)}); err != nil {
			t.Fatal(err)
		}
	}
	st.flush()
	var runs, connects []store.ChangeRecord
	if err := g.Replication().ForEachChange(0, func(rec store.ChangeRecord) bool {
		if rec.Tag == store.ChangeRelPut {
			if _, _, typ, _ := g.Replication().ChangeIdentity(rec); typ == "RUNS" {
				runs = append(runs, rec)
			} else {
				connects = append(connects, rec)
			}
		}
		return true
	}); err != nil {
		t.Fatal(err)
	}
	repl := g.Replication()
	onlyRuns := func(typ string) bool { return typ == "RUNS" }
	for _, rec := range runs {
		if _, typ, r, err := repl.ChangeRelationship(rec, onlyRuns); err != nil || typ != "RUNS" || r == nil || g.Rels().Type(r) != "RUNS" {
			t.Fatalf("a wanted record = %q, %v, %v; want its RUNS row", typ, r, err)
		}
	}
	for _, rec := range connects {
		if _, typ, r, err := repl.ChangeRelationship(rec, onlyRuns); err != nil || typ != "CONNECTS" || r != nil {
			t.Fatalf("an unwanted record = %q, %v, %v; want its type and no row", typ, r, err)
		}
	}
	allocs := func(recs []store.ChangeRecord, fn func(store.ChangeRecord)) float64 {
		return testing.AllocsPerRun(5, func() {
			for _, rec := range recs {
				fn(rec)
			}
		}) / float64(len(recs))
	}
	identity := allocs(connects, func(rec store.ChangeRecord) { _, _, _, _ = repl.ChangeIdentity(rec) })
	passed := allocs(connects, func(rec store.ChangeRecord) { _, _, _, _ = repl.ChangeRelationship(rec, onlyRuns) })
	built := allocs(runs, func(rec store.ChangeRecord) { _, _, _, _ = repl.ChangeRelationship(rec, onlyRuns) })
	fetched := allocs(runs, func(rec store.ChangeRecord) {
		_, id, _, _ := repl.ChangeIdentity(rec)
		_, _ = g.Rels().Get(ctx, types.RelID(id))
	})
	t.Logf("allocations per record: ChangeIdentity %.1f, an unwanted type %.1f, a wanted row %.1f, ChangeIdentity and a fetch %.1f", identity, passed, built, fetched)
	if passed > 1.2*identity {
		t.Fatalf("an unwanted record allocates %.1f, ChangeIdentity %.1f; want at most 1.2 times", passed, identity)
	}
	if built > 1.2*fetched {
		t.Fatalf("a wanted row allocates %.1f, ChangeIdentity and a fetch %.1f; want at most 1.2 times", built, fetched)
	}
}
