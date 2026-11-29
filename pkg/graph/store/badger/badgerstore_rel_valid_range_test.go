package badger

import (
	"testing"

	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// TestRelValidHull_TrackedAsWritten (VALIDSTART, VALIDEND): an empty store's
// hull is known and empty; current rows, history rows and a delete's tombstone
// widen it (a delete narrows nothing), the ends per type, an open-ended row's
// as types.InfiniteValidTo; a reopen of a store with rows leaves it unknown
// until the owner seeds it, after which writes widen the seed; a row without a
// start claim or transaction time makes it unknown; Clear makes it known and
// empty again.
func TestRelValidHull_TrackedAsWritten(t *testing.T) {
	dir := t.TempDir()
	bs, err := New(Config{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	want := func(what string, h RelValidHull, known bool) {
		t.Helper()
		got, gknown := bs.RelValidHull()
		if gknown != known || known && !got.Equal(h) {
			t.Fatalf("%s: hull %+v known %v, want %+v known %v", what, got, gknown, h, known)
		}
	}
	want("empty store", RelValidHull{}, true)
	a, b := types.NodeID(1<<40), types.NodeID(2<<40)
	for _, id := range []types.NodeID{a, b} {
		if err := bs.PutNode(types.NewNode(id, 1, nil)); err != nil {
			t.Fatal(err)
		}
	}
	rel := func(id types.RelID, typ uint16, version uint32, validFrom, validTo, txFrom types.Instant) *types.Relationship {
		r := types.NewRelationship(id, typ, a, b)
		r.SetVersion(version)
		r.SetTemporal(&types.TemporalMetadata{ValidFrom: validFrom, ValidTo: validTo, TxFrom: txFrom})
		return r
	}
	r1, r2 := types.RelID(5<<40), types.RelID(7<<40)
	if err := bs.PutRelationship(rel(r1, 1, 3, 500, 600, 900)); err != nil {
		t.Fatal(err)
	}
	if err := bs.PutRelationship(rel(r2, 2, 0, 0, 0, 300)); err != nil { // no claim: starts at its transaction time; open-ended
		t.Fatal(err)
	}
	if err := bs.PutRelVersion(r1, 0, rel(r1, 1, 0, 100, 700, 901)); err != nil { // a history row ending later widens type 1
		t.Fatal(err)
	}
	h := RelValidHull{Any: true, StartLo: 100, StartHi: 500, Ends: map[uint16]types.Instant{1: 700, 2: types.InfiniteValidTo}}
	want("rows and history", h, true)
	if err := bs.DeleteRelationship(r2); err != nil {
		t.Fatal(err)
	}
	want("after a delete", h, true) // the tombstone's delete-written end reads open before the delete
	if err := bs.Close(); err != nil {
		t.Fatal(err)
	}

	if bs, err = New(Config{Dir: dir}); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = bs.Close() }()
	want("reopened with rows", RelValidHull{}, false)
	bs.SeedRelValidHull(h)
	want("seeded", h, true)
	if err := bs.PutRelVersion(r1, 1, rel(r1, 1, 1, 2000, 2500, 902)); err != nil {
		t.Fatal(err)
	}
	want("a write after the seed", RelValidHull{Any: true, StartLo: 100, StartHi: 2000, Ends: map[uint16]types.Instant{1: 2500, 2: types.InfiniteValidTo}}, true)
	if err := bs.PutRelVersion(r1, 2, rel(r1, 1, 2, 0, 800, 0)); err != nil {
		t.Fatal(err)
	}
	want("a row without a start", RelValidHull{}, false)
	if err := bs.Clear(); err != nil {
		t.Fatal(err)
	}
	want("cleared", RelValidHull{}, true)
}
