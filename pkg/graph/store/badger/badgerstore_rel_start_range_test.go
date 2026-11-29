package badger

import (
	"testing"

	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// TestRelStartRange_TrackedAsWritten (VALIDSTART): an empty store's range is
// known and empty; current rows, history rows and a delete's tombstone widen it
// (a delete narrows nothing); a reopen of a store with rows leaves it unknown
// until the owner seeds it, after which writes widen the seed; a row without a
// start claim or transaction time makes it unknown; Clear makes it known and
// empty again.
func TestRelStartRange_TrackedAsWritten(t *testing.T) {
	dir := t.TempDir()
	bs, err := New(Config{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	want := func(what string, lo, hi types.Instant, any, known bool) {
		t.Helper()
		glo, ghi, gany, gknown := bs.RelStartRange()
		if gknown != known || gany != any || any && (glo != lo || ghi != hi) {
			t.Fatalf("%s: range %d..%d any %v known %v, want %d..%d any %v known %v", what, glo, ghi, gany, gknown, lo, hi, any, known)
		}
	}
	want("empty store", 0, 0, false, true)
	a, b := types.NodeID(1<<40), types.NodeID(2<<40)
	for _, id := range []types.NodeID{a, b} {
		if err := bs.PutNode(types.NewNode(id, 1, nil)); err != nil {
			t.Fatal(err)
		}
	}
	rel := func(id types.RelID, version uint32, validFrom, txFrom types.Instant) *types.Relationship {
		r := types.NewRelationship(id, 1, a, b)
		r.SetVersion(version)
		r.SetTemporal(&types.TemporalMetadata{ValidFrom: validFrom, TxFrom: txFrom})
		return r
	}
	r1, r2 := types.RelID(5<<40), types.RelID(7<<40)
	if err := bs.PutRelationship(rel(r1, 3, 500, 900)); err != nil {
		t.Fatal(err)
	}
	if err := bs.PutRelationship(rel(r2, 0, 0, 300)); err != nil { // no claim: starts at its transaction time
		t.Fatal(err)
	}
	if err := bs.PutRelVersion(r1, 0, rel(r1, 0, 100, 901)); err != nil {
		t.Fatal(err)
	}
	want("rows and history", 100, 500, true, true)
	if err := bs.DeleteRelationship(r2); err != nil {
		t.Fatal(err)
	}
	want("after a delete", 100, 500, true, true)
	if err := bs.Close(); err != nil {
		t.Fatal(err)
	}

	if bs, err = New(Config{Dir: dir}); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = bs.Close() }()
	want("reopened with rows", 0, 0, false, false)
	bs.SeedRelStartRange(100, 500, true)
	want("seeded", 100, 500, true, true)
	if err := bs.PutRelVersion(r1, 1, rel(r1, 1, 2000, 902)); err != nil {
		t.Fatal(err)
	}
	want("a write after the seed", 100, 2000, true, true)
	if err := bs.PutRelVersion(r1, 2, rel(r1, 2, 0, 0)); err != nil {
		t.Fatal(err)
	}
	want("a row without a start", 0, 0, false, false)
	if err := bs.Clear(); err != nil {
		t.Fatal(err)
	}
	want("cleared", 0, 0, false, true)
}
