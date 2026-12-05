package tiered

import (
	"testing"
	"time"

	registrypkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/registry"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// TestFlushTick_LeaseInTheKeyIndexSurvivesReopen: a store with the key index keeps its valid-time leases there,
// written with the key index before any row; IDs minted after a restart from what the index holds (a crash) and
// after a clean reopen are all distinct, and the reference shard holds no lease.
func TestFlushTick_LeaseInTheKeyIndexSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	clock := &tierClock{}
	clock.set(julDay(25, 9))
	open := func() (*Store, uint16) {
		ts, err := New(tierClockCfg(dir, clock))
		if err != nil {
			t.Fatal(err)
		}
		reg := registrypkg.NewLabelRegistry()
		ts.SetLabelRegistry(reg)
		ev, _ := reg.GetOrCreate("Signal")
		if err := ts.DeclareUniqueOwnerIndex(ev, "k"); err != nil {
			t.Fatal(err)
		}
		return ts, ev
	}
	ts, ev := open()
	day := julDay(22, 0)
	seen := map[types.NodeID]bool{}
	mint := func(s *Store, i int) {
		t.Helper()
		id, ok, err := s.MintNodeIDAt(ev, ms(day.Add(time.Duration(i)*time.Second)), true)
		if err != nil || !ok {
			t.Fatalf("MintNodeIDAt: %d, %v, %v", id, ok, err)
		}
		if seen[id] {
			t.Fatalf("ID %d minted twice", id)
		}
		seen[id] = true
	}
	for i := range 500 {
		mint(ts, i)
	}
	// What a flush of rows writes first; then a crash: the cursors restart from the persisted lease.
	if err := ts.syncOwnerIndexBeforeRows(false); err != nil {
		t.Fatal(err)
	}
	ts.vtMu.Lock()
	ts.vtWindows = nil
	ts.vtMu.Unlock()
	for i := range 500 {
		mint(ts, i)
	}
	if v, err := ts.refShard.MetaGet(vtLeaseKey(day)); err != nil || v != nil {
		t.Fatalf("a lease on the reference shard: %x, %v", v, err)
	}
	if err := ts.Close(); err != nil {
		t.Fatal(err)
	}
	ts, _ = open()
	defer func() { _ = ts.Close() }()
	for i := range 500 {
		mint(ts, i)
	}
}
