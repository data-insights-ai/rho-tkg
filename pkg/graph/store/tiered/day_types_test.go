package tiered

import (
	"math"
	"testing"
	"time"

	"github.com/data-insights-ai/rho-tkg/v4/internal/testtier"
	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// dayTypesStore opens a disk store on dir that keeps the day entries, with
// relationships placed by mint.
func dayTypesStore(t *testing.T, dir string) (*Store, uint16, uint16) {
	t.Helper()
	ts, err := New(Config{DataDir: dir, RefLabels: []string{"User", "Case"}, ShardWindow: 24 * time.Hour,
		ShardWindowLocation: time.UTC, RelsByMint: true, AdjacencyByValidStart: true})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	caseTok, _, signalTok := installDefaultTestLabelRegistry(t, ts)
	return ts, caseTok, signalTok
}

// byStartRows reads node n's relationships of type tok by valid start and
// counts the seeks of its day entries.
func byStartRows(t *testing.T, ts *Store, n types.NodeID, tok uint16, incoming bool) (rows []types.RelID, seeks int) {
	t.Helper()
	ts.SetDaySeekHookForTest(func() { seeks++ })
	defer ts.SetDaySeekHookForTest(nil)
	all := storecontract.ValidStartRange{From: math.MinInt64, To: math.MaxInt64}
	if err := ts.ForEachAdjacentRelByValidStart(n, tok, incoming, all, false, nil, func(r *types.Relationship) bool {
		rows = append(rows, r.ID())
		return true
	}); err != nil {
		t.Fatal(err)
	}
	return rows, seeks
}

// A type with day entries and a type without, written, closed and reopened:
// a read by valid start finds every row of both, and the type without day
// entries seeks none.
func TestDayTypes_ReopenFindsEveryRow(t *testing.T) {
	testtier.Slow(t)
	dir := t.TempDir()
	ts, caseTok, signalTok := dayTypesStore(t, dir)
	ng, rg := tieredNodeGen(t), tieredRelGen(t)
	node := func(tok uint16) *types.Node {
		n := types.NewNode(types.NodeID(ng.Generate()), tok, nil)
		if err := ts.PutNode(n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	a, b, s1, s2 := node(caseTok), node(caseTok), node(signalTok), node(signalTok)
	listed := types.NewRelationship(types.RelID(rg.Generate()), 1, a.ID(), b.ID())     // on the mint day, apart from both ends
	unlisted := types.NewRelationship(types.RelID(rg.Generate()), 2, s1.ID(), s2.ID()) // on the shard of both ends
	for _, r := range []*types.Relationship{listed, unlisted} {
		if err := ts.PutRelationship(r); err != nil {
			t.Fatal(err)
		}
	}
	if err := ts.Close(); err != nil {
		t.Fatal(err)
	}
	ts, _, _ = dayTypesStore(t, dir)
	defer ts.Close()
	if rows, _ := byStartRows(t, ts, a.ID(), 1, false); len(rows) != 1 || rows[0] != listed.ID() {
		t.Errorf("after the reopen, the type with day entries at its start: %v, want %v", rows, listed.ID())
	}
	if rows, _ := byStartRows(t, ts, b.ID(), 1, true); len(rows) != 1 || rows[0] != listed.ID() {
		t.Errorf("after the reopen, the type with day entries at its end: %v, want %v", rows, listed.ID())
	}
	rows, seeks := byStartRows(t, ts, s1.ID(), 2, false)
	if len(rows) != 1 || rows[0] != unlisted.ID() || seeks != 0 {
		t.Errorf("after the reopen, the type without day entries: %v and %d day seeks, want %v and none", rows, seeks, unlisted.ID())
	}
}
