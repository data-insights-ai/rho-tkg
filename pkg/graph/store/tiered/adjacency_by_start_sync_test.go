package tiered

import (
	"testing"
	"time"

	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// A store that keeps the day entries syncs the global index before every
// flush of rows written after a new entry, also without SyncWrites: a power
// loss that keeps a row keeps its entry. A store without the entries syncs it
// only before a durable flush, as before.
func TestAdjacencyByValidStart_DayEntrySyncedBeforeItsRow(t *testing.T) {
	for _, option := range []bool{true, false} {
		ts, err := New(Config{DataDir: t.TempDir(), RefLabels: []string{"User", "Case"}, ShardWindow: 24 * time.Hour,
			ShardWindowLocation: time.UTC, RelsByMint: true, AdjacencyByValidStart: option, FlushInterval: 1<<63 - 1})
		if err != nil {
			t.Fatal(err)
		}
		caseTok, userTok, _ := installDefaultTestLabelRegistry(t, ts)
		gen := tieredNodeGen(t)
		a, b := types.NewNode(types.NodeID(gen.Generate()), userTok, nil), types.NewNode(types.NodeID(gen.Generate()), caseTok, nil)
		for _, n := range []*types.Node{a, b} {
			if err := ts.PutNode(n); err != nil {
				t.Fatal(err)
			}
		}
		if err := ts.PutRelationship(types.NewRelationship(types.RelID(tieredRelGen(t).Generate()), 1, a.ID(), b.ID())); err != nil {
			t.Fatal(err)
		}
		if err := ts.Flush(); err != nil {
			t.Fatal(err)
		}
		want := int64(0)
		if option {
			want = 1
		}
		if got := ts.ownerIdxSyncs.Load(); got != want {
			t.Errorf("option=%v: %d syncs of the global index before the flush of a relationship's row, want %d", option, got, want)
		}
		if err := ts.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
