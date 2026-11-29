package tiered

import (
	"testing"

	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/badger"
)

// TestShardCatalog_SetShardRelIDRange_KeepsHull: SetShardRelIDRange records
// a sealed shard's relationship ID range and leaves the valid hull that
// SetShardRelRanges recorded; it reports a change only when the range moved.
func TestShardCatalog_SetShardRelIDRange_KeepsHull(t *testing.T) {
	t.Parallel()
	sc := NewShardCatalog("")
	sc.AddShard(ShardEntry{Name: "day1", Kind: ShardEvent, Tier: TierCold})
	if !sc.SetShardRelRanges("day1", nil, &badger.RelValidHull{}) {
		t.Fatal("SetShardRelRanges: no change, want the hull recorded")
	}
	ids := &relIDRange{lo: 10, hi: 20, any: true}
	if !sc.SetShardRelIDRange("day1", ids) {
		t.Fatal("SetShardRelIDRange: no change, want the range recorded")
	}
	e, ok := sc.GetShard("day1")
	if !ok {
		t.Fatal("shard missing")
	}
	if !e.RelIDs || e.RelIDNone || e.RelIDLo != 10 || e.RelIDHi != 20 {
		t.Fatalf("ID range %+v, want [10, 20] recorded", e)
	}
	if e.RelHull == nil {
		t.Fatal("SetShardRelIDRange dropped the valid hull")
	}
	if sc.SetShardRelIDRange("day1", ids) {
		t.Fatal("the same range again reports a change")
	}
	if sc.SetShardRelIDRange("none", ids) {
		t.Fatal("a missing shard reports a change")
	}
}
