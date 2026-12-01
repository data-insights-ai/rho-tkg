package tiered

import (
	"slices"
	"testing"
	"time"

	"github.com/data-insights-ai/rho-tkg/v4/internal/testtier"
	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// feedConsumer pulls a store's change feed as a program that follows it
// does: each pull writes one event on the hot day and reads the feed from
// its cursor, which flushes every open shard and pages every shard's log.
type feedConsumer struct {
	f      *overCapFixture
	cursor uint64
}

func newFeedConsumer(t *testing.T, f *overCapFixture) *feedConsumer {
	t.Helper()
	cursor, err := f.ts.LastCommittedLSN()
	if err != nil {
		t.Fatalf("LastCommittedLSN: %v", err)
	}
	return &feedConsumer{f: f, cursor: cursor}
}

func (c *feedConsumer) pull(t *testing.T) {
	t.Helper()
	putMintNode(t, c.f.ts, types.NodeID(tieredNodeGen(t).Generate()), mintSignalTok)
	got := 0
	if err := c.f.ts.ForEachChange(c.cursor, func(rec storecontract.ChangeRecord) bool {
		c.cursor = rec.LSN
		got++
		return true
	}); err != nil {
		t.Fatalf("ForEachChange: %v", err)
	}
	if got == 0 {
		t.Fatal("a pull after a write read no record")
	}
}

// idleTickUnderPulls is the idle sweeper's tick with every handle idle past
// the timeout, the consumer pulling right before the sweep.
func (c *feedConsumer) idleTickUnderPulls(t *testing.T) {
	t.Helper()
	ts := c.f.ts
	ts.SetIdleTimeoutForTest(time.Millisecond)
	time.Sleep(3 * time.Millisecond)
	c.pull(t)
	ts.closeIdleShards()
	ts.enforceColdShardCap()
	ts.SetIdleTimeoutForTest(time.Hour)
}

func feedFixture(t *testing.T, days, cap int) (*overCapFixture, *feedConsumer) {
	t.Helper()
	f := newOverCapFixtureCfg(t, days, cap, func(cfg *Config) { cfg.ChangeLog = true })
	return f, newFeedConsumer(t, f)
}

// TestFold_FeedPullsLeaveAnUntouchedColdHandleIdle: a consumer that pulls the
// feed all the time flushes and pages every open shard, and that is no access
// of a cold handle nothing reads: both kept days close at the idle tick.
func TestFold_FeedPullsLeaveAnUntouchedColdHandleIdle(t *testing.T) {
	testtier.Slow(t)
	t.Parallel()
	f, c := feedFixture(t, 2, 2)
	f.read(t, 0)
	f.read(t, 1)
	f.check(t, "two days read and kept", "full", "full")
	for range 5 {
		c.pull(t)
	}
	c.idleTickUnderPulls(t)
	f.check(t, "after the idle tick under feed pulls", "closed", "closed")
}

// TestFold_ThirdDayOpensOnceUnderFeedPulls: two older days were read and kept
// at cap 2, then the consumer pulls on; reads of a third day between pulls
// cost one open of it, not one per read, as the two stale days idled out.
func TestFold_ThirdDayOpensOnceUnderFeedPulls(t *testing.T) {
	testtier.Slow(t)
	t.Parallel()
	const reads = 10
	f, c := feedFixture(t, 3, 2)
	f.read(t, 0)
	f.read(t, 1)
	c.pull(t)
	c.idleTickUnderPulls(t)
	for range reads {
		c.pull(t)
		f.read(t, 2)
	}
	if got := f.coldOpens(); !slices.Equal(got, []int64{1, 1, 1}) {
		t.Fatalf("ColdOpens = %v, want [1 1 1]: the third day opens once", got)
	}
	f.check(t, "after the reads", "closed", "closed", "full")
}
