package tiered

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/data-insights-ai/rho-tkg/v4/internal/testtier"
	registrypkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/registry"
	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

const memCrashDirEnv = "RHO_MEMLOG_CRASH_DIR"

// memCrashStore opens dir on a clock at 22 July noon, with the change log in
// memory or not; a Case is a reference node, a Signal lies on its day.
func memCrashStore(t *testing.T, dir string, inMemory bool) (*Store, uint16, uint16) {
	t.Helper()
	clock := &tierClock{}
	clock.set(julDay(22, 12))
	cfg := tierClockCfg(dir, clock)
	cfg.ChangeLog, cfg.ChangeLogInMemory = true, inMemory
	ts, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	reg := registrypkg.NewLabelRegistry()
	ts.SetLabelRegistry(reg)
	caseTok, _ := reg.GetOrCreate("Case")
	signalTok, _ := reg.GetOrCreate("Signal")
	return ts, caseTok, signalTok
}

// memCrashPut writes n Case nodes (day 0) or n Signals on day.
func memCrashPut(t *testing.T, ts *Store, caseTok, signalTok uint16, day, n int) {
	t.Helper()
	for i := range n {
		if day == 0 {
			if err := ts.PutNode(types.NewNode(types.NodeID(tieredNodeGen(t).Generate()), caseTok, nil)); err != nil {
				t.Fatal(err)
			}
			continue
		}
		warmMemPut(t, ts, signalTok, day, i%12)
	}
}

// The child writes to the reference shard (LSNs 1-10, 29-31), today's day
// (11-20, 32-36) and a cold past day opened writable for late lines (21-28,
// 37-40), drops through 8 and dies without Close.
func TestTieredChangeLogInMemoryCrashChild(t *testing.T) {
	dir := os.Getenv(memCrashDirEnv)
	if dir == "" {
		t.Skip("run by TestTieredChangeLogInMemoryCrashResumesFromTheFloor")
	}
	ts, caseTok, signalTok := memCrashStore(t, dir, true)
	memCrashPut(t, ts, caseTok, signalTok, 0, 10)
	memCrashPut(t, ts, caseTok, signalTok, 22, 10)
	memCrashPut(t, ts, caseTok, signalTok, 10, 8)
	if err := ts.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := ts.DropChangesThrough(8); err != nil {
		t.Fatal(err)
	}
	memCrashPut(t, ts, caseTok, signalTok, 0, 3)
	memCrashPut(t, ts, caseTok, signalTok, 22, 5)
	memCrashPut(t, ts, caseTok, signalTok, 10, 4)
	if err := ts.Flush(); err != nil {
		t.Fatal(err)
	}
	os.Exit(3)
}

// feedLSNs returns the LSNs of the feed after lsn.
func feedLSNs(ts *Store, after uint64) ([]uint64, error) {
	recs, err := ts.ChangeFeed(after, 0)
	lsns := make([]uint64, len(recs))
	for i, r := range recs {
		lsns[i] = r.LSN
	}
	return lsns, err
}

// After a crash with records held in memory on the reference shard, today's
// day and a cold day, the store's floor is the highest LSN minted: a resume
// below it is refused, a resume at it gets every record written after the
// reopen once, on every shard, also after the cold day closes and reopens.
func TestTieredChangeLogInMemoryCrashResumesFromTheFloor(t *testing.T) {
	testtier.Slow(t)
	crashed := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestTieredChangeLogInMemoryCrashChild$", "-test.count=1")
	cmd.Env = append(os.Environ(), memCrashDirEnv+"="+crashed, "RHO_GATE=1")
	out, _ := cmd.CombinedOutput()
	if code := cmd.ProcessState.ExitCode(); code != 3 {
		t.Fatalf("child exit %d:\n%s", code, out)
	}
	const minted = 40
	for _, on := range []bool{true, false} {
		t.Run(fmt.Sprint("reopen in memory ", on), func(t *testing.T) {
			dir := t.TempDir()
			copyTree(t, crashed, dir)
			ts, caseTok, signalTok := memCrashStore(t, dir, on)
			floor, err := ts.ChangeLogFloor()
			if err != nil || floor != minted {
				t.Fatalf("ChangeLogFloor = %d, %v; want %d", floor, err, minted)
			}
			if _, err := ts.ChangeFeed(8, 0); !errors.Is(err, storecontract.ErrChangesDropped) {
				t.Fatalf("resume after 8 across lost records: %v, want ErrChangesDropped", err)
			}
			if _, err := ts.ChangeFeed(floor-1, 0); !errors.Is(err, storecontract.ErrChangesDropped) {
				t.Fatalf("resume just below the floor: %v, want ErrChangesDropped", err)
			}
			if got, err := feedLSNs(ts, floor); err != nil || len(got) != 0 {
				t.Fatalf("feed at the floor = %v, %v; want empty", got, err)
			}
			memCrashPut(t, ts, caseTok, signalTok, 0, 2)
			memCrashPut(t, ts, caseTok, signalTok, 22, 2)
			memCrashPut(t, ts, caseTok, signalTok, 10, 2)
			want := []uint64{41, 42, 43, 44, 45, 46}
			check := func(what string) {
				t.Helper()
				got, err := feedLSNs(ts, floor)
				if err != nil || fmt.Sprint(got) != fmt.Sprint(want) {
					t.Fatalf("%s: feed at the floor = %v, %v; want %v", what, got, err, want)
				}
			}
			check("after the writes")
			ts.SetIdleTimeoutForTest(time.Nanosecond)
			ts.CloseIdleShardsForTest()
			check("after the cold day closed")
			if err := ts.Close(); err != nil {
				t.Fatal(err)
			}
			ts, _, _ = memCrashStore(t, dir, on)
			defer func() { _ = ts.Close() }()
			if f, err := ts.ChangeLogFloor(); err != nil || f != floor {
				t.Fatalf("ChangeLogFloor after a clean reopen = %d, %v; want %d", f, err, floor)
			}
			check("after a clean reopen")
		})
	}
}

// A close of a day that cannot write its records held in memory raises the
// store's floor over them, fences nothing, and the floor and the feed agree,
// also after the day reopens and after the store reopens.
func TestTieredChangeLogInMemoryFailedPersistRaisesTheFloor(t *testing.T) {
	dir := t.TempDir()
	ts, caseTok, signalTok := memCrashStore(t, dir, true)
	memCrashPut(t, ts, caseTok, signalTok, 0, 2)  // 1-2
	memCrashPut(t, ts, caseTok, signalTok, 10, 3) // 3-5 on the cold day
	memCrashPut(t, ts, caseTok, signalTok, 22, 2) // 6-7
	if err := ts.Flush(); err != nil {
		t.Fatal(err)
	}
	es := ts.EventShardsForTest()["2026-07-10"]
	es.Store().FailNextChangeLogPersistForTest(errors.New("disk full"))
	ts.SetIdleTimeoutForTest(time.Nanosecond)
	ts.CloseIdleShardsForTest()
	if es.Store() != nil {
		t.Fatal("the cold day is still open")
	}
	floor, err := ts.ChangeLogFloor()
	if err != nil || floor != 5 {
		t.Fatalf("ChangeLogFloor after the failed write = %d, %v; want 5", floor, err)
	}
	if _, err := ts.ChangeFeed(2, 0); !errors.Is(err, storecontract.ErrChangesDropped) {
		t.Fatalf("resume across the lost records: %v, want ErrChangesDropped", err)
	}
	memCrashPut(t, ts, caseTok, signalTok, 10, 1) // 8, reopens the cold day
	memCrashPut(t, ts, caseTok, signalTok, 0, 1)  // 9
	if got, err := feedLSNs(ts, floor); err != nil || fmt.Sprint(got) != "[6 7 8 9]" {
		t.Fatalf("feed at the floor = %v, %v; want [6 7 8 9]", got, err)
	}
	if err := ts.Close(); err != nil {
		t.Fatal(err)
	}
	ts, _, _ = memCrashStore(t, dir, true)
	defer func() { _ = ts.Close() }()
	if f, err := ts.ChangeLogFloor(); err != nil || f < floor {
		t.Fatalf("ChangeLogFloor after the reopen = %d, %v; want at least %d", f, err, floor)
	}
	if got, err := feedLSNs(ts, floor); err != nil || fmt.Sprint(got) != "[6 7 8 9]" {
		t.Fatalf("feed at the floor after the reopen = %v, %v; want [6 7 8 9]", got, err)
	}
}
