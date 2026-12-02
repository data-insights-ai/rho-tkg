package tiered

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/data-insights-ai/rho-tkg/v4/internal/testtier"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/storeutil"
	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
	badgerv4 "github.com/dgraph-io/badger/v4"
)

var _ storecontract.ChangeLogDropCapability = (*Store)(nil)

// dayStore opens a disk store of day shards with the change log on in dir.
func dayStore(t *testing.T, dir string) (*Store, uint16, uint16) {
	t.Helper()
	cfg := diskChangeLogConfig(dir)
	cfg.ShardWindow = 24 * time.Hour
	ts, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	caseTok, signalTok := wireRegistry(t, ts)
	return ts, caseTok, signalTok
}

// putDay writes cases reference nodes and signals day-shard nodes.
func putDay(t *testing.T, ts *Store, caseTok, signalTok uint16, cases, signals int) {
	t.Helper()
	gen := tieredNodeGen(t)
	for i := 0; i < max(cases, signals); i++ {
		if i < cases {
			if err := ts.PutNode(types.NewNode(types.NodeID(gen.Generate()), caseTok, nil)); err != nil {
				t.Fatalf("PutNode case: %v", err)
			}
		}
		if i < signals {
			if err := ts.PutNode(types.NewNode(types.NodeID(gen.Generate()), signalTok, nil)); err != nil {
				t.Fatalf("PutNode signal: %v", err)
			}
		}
	}
}

// readAll follows the feed from cursor to its end and returns the new cursor.
func readAll(t *testing.T, ts *Store, cursor uint64) uint64 {
	t.Helper()
	if err := ts.ForEachChange(cursor, func(rec storecontract.ChangeRecord) bool {
		cursor = rec.LSN
		return true
	}); err != nil {
		t.Fatalf("ForEachChange(%d): %v", cursor, err)
	}
	return cursor
}

// sealDay demotes the named day shard to cold and closes it through the idle
// close, which seals it.
func sealDay(t *testing.T, ts *Store, name string) {
	t.Helper()
	demoteToCold(ts, name)
	es := ts.EventShardsForTest()[name]
	es.SetLastAccessForTest(0)
	ts.SetIdleTimeoutForTest(time.Nanosecond)
	ts.CloseIdleShardsForTest()
	if es.Store() != nil {
		t.Fatalf("day shard %s is still open after the idle close", name)
	}
}

// logKeysOnDisk counts, per shard directory under dir, the keys under the
// change log's prefix of a closed store; allVersions counts deleted ones too.
func logKeysOnDisk(t *testing.T, dir string, allVersions bool) map[string]int {
	t.Helper()
	out := map[string]int{}
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || !d.IsDir() {
			return err
		}
		if _, err := os.Stat(filepath.Join(path, "MANIFEST")); err != nil {
			return nil
		}
		db, err := badgerv4.Open(badgerv4.DefaultOptions(path).WithReadOnly(true).WithLogger(nil))
		if err != nil {
			return err
		}
		defer db.Close()
		rel, _ := filepath.Rel(dir, path)
		return db.View(func(txn *badgerv4.Txn) error {
			opts := badgerv4.DefaultIteratorOptions
			opts.PrefetchValues = false
			opts.AllVersions = allVersions
			opts.Prefix = storepkg.ChangeLogPrefix()
			it := txn.NewIterator(opts)
			defer it.Close()
			for it.Rewind(); it.Valid(); it.Next() {
				out[rel]++
			}
			return nil
		})
	})
	if err != nil {
		t.Fatalf("count change-log keys: %v", err)
	}
	return out
}

func sameFeed(t *testing.T, got, want []storecontract.ChangeRecord, what string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: %d records, want %d", what, len(got), len(want))
	}
	for i := range want {
		if got[i].LSN != want[i].LSN || got[i].Tag != want[i].Tag || !bytes.Equal(got[i].Payload, want[i].Payload) {
			t.Fatalf("%s: record %d = LSN %d, want LSN %d", what, i, got[i].LSN, want[i].LSN)
		}
	}
}

func TestTieredDropKeepsTheFeedAbove(t *testing.T) {
	ts, caseTok, signalTok := dayStore(t, t.TempDir())
	defer func() { _ = ts.Close() }()
	putDay(t, ts, caseTok, signalTok, 3, 3)
	forceRotation(t, ts)
	putDay(t, ts, caseTok, signalTok, 0, 2)
	before, err := ts.ChangeFeed(4, 0)
	if err != nil {
		t.Fatalf("ChangeFeed: %v", err)
	}
	if err := ts.DropChangesThrough(4); err != nil {
		t.Fatalf("DropChangesThrough(4): %v", err)
	}
	after, err := ts.ChangeFeed(4, 0)
	if err != nil {
		t.Fatalf("ChangeFeed after the drop: %v", err)
	}
	sameFeed(t, after, before, "feed after 4")
	if last, err := ts.LastCommittedLSN(); err != nil || last != 8 {
		t.Fatalf("LastCommittedLSN = %d, %v; want 8", last, err)
	}
	putDay(t, ts, caseTok, signalTok, 1, 0)
	if recs, err := ts.ChangeFeed(8, 0); err != nil || len(recs) != 1 || recs[0].LSN != 9 {
		t.Fatalf("the next write after the drop: %d records, %v; want LSN 9", len(recs), err)
	}
}

func TestTieredReadBelowDroppedFloorFails(t *testing.T) {
	ts, caseTok, signalTok := dayStore(t, t.TempDir())
	defer func() { _ = ts.Close() }()
	putDay(t, ts, caseTok, signalTok, 2, 2)
	forceRotation(t, ts)
	putDay(t, ts, caseTok, signalTok, 0, 2)
	if err := ts.DropChangesThrough(5); err != nil {
		t.Fatalf("DropChangesThrough(5): %v", err)
	}
	if _, err := ts.ChangeFeed(4, 0); !errors.Is(err, storecontract.ErrChangesDropped) {
		t.Fatalf("ChangeFeed below the floor = %v; want ErrChangesDropped", err)
	}
	called := false
	if err := ts.ForEachChange(0, func(storecontract.ChangeRecord) bool { called = true; return true }); !errors.Is(err, storecontract.ErrChangesDropped) || called {
		t.Fatalf("ForEachChange from 0 = %v (callback run: %t); want ErrChangesDropped before any record", err, called)
	}
	if recs, err := ts.ChangeFeed(5, 0); err != nil || len(recs) != 1 || recs[0].LSN != 6 {
		t.Fatalf("ChangeFeed at the floor = %d records, %v; want 1, LSN 6", len(recs), err)
	}
	if floor, err := ts.ChangeLogFloor(); err != nil || floor != 5 {
		t.Fatalf("ChangeLogFloor = %d, %v; want 5", floor, err)
	}
}

func TestTieredDropRefusesBeforeAnyEffect(t *testing.T) {
	ts, caseTok, signalTok := dayStore(t, t.TempDir())
	putDay(t, ts, caseTok, signalTok, 2, 2)
	if err := ts.DropChangesThrough(5); !errors.Is(err, storecontract.ErrInvalidStoreMutation) {
		t.Fatalf("DropChangesThrough above the last committed LSN = %v; want ErrInvalidStoreMutation", err)
	}
	if recs, err := ts.ChangeFeed(0, 0); err != nil || len(recs) != 4 {
		t.Fatalf("ChangeFeed(0) after the refusal = %d records, %v; want 4", len(recs), err)
	}
	if floor, err := ts.ChangeLogFloor(); err != nil || floor != 0 {
		t.Fatalf("ChangeLogFloor after the refusal = %d, %v; want 0", floor, err)
	}
	if err := ts.Close(); err != nil {
		t.Fatal(err)
	}
	if err := ts.DropChangesThrough(1); err == nil {
		t.Fatalf("DropChangesThrough on a closed store succeeded")
	}

	off, err := New(Config{InMemory: true, ShardWindow: 24 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = off.Close() }()
	if err := off.DropChangesThrough(0); !errors.Is(err, storecontract.ErrCapabilityNotSupported) {
		t.Fatalf("DropChangesThrough with the log off = %v; want ErrCapabilityNotSupported", err)
	}
}

func TestTieredDropSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	ts, caseTok, signalTok := dayStore(t, dir)
	putDay(t, ts, caseTok, signalTok, 3, 3)
	forceRotation(t, ts)
	putDay(t, ts, caseTok, signalTok, 1, 1)
	if err := ts.DropChangesThrough(6); err != nil {
		t.Fatalf("DropChangesThrough(6): %v", err)
	}
	above, err := ts.ChangeFeed(6, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := ts.Close(); err != nil {
		t.Fatal(err)
	}
	ts, caseTok, signalTok = dayStore(t, dir)
	defer func() { _ = ts.Close() }()
	if floor, err := ts.ChangeLogFloor(); err != nil || floor != 6 {
		t.Fatalf("ChangeLogFloor after a reopen = %d, %v; want 6", floor, err)
	}
	if last, err := ts.LastCommittedLSN(); err != nil || last != 8 {
		t.Fatalf("LastCommittedLSN after a reopen = %d, %v; want 8", last, err)
	}
	if _, err := ts.ChangeFeed(5, 0); !errors.Is(err, storecontract.ErrChangesDropped) {
		t.Fatalf("ChangeFeed below the floor after a reopen = %v; want ErrChangesDropped", err)
	}
	got, err := ts.ChangeFeed(6, 0)
	if err != nil {
		t.Fatal(err)
	}
	sameFeed(t, got, above, "the feed above the floor after a reopen")
	putDay(t, ts, caseTok, signalTok, 0, 1)
	if recs, err := ts.ChangeFeed(8, 0); err != nil || len(recs) != 1 || recs[0].LSN != 9 {
		t.Fatalf("the next write after a reopen: %d records, %v; want LSN 9", len(recs), err)
	}
}

// A day that seals after the consumer passed it holds no change-log key, not
// even a deleted one; a day sealed before the consumer passed it keeps its
// records on disk until it next opens writable, and the feed passes it over.
func TestTieredDaySealedAfterTheConsumerPassedHoldsNoLogKey(t *testing.T) {
	dir := t.TempDir()
	ts, caseTok, signalTok := dayStore(t, dir)
	putDay(t, ts, caseTok, signalTok, 0, 3)
	early := ts.HotShardForTest()
	forceRotation(t, ts)
	sealDay(t, ts, early.name)
	putDay(t, ts, caseTok, signalTok, 1, 3)
	passed := ts.HotShardForTest()
	forceRotation(t, ts)
	putDay(t, ts, caseTok, signalTok, 0, 1)

	cursor := readAll(t, ts, 0)
	if err := ts.DropChangesThrough(cursor); err != nil {
		t.Fatalf("DropChangesThrough(%d): %v", cursor, err)
	}
	sealDay(t, ts, passed.name)
	putDay(t, ts, caseTok, signalTok, 0, 1)
	if recs, err := ts.ChangeFeed(cursor, 0); err != nil || len(recs) != 1 || recs[0].LSN != cursor+1 {
		t.Fatalf("the feed after the seal: %d records, %v; want LSN %d", len(recs), err, cursor+1)
	}
	if err := ts.Close(); err != nil {
		t.Fatal(err)
	}
	keys := logKeysOnDisk(t, dir, true)
	if n := keys[passed.path]; n != 0 {
		t.Fatalf("the day sealed after the consumer passed it holds %d change-log keys; want 0 (all: %v)", n, keys)
	}
	if n := keys[early.path]; n != 3 {
		t.Fatalf("the day sealed before the consumer passed it holds %d change-log keys; want its 3 (all: %v)", n, keys)
	}
}

// A consumer that follows the log of a store of day shards and drops what it
// read: the change-log keys the store holds after 10 times the records are at
// most 1.2 times those of the short run.
func TestTieredDroppedLogFollowsTheUnreadPart(t *testing.T) {
	testtier.Slow(t)
	held := func(days int) int {
		dir := t.TempDir()
		ts, caseTok, signalTok := dayStore(t, dir)
		var cursor uint64
		for d := 0; d < days; d++ {
			day := ts.HotShardForTest()
			forceRotation(t, ts)
			putDay(t, ts, caseTok, signalTok, 2, 10)
			cursor = readAll(t, ts, cursor)
			if err := ts.DropChangesThrough(cursor - 3); err != nil { // the new day's last three stay unread
				t.Fatalf("DropChangesThrough: %v", err)
			}
			sealDay(t, ts, day.name)
		}
		if err := ts.Close(); err != nil {
			t.Fatal(err)
		}
		n := 0
		for _, k := range logKeysOnDisk(t, dir, false) {
			n += k
		}
		return n
	}
	short, long := held(2), held(20)
	if short == 0 || long*10 > short*12 {
		t.Fatalf("change-log keys held: %d after 20 days, %d after 2; want at most 1.2 times", long, short)
	}
}

// A close drops the read log of the reference shard and of a day the consumer
// passed that never sealed; a day holding records above the floor keeps them.
func TestTieredCloseLeavesNoReadLogOnShardsThatNeverSealed(t *testing.T) {
	dir := t.TempDir()
	ts, caseTok, signalTok := dayStore(t, dir)
	putDay(t, ts, caseTok, signalTok, 2, 3)
	passed := ts.HotShardForTest()
	forceRotation(t, ts)
	floor := readAll(t, ts, 0)
	if err := ts.DropChangesThrough(floor); err != nil {
		t.Fatalf("DropChangesThrough(%d): %v", floor, err)
	}
	putDay(t, ts, caseTok, signalTok, 0, 2)
	unread := ts.HotShardForTest()
	above, err := ts.ChangeFeed(floor, 0)
	if err != nil || len(above) != 2 {
		t.Fatalf("ChangeFeed(%d) = %d records, %v; want 2", floor, len(above), err)
	}
	if err := ts.Close(); err != nil {
		t.Fatal(err)
	}
	keys := logKeysOnDisk(t, dir, true)
	if keys["reference"] != 0 || keys[passed.path] != 0 || keys[unread.path] != 2 {
		t.Fatalf("change-log keys after the close: reference %d, passed day %d, unread day %d; want 0, 0, 2 (all: %v)",
			keys["reference"], keys[passed.path], keys[unread.path], keys)
	}
	ts, _, _ = dayStore(t, dir)
	defer func() { _ = ts.Close() }()
	got, err := ts.ChangeFeed(floor, 0)
	if err != nil {
		t.Fatal(err)
	}
	sameFeed(t, got, above, "the feed above the floor after a reopen")
}
