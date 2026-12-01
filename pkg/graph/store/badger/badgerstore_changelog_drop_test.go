package badger

import (
	"bytes"
	"errors"
	"testing"
	"time"

	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/storeutil"
	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	badgerv4 "github.com/dgraph-io/badger/v4"
)

var _ storecontract.ChangeLogDropCapability = (*Store)(nil)

// openLogged opens a disk store with the change log on in dir.
func openLogged(t *testing.T, dir string) *Store {
	t.Helper()
	bs, err := New(Config{Dir: dir, ChangeLog: true, FlushInterval: time.Hour})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return bs
}

// putLogged writes node puts with IDs from..to and flushes them.
func putLogged(t *testing.T, bs *Store, from, to int64) {
	t.Helper()
	for id := from; id <= to; id++ {
		putTestNode(t, bs, id, 10, nil)
	}
	if err := bs.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
}

// changeLogKeys counts the live keys under the change log's prefix.
func changeLogKeys(t *testing.T, bs *Store) int {
	t.Helper()
	n := 0
	if err := bs.db.View(func(txn *badgerv4.Txn) error {
		opts := badgerv4.DefaultIteratorOptions
		opts.PrefetchValues = false
		opts.Prefix = storepkg.ChangeLogPrefix()
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Rewind(); it.Valid(); it.Next() {
			n++
		}
		return nil
	}); err != nil {
		t.Fatalf("count change-log keys: %v", err)
	}
	return n
}

func sameRecords(t *testing.T, got, want []storecontract.ChangeRecord, what string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: %d records, want %d", what, len(got), len(want))
	}
	for i := range want {
		if got[i].LSN != want[i].LSN || got[i].Tag != want[i].Tag || !bytes.Equal(got[i].Payload, want[i].Payload) {
			t.Fatalf("%s: record %d = LSN %d tag %v, want LSN %d tag %v", what, i, got[i].LSN, got[i].Tag, want[i].LSN, want[i].Tag)
		}
	}
}

func TestBadgerDropKeepsTheFeedAbove(t *testing.T) {
	bs := openLogged(t, t.TempDir())
	defer func() { _ = bs.Close() }()
	putLogged(t, bs, 1, 10)
	before, err := bs.ChangeFeed(4, 0)
	if err != nil {
		t.Fatalf("ChangeFeed: %v", err)
	}
	if err := bs.DropChangesThrough(4); err != nil {
		t.Fatalf("DropChangesThrough(4): %v", err)
	}
	after, err := bs.ChangeFeed(4, 0)
	if err != nil {
		t.Fatalf("ChangeFeed after the drop: %v", err)
	}
	sameRecords(t, after, before, "feed after 4")
	if last, err := bs.LastCommittedLSN(); err != nil || last != 10 {
		t.Fatalf("LastCommittedLSN = %d, %v; want 10", last, err)
	}
	if n := changeLogKeys(t, bs); n != 6 {
		t.Fatalf("the log holds %d keys after dropping 4 of 10; want 6", n)
	}
	putLogged(t, bs, 11, 11)
	if recs, err := bs.ChangeFeed(10, 0); err != nil || len(recs) != 1 || recs[0].LSN != 11 {
		t.Fatalf("the next write after the drop: %v, %v; want LSN 11", recs, err)
	}
}

func TestBadgerReadBelowDroppedFloorFails(t *testing.T) {
	bs := openLogged(t, t.TempDir())
	defer func() { _ = bs.Close() }()
	putLogged(t, bs, 1, 6)
	if err := bs.DropChangesThrough(3); err != nil {
		t.Fatalf("DropChangesThrough(3): %v", err)
	}
	if _, err := bs.ChangeFeed(2, 0); !errors.Is(err, storecontract.ErrChangesDropped) {
		t.Fatalf("ChangeFeed below the floor = %v; want ErrChangesDropped", err)
	}
	called := false
	if err := bs.ForEachChange(0, func(storecontract.ChangeRecord) bool { called = true; return true }); !errors.Is(err, storecontract.ErrChangesDropped) || called {
		t.Fatalf("ForEachChange from 0 = %v (callback run: %t); want ErrChangesDropped before any record", err, called)
	}
	if recs, err := bs.ChangeFeed(3, 0); err != nil || len(recs) != 3 || recs[0].LSN != 4 {
		t.Fatalf("ChangeFeed at the floor = %d records, %v; want 3 from LSN 4", len(recs), err)
	}
	if floor, err := bs.ChangeLogFloor(); err != nil || floor != 3 {
		t.Fatalf("ChangeLogFloor = %d, %v; want 3", floor, err)
	}
}

func TestBadgerDropRefusesBeforeAnyEffect(t *testing.T) {
	bs := openLogged(t, t.TempDir())
	putLogged(t, bs, 1, 5)
	putTestNode(t, bs, 6, 10, nil) // buffered, not committed
	if err := bs.DropChangesThrough(6); !errors.Is(err, storecontract.ErrInvalidStoreMutation) {
		t.Fatalf("DropChangesThrough above the last committed LSN = %v; want ErrInvalidStoreMutation", err)
	}
	if err := bs.Flush(); err != nil {
		t.Fatal(err)
	}
	if recs, err := bs.ChangeFeed(0, 0); err != nil || len(recs) != 6 {
		t.Fatalf("ChangeFeed(0) after the refusal = %d records, %v; want 6", len(recs), err)
	}
	if floor, err := bs.ChangeLogFloor(); err != nil || floor != 0 {
		t.Fatalf("ChangeLogFloor after the refusal = %d, %v; want 0", floor, err)
	}
	if err := bs.Close(); err != nil {
		t.Fatal(err)
	}
	if err := bs.DropChangesThrough(1); err == nil {
		t.Fatalf("DropChangesThrough on a closed store succeeded")
	}

	off, err := New(Config{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = off.Close() }()
	if err := off.DropChangesThrough(0); !errors.Is(err, storecontract.ErrCapabilityNotSupported) {
		t.Fatalf("DropChangesThrough with the log off = %v; want ErrCapabilityNotSupported", err)
	}
	if _, err := off.ChangeLogFloor(); !errors.Is(err, storecontract.ErrCapabilityNotSupported) {
		t.Fatalf("ChangeLogFloor with the log off = %v; want ErrCapabilityNotSupported", err)
	}
}

func TestBadgerDropSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	bs := openLogged(t, dir)
	putLogged(t, bs, 1, 8)
	if err := bs.DropChangesThrough(8); err != nil {
		t.Fatalf("DropChangesThrough(8): %v", err)
	}
	if err := bs.Close(); err != nil {
		t.Fatal(err)
	}
	bs = openLogged(t, dir)
	defer func() { _ = bs.Close() }()
	if floor, err := bs.ChangeLogFloor(); err != nil || floor != 8 {
		t.Fatalf("ChangeLogFloor after a reopen = %d, %v; want 8", floor, err)
	}
	if last, err := bs.LastCommittedLSN(); err != nil || last != 8 {
		t.Fatalf("LastCommittedLSN after a reopen = %d, %v; want 8", last, err)
	}
	if _, err := bs.ChangeFeed(7, 0); !errors.Is(err, storecontract.ErrChangesDropped) {
		t.Fatalf("ChangeFeed below the floor after a reopen = %v; want ErrChangesDropped", err)
	}
	putLogged(t, bs, 9, 10)
	if recs, err := bs.ChangeFeed(8, 0); err != nil || len(recs) != 2 || recs[0].LSN != 9 || recs[1].LSN != 10 {
		t.Fatalf("the feed above the floor after a reopen: %v, %v; want LSNs 9 and 10", recs, err)
	}
}

// A crash after the floor is durable and before the records are deleted leaves
// records below the floor: no read returns them and the next drop deletes them.
func TestBadgerDropAfterCrashBetweenFloorAndDelete(t *testing.T) {
	dir := t.TempDir()
	bs := openLogged(t, dir)
	putLogged(t, bs, 1, 6)
	if err := bs.db.Update(func(txn *badgerv4.Txn) error {
		return txn.Set(storepkg.ChangeLogFloorKey, floorValue(4))
	}); err != nil {
		t.Fatal(err)
	}
	if err := bs.Close(); err != nil {
		t.Fatal(err)
	}
	bs = openLogged(t, dir)
	defer func() { _ = bs.Close() }()
	if _, err := bs.ChangeFeed(3, 0); !errors.Is(err, storecontract.ErrChangesDropped) {
		t.Fatalf("ChangeFeed below the floor = %v; want ErrChangesDropped", err)
	}
	if recs, err := bs.ChangeFeed(4, 0); err != nil || len(recs) != 2 || recs[0].LSN != 5 {
		t.Fatalf("ChangeFeed at the floor = %d records, %v; want 2 from LSN 5", len(recs), err)
	}
	if err := bs.DropChangesThrough(5); err != nil {
		t.Fatalf("DropChangesThrough(5): %v", err)
	}
	if n := changeLogKeys(t, bs); n != 1 {
		t.Fatalf("the log holds %d keys after the next drop; want 1 (LSN 6)", n)
	}
}

// A consumer that follows the log and drops what it read: the change-log keys
// the store holds after 10 times the records are at most 1.2 times those of
// the short run.
func TestBadgerDroppedLogFollowsTheUnreadPart(t *testing.T) {
	held := func(records int) int {
		bs := openLogged(t, t.TempDir())
		defer func() { _ = bs.Close() }()
		var cursor uint64
		for id := int64(1); id <= int64(records); id += 10 {
			putLogged(t, bs, id, id+9)
			if err := bs.ForEachChange(cursor, func(rec storecontract.ChangeRecord) bool {
				cursor = rec.LSN
				return true
			}); err != nil {
				t.Fatalf("ForEachChange: %v", err)
			}
			if err := bs.DropChangesThrough(cursor - 5); err != nil { // the last five stay unread
				t.Fatalf("DropChangesThrough: %v", err)
			}
		}
		return changeLogKeys(t, bs)
	}
	short, long := held(100), held(1000)
	if short == 0 || long*10 > short*12 {
		t.Fatalf("change-log keys held: %d after 1000 records, %d after 100; want at most 1.2 times", long, short)
	}
}
