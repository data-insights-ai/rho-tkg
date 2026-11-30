package memory

import (
	"bytes"
	"errors"
	"runtime"
	"sync"
	"testing"
	"weak"

	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
)

var _ storecontract.ChangeLogDropCapability = (*Store)(nil)

// loggedStore returns a memory store with the change log on and n node puts,
// so its log holds LSNs 1..n.
func loggedStore(t *testing.T, n int) *Store {
	t.Helper()
	ms := New(WithChangeLog())
	for i := 1; i <= n; i++ {
		if err := ms.PutNode(memNode(int64(i), 10)); err != nil {
			t.Fatalf("PutNode %d: %v", i, err)
		}
	}
	return ms
}

func feedLSNs(t *testing.T, ms *Store, after uint64) []uint64 {
	t.Helper()
	recs, err := ms.ChangeFeed(after, 0)
	if err != nil {
		t.Fatalf("ChangeFeed(%d): %v", after, err)
	}
	out := make([]uint64, len(recs))
	for i, r := range recs {
		out[i] = r.LSN
	}
	return out
}

func TestDropChangesThroughKeepsTheFeedAbove(t *testing.T) {
	ms := loggedStore(t, 10)
	before, err := ms.ChangeFeed(4, 0)
	if err != nil {
		t.Fatalf("ChangeFeed: %v", err)
	}
	if err := ms.DropChangesThrough(4); err != nil {
		t.Fatalf("DropChangesThrough(4): %v", err)
	}
	if last, err := ms.LastCommittedLSN(); err != nil || last != 10 {
		t.Fatalf("LastCommittedLSN = %d, %v; want 10", last, err)
	}
	after, err := ms.ChangeFeed(4, 0)
	if err != nil {
		t.Fatalf("ChangeFeed after drop: %v", err)
	}
	if len(after) != len(before) {
		t.Fatalf("feed after 4: %d records after the drop, %d before", len(after), len(before))
	}
	for i := range before {
		if after[i].LSN != before[i].LSN || after[i].Tag != before[i].Tag || !bytes.Equal(after[i].Payload, before[i].Payload) {
			t.Fatalf("record %d after the drop = %+v, before = %+v", i, after[i], before[i])
		}
	}
	if len(ms.changeLog) != 6 || ms.changeLog[0].LSN != 5 {
		t.Fatalf("the log holds %d records from LSN %d; want 6 from LSN 5", len(ms.changeLog), ms.changeLog[0].LSN)
	}
	if err := ms.PutNode(memNode(11, 10)); err != nil {
		t.Fatalf("PutNode: %v", err)
	}
	if got := feedLSNs(t, ms, 10); len(got) != 1 || got[0] != 11 {
		t.Fatalf("the next write after the drop has LSNs %v; want [11]", got)
	}
}

func TestDropChangesThroughFreesDroppedPayloads(t *testing.T) {
	ms := loggedStore(t, 6)
	var dropped []weak.Pointer[byte]
	for _, rec := range ms.changeLog[:5] {
		dropped = append(dropped, weak.Make(&rec.Payload[0]))
	}
	kept := weak.Make(&ms.changeLog[5].Payload[0])
	if err := ms.DropChangesThrough(5); err != nil {
		t.Fatalf("DropChangesThrough(5): %v", err)
	}
	runtime.GC()
	for i, w := range dropped {
		if w.Value() != nil {
			t.Fatalf("the payload of dropped LSN %d is still reachable after GC", i+1)
		}
	}
	if kept.Value() == nil {
		t.Fatalf("the payload of LSN 6, which was not dropped, was freed")
	}
	runtime.KeepAlive(ms)
}

func TestReadBelowDroppedFloorFails(t *testing.T) {
	ms := loggedStore(t, 10)
	if err := ms.DropChangesThrough(4); err != nil {
		t.Fatalf("DropChangesThrough(4): %v", err)
	}
	if recs, err := ms.ChangeFeed(3, 0); !errors.Is(err, storecontract.ErrChangesDropped) || recs != nil {
		t.Fatalf("ChangeFeed(3) = %d records, %v; want ErrChangesDropped", len(recs), err)
	}
	if recs, err := ms.ChangeFeed(0, 1); !errors.Is(err, storecontract.ErrChangesDropped) || recs != nil {
		t.Fatalf("ChangeFeed(0, 1) = %d records, %v; want ErrChangesDropped", len(recs), err)
	}
	called := 0
	err := ms.ForEachChange(3, func(storecontract.ChangeRecord) bool { called++; return true })
	if !errors.Is(err, storecontract.ErrChangesDropped) || called != 0 {
		t.Fatalf("ForEachChange(3) = %d callbacks, %v; want none and ErrChangesDropped", called, err)
	}
	if got := feedLSNs(t, ms, 4); len(got) != 6 || got[0] != 5 {
		t.Fatalf("ChangeFeed(4) = %v; want LSNs 5..10", got)
	}
	if err := ms.DropChangesThrough(10); err != nil {
		t.Fatalf("DropChangesThrough(10): %v", err)
	}
	if got := feedLSNs(t, ms, 10); len(got) != 0 {
		t.Fatalf("ChangeFeed(10) after dropping everything = %v; want empty", got)
	}
	if _, err := ms.ChangeFeed(9, 0); !errors.Is(err, storecontract.ErrChangesDropped) {
		t.Fatalf("ChangeFeed(9) after dropping everything = %v; want ErrChangesDropped", err)
	}
}

func TestDropChangesThroughRefusesBeforeAnyEffect(t *testing.T) {
	ms := loggedStore(t, 10)
	if err := ms.DropChangesThrough(11); !errors.Is(err, storecontract.ErrInvalidStoreMutation) {
		t.Fatalf("DropChangesThrough(11) above LSN 10 = %v; want ErrInvalidStoreMutation", err)
	}
	if got := feedLSNs(t, ms, 0); len(got) != 10 {
		t.Fatalf("a refused drop changed the feed: %v", got)
	}
	if err := ms.DropChangesThrough(0); err != nil {
		t.Fatalf("DropChangesThrough(0): %v", err)
	}
	if got := feedLSNs(t, ms, 0); len(got) != 10 {
		t.Fatalf("DropChangesThrough(0) changed the feed: %v", got)
	}
	if err := ms.DropChangesThrough(5); err != nil {
		t.Fatalf("DropChangesThrough(5): %v", err)
	}
	for _, lsn := range []uint64{3, 5} {
		if err := ms.DropChangesThrough(lsn); err != nil {
			t.Fatalf("DropChangesThrough(%d) at or below the floor: %v", lsn, err)
		}
		if got := feedLSNs(t, ms, 5); len(got) != 5 || got[0] != 6 {
			t.Fatalf("DropChangesThrough(%d) at or below the floor changed the feed: %v", lsn, got)
		}
	}

	off := New()
	if err := off.PutNode(memNode(1, 10)); err != nil {
		t.Fatalf("PutNode: %v", err)
	}
	for _, lsn := range []uint64{0, 1} {
		if err := off.DropChangesThrough(lsn); !errors.Is(err, storecontract.ErrCapabilityNotSupported) {
			t.Fatalf("DropChangesThrough(%d) with the log off = %v; want ErrCapabilityNotSupported", lsn, err)
		}
	}
	if _, err := off.ChangeLogFloor(); !errors.Is(err, storecontract.ErrCapabilityNotSupported) {
		t.Fatalf("ChangeLogFloor with the log off = %v; want ErrCapabilityNotSupported", err)
	}

	if err := ms.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := ms.DropChangesThrough(6); !errors.Is(err, storecontract.ErrStoreClosed) {
		t.Fatalf("DropChangesThrough on a closed store = %v; want ErrStoreClosed", err)
	}
}

func TestChangeLogFloorNamesWhereTheLogStarts(t *testing.T) {
	ms := loggedStore(t, 10)
	want := func(w uint64) {
		t.Helper()
		if got, err := ms.ChangeLogFloor(); err != nil || got != w {
			t.Fatalf("ChangeLogFloor = %d, %v; want %d", got, err, w)
		}
	}
	want(0)
	if err := ms.DropChangesThrough(3); err != nil {
		t.Fatalf("DropChangesThrough(3): %v", err)
	}
	want(3)
	if err := ms.DropChangesThrough(2); err != nil {
		t.Fatalf("DropChangesThrough(2): %v", err)
	}
	want(3)
	if err := ms.DropChangesThrough(7); err != nil {
		t.Fatalf("DropChangesThrough(7): %v", err)
	}
	want(7)
}

// A writer appends while a consumer reads and drops what it has read: every
// LSN reaches the consumer once, in order, and no read fails.
func TestDropChangesThroughConcurrentWithWriter(t *testing.T) {
	const n = 2000
	ms := New(WithChangeLog())
	var wg sync.WaitGroup
	wg.Add(1)
	writeErr := make(chan error, 1)
	go func() {
		defer wg.Done()
		for i := 1; i <= n; i++ {
			if err := ms.PutNode(memNode(int64(i), 10)); err != nil {
				writeErr <- err
				return
			}
		}
	}()
	var cursor uint64
	for cursor < n {
		err := ms.ForEachChange(cursor, func(rec storecontract.ChangeRecord) bool {
			if rec.LSN != cursor+1 {
				t.Errorf("read LSN %d after %d", rec.LSN, cursor)
				return false
			}
			cursor = rec.LSN
			return true
		})
		if err != nil {
			t.Fatalf("ForEachChange(%d): %v", cursor, err)
		}
		if t.Failed() {
			break
		}
		if err := ms.DropChangesThrough(cursor); err != nil {
			t.Fatalf("DropChangesThrough(%d): %v", cursor, err)
		}
		select {
		case err := <-writeErr:
			t.Fatalf("PutNode: %v", err)
		default:
		}
		runtime.Gosched()
	}
	wg.Wait()
	if floor, err := ms.ChangeLogFloor(); err != nil || floor != n || len(ms.changeLog) != 0 {
		t.Fatalf("at the end: floor %d (%v), %d records held; want floor %d and none", floor, err, len(ms.changeLog), n)
	}
}

// followAndDrop writes n records in chunks while a consumer reads each chunk
// and drops what it read; it returns the most records and slots the log held.
func followAndDrop(t *testing.T, n, chunk int) (records, slots int) {
	t.Helper()
	ms := New(WithChangeLog())
	var cursor uint64
	for i := 1; i <= n; i++ {
		if err := ms.PutNode(memNode(int64(i), 10)); err != nil {
			t.Fatalf("PutNode %d: %v", i, err)
		}
		if i%chunk != 0 && i != n {
			continue
		}
		records = max(records, len(ms.changeLog))
		slots = max(slots, cap(ms.changeLog))
		if err := ms.ForEachChange(cursor, func(rec storecontract.ChangeRecord) bool {
			cursor = rec.LSN
			return true
		}); err != nil {
			t.Fatalf("ForEachChange(%d): %v", cursor, err)
		}
		if err := ms.DropChangesThrough(cursor); err != nil {
			t.Fatalf("DropChangesThrough(%d): %v", cursor, err)
		}
	}
	return records, slots
}

// The log a following consumer drops holds what is unread, not the run: ten
// times the records leave at most 1.2 times the records and slots held.
func TestDroppedLogFollowsTheUnreadPart(t *testing.T) {
	const chunk = 100
	shortRecords, shortSlots := followAndDrop(t, 2_000, chunk)
	longRecords, longSlots := followAndDrop(t, 20_000, chunk)
	t.Logf("records held: %d short, %d long; slots: %d short, %d long", shortRecords, longRecords, shortSlots, longSlots)
	if longRecords*5 > shortRecords*6 || longSlots*5 > shortSlots*6 {
		t.Fatalf("ten times the records held %d records in %d slots, the short run %d in %d; want at most 1.2 times",
			longRecords, longSlots, shortRecords, shortSlots)
	}
}
