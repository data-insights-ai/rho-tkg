package badger

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"sync"

	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/storeutil"
	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	badgerv4 "github.com/dgraph-io/badger/v4"
)

// DefaultChangeLogInMemoryBytes is the bound of a store's in-memory change log
// when Config.ChangeLogInMemoryBytes is 0.
const DefaultChangeLogInMemoryBytes = 64 << 20

// ErrChangeLogLost names change-log records held in memory that no read can
// return any more: the floor is raised over them.
var ErrChangeLogLost = errors.New("graph: change-log records held in memory were lost")

// memLogRecordOverhead is what the log holds per record beside its value: the
// LSN and the value's slice header.
const memLogRecordOverhead = 32

// memLog holds the committed change-log records of a store opened with
// Config.ChangeLogInMemory, in LSN order, until a consumer drops them.
// Every record above diskHigh that is not dropped is here; every one at or
// below it is in badger. gen moves whenever a record leaves memory.
type memLog struct {
	mu        sync.Mutex
	recs      []pendingLogRecord
	head      int
	bytes     int64
	diskHigh  uint64
	committed uint64
	gen       uint64
}

// memLogBytes is what a record of value length n holds in the log.
func memLogBytes(n int) int64 { return int64(n) + memLogRecordOverhead }

// add appends a flush's committed records, which follow every record held.
func (m *memLog) add(recs []pendingLogRecord) {
	m.mu.Lock()
	for _, r := range recs {
		m.recs = append(m.recs, r)
		m.bytes += memLogBytes(len(r.value))
		m.committed = max(m.committed, r.lsn)
	}
	m.mu.Unlock()
}

// dropThroughLocked removes the records at or below lsn. Caller holds mu.
func (m *memLog) dropThroughLocked(lsn uint64) {
	live := m.recs[m.head:]
	n := sort.Search(len(live), func(i int) bool { return live[i].lsn > lsn })
	m.removeOldestLocked(n)
}

// removeOldestLocked removes the n oldest records and frees their values.
func (m *memLog) removeOldestLocked(n int) {
	if n == 0 {
		return
	}
	for i := m.head; i < m.head+n; i++ {
		m.bytes -= memLogBytes(len(m.recs[i].value))
		m.recs[i] = pendingLogRecord{}
	}
	m.head += n
	m.gen++
	switch {
	case m.head == len(m.recs):
		m.recs, m.head = nil, 0
	case m.head*2 >= len(m.recs):
		m.recs, m.head = append([]pendingLogRecord(nil), m.recs[m.head:]...), 0
	}
}

// clearLocked removes every record; records at or below diskHigh are in badger.
func (m *memLog) clearLocked(diskHigh uint64) {
	m.removeOldestLocked(len(m.recs) - m.head)
	m.diskHigh = diskHigh
	m.committed = max(m.committed, diskHigh)
	m.gen++
}

// pageLocked appends to out up to limit records with LSN above after.
func (m *memLog) pageLocked(after uint64, limit int, out []storecontract.ChangeRecord) ([]storecontract.ChangeRecord, error) {
	live := m.recs[m.head:]
	i := sort.Search(len(live), func(i int) bool { return live[i].lsn > after })
	for ; i < len(live) && (limit <= 0 || len(out) < limit); i++ {
		tag, payload, err := storepkg.SplitChangeValue(live[i].value)
		if err != nil {
			return nil, err
		}
		out = append(out, storecontract.ChangeRecord{LSN: live[i].lsn, Tag: tag, Payload: payload})
	}
	return out, nil
}

// ChangeLogInMemoryBytes returns what the in-memory change log holds, 0 when
// the store keeps its change log in badger.
func (bs *Store) ChangeLogInMemoryBytes() int64 {
	if bs == nil || !bs.memLogOn {
		return 0
	}
	bs.memLog.mu.Lock()
	defer bs.memLog.mu.Unlock()
	return bs.memLog.bytes
}

// memLogHolds reports whether the in-memory log holds a record.
func (bs *Store) memLogHolds() bool {
	bs.memLog.mu.Lock()
	defer bs.memLog.mu.Unlock()
	return len(bs.memLog.recs) > bs.memLog.head
}

// memChangeFeedPage reads up to limit records after afterLSN: those in badger
// at or below diskHigh, then those in memory. A record that leaves memory
// during the badger read makes the page start again.
func (bs *Store) memChangeFeedPage(afterLSN uint64, limit int) ([]storecontract.ChangeRecord, error) {
	m := &bs.memLog
	for {
		m.mu.Lock()
		if floor := bs.logFloor.Load(); afterLSN < floor {
			m.mu.Unlock()
			return nil, fmt.Errorf("graph: change feed after LSN %d: %w through LSN %d", afterLSN, storecontract.ErrChangesDropped, floor)
		}
		if afterLSN >= m.diskHigh {
			n := len(m.recs) - m.head
			if limit > 0 {
				n = min(n, limit)
			}
			recs, err := m.pageLocked(afterLSN, limit, make([]storecontract.ChangeRecord, 0, n))
			m.mu.Unlock()
			return recs, err
		}
		gen := m.gen
		m.mu.Unlock()
		recs, err := bs.diskChangeFeedPage(afterLSN, limit)
		if err != nil || (limit > 0 && len(recs) >= limit) {
			return recs, err
		}
		after := afterLSN
		if len(recs) > 0 {
			after = recs[len(recs)-1].LSN
		}
		m.mu.Lock()
		if m.gen != gen {
			m.mu.Unlock()
			continue
		}
		recs, err = m.pageLocked(after, limit, recs)
		m.mu.Unlock()
		return recs, err
	}
}

// writeLogRecords writes records to badger in the change log's format and
// returns the bytes handed to badger.
func (bs *Store) writeLogRecords(recs []pendingLogRecord) (int64, error) {
	if bs.dbClosed.Load() {
		return 0, badgerv4.ErrDBClosed
	}
	wb := bs.db.NewWriteBatch()
	defer wb.Cancel()
	var n int64
	for _, r := range recs {
		if err := wb.SetEntry(badgerv4.NewEntry(storepkg.ChangeLogKey(r.lsn), r.value)); err != nil {
			return 0, err
		}
		n += pendingTxnSize(changeLogKeyLen, len(r.value))
	}
	if err := wb.Flush(); err != nil {
		return 0, err
	}
	bs.committedBytes.Add(n)
	return n, nil
}

// spillMemLogLocked writes the oldest records to badger until the log holds at
// most half its bound. Caller holds flushMu.
func (bs *Store) spillMemLogLocked() error {
	m := &bs.memLog
	m.mu.Lock()
	if m.bytes <= bs.memLogMax {
		m.mu.Unlock()
		return nil
	}
	live := m.recs[m.head:]
	n, left := 0, m.bytes
	for n < len(live) && left > bs.memLogMax/2 {
		left -= memLogBytes(len(live[n].value))
		n++
	}
	spill := append([]pendingLogRecord(nil), live[:n]...)
	m.mu.Unlock()
	if _, err := bs.writeLogRecords(spill); err != nil {
		return fmt.Errorf("graph: spill change log: %w", err)
	}
	m.mu.Lock()
	m.diskHigh = max(m.diskHigh, spill[len(spill)-1].lsn)
	m.removeOldestLocked(n)
	m.mu.Unlock()
	return nil
}

// persistMemLogLocked writes the records no consumer dropped and the floor to
// badger, then deletes the marker; a store whose staged flush failed keeps it.
// Caller holds flushMu.
func (bs *Store) persistMemLogLocked() error {
	if !bs.memLogOn || bs.readOnly {
		return nil
	}
	if injected := bs.failNextPersist.Swap(nil); injected != nil {
		return fmt.Errorf("graph: persist change log: %w: %w", ErrChangeLogLost, *injected)
	}
	m := &bs.memLog
	m.mu.Lock()
	recs := append([]pendingLogRecord(nil), m.recs[m.head:]...)
	m.mu.Unlock()
	if len(recs) > 0 {
		if _, err := bs.writeLogRecords(recs); err != nil {
			return fmt.Errorf("graph: persist change log: %w: %w", ErrChangeLogLost, err)
		}
		m.mu.Lock()
		m.diskHigh = max(m.diskHigh, recs[len(recs)-1].lsn)
		m.removeOldestLocked(len(recs))
		m.mu.Unlock()
	}
	if err := bs.stagedFailureErr(); err != nil {
		return fmt.Errorf("graph: persist change log: %w: %w", ErrChangeLogLost, err)
	}
	if bs.dbClosed.Load() {
		return fmt.Errorf("graph: persist change log: %w: %w", ErrChangeLogLost, badgerv4.ErrDBClosed)
	}
	if err := bs.update(func(txn *badgerv4.Txn) error {
		if floor := bs.logFloor.Load(); floor > 0 {
			if err := txn.Set(storepkg.ChangeLogFloorKey, floorValue(floor)); err != nil {
				return err
			}
		}
		return txn.Delete(storepkg.ChangeLogInMemoryKey)
	}); err != nil {
		return fmt.Errorf("graph: persist change log: %w: %w", ErrChangeLogLost, err)
	}
	bs.memLogMarked = false
	return nil
}

// memLogMarkerEntry is the flush entry that marks the store as holding
// change-log records in memory, written with the first such flush of an open.
func memLogMarkerEntry(lsn uint64) flushEntry {
	v := make([]byte, 8)
	binary.BigEndian.PutUint64(v, lsn)
	return flushEntry{key: storepkg.ChangeLogInMemoryKey, value: v}
}

// readMemLogMarker reports whether an earlier open held change-log records in
// memory and did not close cleanly.
func readMemLogMarker(txn *badgerv4.Txn) (bool, error) {
	_, err := txn.Get(storepkg.ChangeLogInMemoryKey)
	switch {
	case err == badgerv4.ErrKeyNotFound:
		return false, nil
	case err != nil:
		return false, fmt.Errorf("graph: read change-log marker: %w", err)
	}
	return true, nil
}

// raiseFloorAfterLostLog raises the floor to the last committed LSN when an
// earlier open lost records it held in memory, so a resume below it is refused.
func (bs *Store) raiseFloorAfterLostLog(last uint64) error {
	floor := max(bs.logFloor.Load(), last)
	if bs.logger != nil {
		bs.logger.Warningf("graph: change-log records held in memory were lost by an unclean close; the change log's floor rises to LSN %d", floor)
	}
	if !bs.readOnly {
		if err := bs.update(func(txn *badgerv4.Txn) error {
			if err := txn.Set(storepkg.ChangeLogFloorKey, floorValue(floor)); err != nil {
				return err
			}
			return txn.Delete(storepkg.ChangeLogInMemoryKey)
		}); err != nil {
			return fmt.Errorf("graph: raise the change-log floor after lost records: %w", err)
		}
	}
	bs.logFloor.Store(floor)
	if bs.onLogLost != nil {
		bs.onLogLost(floor, fmt.Errorf("%w by an unclean close: the floor rises to LSN %d", ErrChangeLogLost, floor))
	}
	return nil
}

// memLogCommitted is the highest LSN the in-memory log has taken.
func (bs *Store) memLogCommitted() uint64 {
	bs.memLog.mu.Lock()
	defer bs.memLog.mu.Unlock()
	return bs.memLog.committed
}

// openMemLog starts the in-memory log above the records badger holds and
// raises the floor when an earlier open lost records it held in memory.
func (bs *Store) openMemLog() error {
	last := bs.logHigh.Load()
	bs.memLog.diskHigh, bs.memLog.committed = last, last
	var lost bool
	if err := bs.view(func(txn *badgerv4.Txn) error {
		var err error
		lost, err = readMemLogMarker(txn)
		return err
	}); err != nil {
		return err
	}
	if lost {
		return bs.raiseFloorAfterLostLog(last)
	}
	return nil
}
