package badger

import (
	"encoding/binary"
	"fmt"

	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/storeutil"
	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	badgerv4 "github.com/dgraph-io/badger/v4"
)

// DropChangesThrough drops the committed change-log records with LSN at or
// below lsn (store.ChangeLogDropCapability). An lsn above LastCommittedLSN is
// refused before any effect; LastLSNKey and the records above lsn stay.
func (bs *Store) DropChangesThrough(lsn uint64) error {
	if err := bs.checkOpen(); err != nil {
		return err
	}
	if !bs.logEnabled.Load() {
		return fmt.Errorf("graph: drop changes: %w (no change-log)", storecontract.ErrCapabilityNotSupported)
	}
	last, err := bs.LastCommittedLSN()
	if err != nil {
		return err
	}
	if lsn > last {
		return fmt.Errorf("graph: %w: drop changes through LSN %d above the last committed LSN %d", ErrInvalidStoreMutation, lsn, last)
	}
	return bs.DropChangeLogThrough(lsn)
}

// ChangeLogFloor returns the highest dropped LSN, 0 when nothing was dropped.
func (bs *Store) ChangeLogFloor() (uint64, error) {
	if err := bs.checkOpen(); err != nil {
		return 0, err
	}
	if !bs.logEnabled.Load() {
		return 0, fmt.Errorf("graph: change-log floor: %w (no change-log)", storecontract.ErrCapabilityNotSupported)
	}
	return bs.logFloor.Load(), nil
}

// DropChangeLogThrough deletes the records at or below lsn in one batch whose
// first entry raises the floor; it checks lsn against no watermark, for an
// owner that draws LSNs store-wide (tiered). The first drop of an open deletes
// from the log's start, so records a crash left below the floor go too.
func (bs *Store) DropChangeLogThrough(lsn uint64) error {
	if err := bs.checkWritable(); err != nil {
		return err
	}
	bs.flushMu.Lock()
	defer bs.flushMu.Unlock()
	floor := bs.logFloor.Load()
	if lsn <= floor && bs.logSwept {
		return nil
	}
	if bs.memLogOn {
		return bs.dropMemLogThroughLocked(floor, lsn)
	}
	return bs.dropDiskLogThroughLocked(floor, lsn)
}

// dropMemLogThroughLocked drops the records at or below lsn from memory; only
// records in badger, from an earlier open or a spill, are deleted there.
// Caller holds flushMu.
func (bs *Store) dropMemLogThroughLocked(floor, lsn uint64) error {
	bs.memLog.mu.Lock()
	onDisk := bs.memLog.diskHigh > floor
	bs.memLog.mu.Unlock()
	if onDisk || !bs.logSwept {
		if err := bs.dropDiskLogThroughLocked(floor, lsn); err != nil {
			return err
		}
	}
	bs.memLog.mu.Lock()
	bs.memLog.dropThroughLocked(lsn)
	bs.logFloor.Store(max(floor, lsn))
	bs.memLog.gen++
	bs.memLog.mu.Unlock()
	bs.logSwept = true
	return nil
}

// dropDiskLogThroughLocked deletes the records in badger at or below lsn and
// raises the floor. Caller holds flushMu.
func (bs *Store) dropDiskLogThroughLocked(floor, lsn uint64) error {
	from := floor + 1
	if !bs.logSwept {
		from = 0
	}
	floor = max(floor, lsn)

	wb := bs.db.NewWriteBatch()
	defer wb.Cancel()
	if err := wb.SetEntry(badgerv4.NewEntry(storepkg.ChangeLogFloorKey, floorValue(floor))); err != nil {
		return fmt.Errorf("graph: drop changes: floor: %w", err)
	}
	if err := bs.view(func(txn *badgerv4.Txn) error {
		opts := badgerv4.DefaultIteratorOptions
		opts.PrefetchValues = false
		prefix := storepkg.ChangeLogPrefix()
		opts.Prefix = prefix
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Seek(storepkg.ChangeLogKey(from)); it.ValidForPrefix(prefix); it.Next() {
			key := it.Item().KeyCopy(nil)
			if got, ok := storepkg.ChangeLogLSNFromKey(key); ok && got > floor {
				return nil
			}
			if err := wb.Delete(key); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return fmt.Errorf("graph: drop changes: %w", err)
	}
	if bs.dbClosed.Load() {
		return fmt.Errorf("graph: drop changes: %w", badgerv4.ErrDBClosed)
	}
	if err := wb.Flush(); err != nil {
		return fmt.Errorf("graph: drop changes: %w", err)
	}
	bs.memLog.mu.Lock()
	bs.logFloor.Store(floor)
	bs.memLog.gen++
	bs.memLog.mu.Unlock()
	bs.logSwept = true
	return nil
}

// DropChangeLogAtOrBelow drops the whole change-log keyspace, tombstones
// included, when every record the store holds is at or below floor, and
// reports whether it did; an owner calls it before the store closes for good.
func (bs *Store) DropChangeLogAtOrBelow(floor uint64) (bool, error) {
	if err := bs.checkWritable(); err != nil {
		return false, err
	}
	bs.flushMu.Lock()
	defer bs.flushMu.Unlock()
	bs.idxMu.Lock() // no door writes beside the prefix drop, as in Clear
	defer bs.idxMu.Unlock()
	high := bs.logHigh.Load()
	if high == 0 || high > floor {
		return false, nil
	}
	floor = max(floor, bs.logFloor.Load())
	// A key at LSN 0, which no read returns, makes the prefix hold a live key:
	// badger's DropPrefix skips a prefix that holds only deleted keys.
	if err := bs.update(func(txn *badgerv4.Txn) error {
		if err := txn.Set(storepkg.ChangeLogFloorKey, floorValue(floor)); err != nil {
			return err
		}
		return txn.Set(storepkg.ChangeLogKey(0), nil)
	}); err != nil {
		return false, fmt.Errorf("graph: drop change log: floor: %w", err)
	}
	bs.memLog.mu.Lock()
	bs.memLog.dropThroughLocked(floor)
	bs.logFloor.Store(floor)
	bs.memLog.gen++
	bs.memLog.mu.Unlock()
	if err := bs.db.DropPrefix(storepkg.ChangeLogPrefix()); err != nil {
		return false, fmt.Errorf("graph: drop change log: %w", err)
	}
	bs.logSwept = true
	bs.logHigh.CompareAndSwap(high, 0)
	return true, nil
}

func floorValue(lsn uint64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, lsn)
	return b
}
