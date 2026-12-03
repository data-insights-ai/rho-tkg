package tiered

import (
	"fmt"
	"log/slog"

	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
)

// logInMemoryKey is the reference shard's meta key that says a shard may hold
// change-log records in memory only; a clean Close clears it.
const logInMemoryKey = "changelog_in_memory_store"

// markLogInMemory writes the store's in-memory marker durably before the
// first shard keeps a record in memory only (badger.Config.OnChangeLogInMemory).
// The reference shard's own close needs none: every other shard closed first.
func (ts *Store) markLogInMemory() error {
	ts.logMarkMu.Lock()
	defer ts.logMarkMu.Unlock()
	ref := ts.refShard
	if ts.logMarked || ts.readOnly || ref == nil || ref.Closing() {
		return nil
	}
	if err := ref.MetaSetDurable(logInMemoryKey, []byte{1}); err != nil {
		return fmt.Errorf("graph: mark the change log in memory: %w", err)
	}
	ts.logMarked = true
	return nil
}

// noteLogLost raises the store's floor over records a shard lost
// (badger.Config.OnChangeLogLost) and keeps the marker for the next open.
func (ts *Store) noteLogLost(through uint64, err error) {
	ts.noteLogLostFloor(through)
	slog.Error("graph: change-log records lost; the store's floor rises over them", "through", through, "err", err)
	if merr := ts.markLogInMemory(); merr != nil {
		slog.Error("graph: change-log records lost; the marker for the next open was not written", "err", merr)
	}
}

// raiseFloorAfterLostLog raises the store's floor to the highest LSN ever
// minted when the marker says an earlier open may have lost records held in
// memory, on any shard, open now or not; a writable store then clears it.
func (ts *Store) raiseFloorAfterLostLog() error {
	if ts.changeLogAlloc == nil || ts.changeLogAlloc.isPoisoned() || ts.refShard == nil {
		return nil
	}
	v, err := ts.refShard.MetaGet(logInMemoryKey)
	if err != nil {
		return fmt.Errorf("graph: read the change log's in-memory marker: %w", err)
	}
	if len(v) == 0 || v[0] == 0 {
		return nil
	}
	floor := ts.changeLogAlloc.mintedHighWater()
	ts.noteLogLostFloor(floor)
	slog.Warn("graph: change-log records held in memory may have been lost by an unclean close; the store's floor rises", "through", floor)
	if ts.readOnly || ts.refShard.ReadOnlyStore() {
		return nil
	}
	if err := ts.refShard.DropChangeLogThrough(floor); err != nil {
		return fmt.Errorf("graph: raise the change-log floor after lost records: %w", err)
	}
	if err := ts.refShard.MetaSetDurable(logInMemoryKey, []byte{0}); err != nil {
		return fmt.Errorf("graph: clear the change log's in-memory marker: %w", err)
	}
	return nil
}

// noteLogLostFloor raises logLostFloor to through.
func (ts *Store) noteLogLostFloor(through uint64) {
	for cur := ts.logLostFloor.Load(); through > cur && !ts.logLostFloor.CompareAndSwap(cur, through); cur = ts.logLostFloor.Load() {
	}
}

// clearLogInMemoryMark runs in Close after every shard but the reference
// closed cleanly: the floor over lost records goes to the reference shard and
// the marker is cleared. It holds no lock across the reference shard's writes,
// which a flush of that shard may wait on.
func (ts *Store) clearLogInMemoryMark() error {
	ts.logMarkMu.Lock()
	marked := ts.logMarked
	ts.logMarkMu.Unlock()
	if !marked || ts.readOnly {
		return nil
	}
	if lost := ts.logLostFloor.Load(); lost > 0 {
		if err := ts.refShard.DropChangeLogThrough(lost); err != nil {
			return fmt.Errorf("graph: raise the change-log floor over lost records: %w", err)
		}
	}
	if err := ts.refShard.MetaSetDurable(logInMemoryKey, []byte{0}); err != nil {
		return fmt.Errorf("graph: clear the change log's in-memory marker: %w", err)
	}
	ts.logMarkMu.Lock()
	ts.logMarked = false
	ts.logMarkMu.Unlock()
	return nil
}

// lostFloorErr refuses a feed read that starts below the floor over lost records.
func (ts *Store) lostFloorErr(afterLSN uint64) error {
	if floor := ts.logLostFloor.Load(); afterLSN < floor {
		return fmt.Errorf("graph: change feed after LSN %d: %w through LSN %d", afterLSN, storecontract.ErrChangesDropped, floor)
	}
	return nil
}
