package badger

import (
	"maps"
	"runtime"
	"sync/atomic"
	"time"

	indexpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/index"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/storeutil"
	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
	badgerv4 "github.com/dgraph-io/badger/v4"
)

// SetDBClosedForTest marks the underlying Badger DB as closed (or open) without
// actually closing it. Tests use this to simulate a mid-Close state where any
// real DB call would block forever on `WaitForMark` (Badger v4 oracle goroutine
// shutdown leaves an in-flight `WriteBatch.Flush()` blocked indefinitely).
//
// Exported solely so tests in pkg/graph can drive the Close-race protection
// paths without actually closing the DB. Not for production use.
func (bs *Store) SetDBClosedForTest(closed bool) { bs.dbClosed.Store(closed) }

// SetNodeCountForTest sets the in-memory node-count counter to the given value.
// Tests use this to seed the counter without going through PutNode (avoids
// flushing data to disk while exercising error paths).
//
// Exported solely for test use; not for production.
func (bs *Store) SetNodeCountForTest(n int64) { bs.nodeCount.Store(n) }

// LockFlushMuForTest / UnlockFlushMuForTest expose the internal flushMu so the
// Clear+Flush serialization regression tests in pkg/graph can drive the
// race-protection path. The mutex normally serialises flush() and Clear()
// end-to-end; tests acquire it to verify Clear blocks waiting on it.
//
// Exported solely for test use; not for production.
func (bs *Store) LockFlushMuForTest()   { bs.flushMu.Lock() }
func (bs *Store) UnlockFlushMuForTest() { bs.flushMu.Unlock() }

// DBForTest returns the underlying *badgerv4.DB so corruption-injection tests in
// pkg/graph can write malformed entries directly. Not for production use.
// From then on the read doors open their own transactions, so they see the raw writes.
func (bs *Store) DBForTest() *badgerv4.DB {
	bs.rawWrites.Store(true)
	return bs.db
}

// RelTemporalIndexBuildsForTest reports how many relationship temporal
// indexes this store has built (create and rebuild at open). Not for
// production use.
func (bs *Store) RelTemporalIndexBuildsForTest() int64 { return bs.relTemporalBuilds.Load() }

// RelTemporalIndexBuildsTotalForTest reports relationship temporal index
// builds across every store opened in this process (a recovery probe
// included). Not for production use.
func RelTemporalIndexBuildsTotalForTest() int64 { return relTemporalBuildsTotal.Load() }

// PropertyIndexOnDiskForTest reports whether this shard was opened with
// Config.PropertyIndexOnDisk set. Exported so tiered-store tests can assert
// the tiered Config.PropertyIndexOnDisk pass-through actually reached a
// shard's badger.Config, distinct from proving the persisted keyspace has
// entries. Not for production use.
func (bs *Store) PropertyIndexOnDiskForTest() bool { return bs.propIdxOnDisk }

// OpenImageIntervalForTest reports the Config.OpenImageInterval this store
// was opened with, so tiered, sharded and graph tests can assert their
// pass-through reached it. Not for production use.
func (bs *Store) OpenImageIntervalForTest() time.Duration { return bs.imageInt }

// LabelIndexOnDiskForTest reports whether this shard was opened with
// Config.LabelIndexOnDisk set, and the entry count of its label->nodes map.
// Exported so tiered tests can assert the tiered pass-through reached a shard
// and left the map empty. Not for production use.
func (bs *Store) LabelIndexOnDiskForTest() (onDisk bool, labelN int) {
	bs.idxMu.RLock()
	defer bs.idxMu.RUnlock()
	return bs.labelOnDisk, len(bs.labelIdx)
}

// AdjacencyIndexOnDiskForTest reports whether this shard was opened with
// Config.AdjacencyIndexOnDisk set, and the entry counts of its outIdx and
// inIdx maps; revN is 0 (the revisions are a fixed striped table since
// EXISTMAP, nothing per rel). Exported so tiered tests can assert the tiered
// pass-through reached a shard and left its adjacency maps empty. Not for
// production use.
func (bs *Store) AdjacencyIndexOnDiskForTest() (onDisk bool, outN, inN, revN int) {
	bs.idxMu.RLock()
	defer bs.idxMu.RUnlock()
	return bs.adjOnDisk, len(bs.outIdx), len(bs.inIdx), 0
}

// RelMapBytesForTest returns the live heap bytes the per-rel RAM structures
// (relIDs, typeIdx, outIdx, inIdx) hold, measured as the heap growth of one
// clone of each (a clone keeps the source's table layout), so badger's
// own heap does not enter. It holds idxMu across two GCs; tests and benches
// only. Not for production use.
func (bs *Store) RelMapBytesForTest() float64 {
	var m0, m1 runtime.MemStats
	bs.idxMu.RLock()
	defer bs.idxMu.RUnlock()
	runtime.GC()
	runtime.ReadMemStats(&m0)
	ids := bs.relIDs.Clone()
	typ := make(map[uint16]indexpkg.IDSet, len(bs.typeIdx))
	for k, v := range bs.typeIdx {
		typ[k] = v.Clone()
	}
	out := make(map[types.NodeID]map[types.RelID]types.NodeID, len(bs.outIdx))
	for k, v := range bs.outIdx {
		out[k] = maps.Clone(v)
	}
	in := make(map[types.NodeID]map[types.RelID]inEdge, len(bs.inIdx))
	for k, v := range bs.inIdx {
		in[k] = maps.Clone(v)
	}
	runtime.GC()
	runtime.ReadMemStats(&m1)
	runtime.KeepAlive(&ids)
	runtime.KeepAlive(typ)
	runtime.KeepAlive(out)
	runtime.KeepAlive(in)
	return float64(m1.HeapAlloc) - float64(m0.HeapAlloc)
}

// TemporalIndexOnDiskForTest reports whether this shard was opened with
// Config.TemporalIndexOnDisk set. Exported so tiered-store tests can assert
// the tiered Config.TemporalIndexOnDisk pass-through actually reached a
// shard's badger.Config. Not for production use.
func (bs *Store) TemporalIndexOnDiskForTest() bool { return bs.temporalIdxOnDisk }

// TemporalIndexOnDiskBuiltForTest reports whether the persisted 0x0B
// rebuild-on-enable marker (storeutil.TemporalIndexOnDiskBuiltKey) is
// present in this store's Badger keyspace. Exported solely for tests
// asserting the one-time backfill actually committed the marker. Not for
// production use.
func (bs *Store) TemporalIndexOnDiskBuiltForTest() bool {
	found := false
	_ = bs.view(func(txn *badgerv4.Txn) error {
		_, err := txn.Get(storepkg.TemporalIndexOnDiskBuiltKey)
		found = err == nil
		return nil
	})
	return found
}

// TemporalIndexDiskEntryCountForTest returns the number of persisted 0x0B
// raw-entry rows for labelToken, counting both durable Badger rows and any
// unflushed pending overlay (set-vs-delete resolved per key). Exported solely
// for tests asserting write-path maintenance / backfill / drop-purge
// behavior of the TemporalIndexOnDisk keyspace. Not for production use.
func (bs *Store) TemporalIndexDiskEntryCountForTest(labelToken uint16) int {
	bs.idxMu.RLock()
	defer bs.idxMu.RUnlock()
	seen := make(map[string]bool)
	prefix := string(storepkg.TemporalIndexTokenPrefix(labelToken))
	bs.rangePending(func(k string, op writeOp) {
		if len(k) < len(prefix) || k[:len(prefix)] != prefix {
			return
		}
		seen[k] = op.opType == writeOpSet
	})
	count := 0
	_ = bs.view(func(txn *badgerv4.Txn) error {
		opts := badgerv4.DefaultIteratorOptions
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Seek([]byte(prefix)); it.ValidForPrefix([]byte(prefix)); it.Next() {
			k := string(it.Item().KeyCopy(nil))
			if live, overridden := seen[k]; overridden {
				if live {
					count++
				}
				delete(seen, k)
				continue
			}
			count++
		}
		return nil
	})
	for _, live := range seen {
		if live {
			count++
		}
	}
	return count
}

// NodeCacheForTest / RelCacheForTest return the entity caches so tests can call
// EvictForTest / ResetForTest from outside the package. Not for production use.
func (bs *Store) NodeCacheForTest() indexpkg.EntityCache[*types.Node] { return bs.nodeCache }
func (bs *Store) RelCacheForTest() indexpkg.EntityCache[*types.Relationship] {
	return bs.relCache
}

// LabelIndexForTest snapshots the current label-index entry for the given
// label token. The returned slice is a fresh copy and safe to inspect outside
// the Store lock. Returns (nil, false) if the label token is unknown.
//
// Exported solely for assertions in pkg/graph tests that previously poked
// directly at the unexported labelIdx map under idxMu.
func (bs *Store) LabelIndexForTest(token uint16) ([]types.NodeID, bool) {
	bs.idxMu.RLock()
	defer bs.idxMu.RUnlock()
	set, ok := bs.labelIdx[token]
	if !ok {
		return nil, false
	}
	out := make([]types.NodeID, 0, len(set))
	for id := range set {
		out = append(out, id)
	}
	return out, true
}

// SyncWritesForTest reports the resolved sync-writes setting (after the
// ReadOnly disable rule). Tests use this to verify config plumbing.
func (bs *Store) SyncWritesForTest() bool { return bs.syncWrites }

// FlushHeldForTest reports whether the store's mutation flush hold is on
// (store.MutationFlushHoldCapability). Not for production use.
func (bs *Store) FlushHeldForTest() bool { return bs.flushHold.Load() }

// FlushIntervalForTest reports the resolved async-flush interval. Tests use
// this to verify SyncWrites disables periodic flushes.
func (bs *Store) FlushIntervalForTest() time.Duration { return bs.flushInt }

// HasTemporalIndexForTest reports whether a temporal index exists for the
// given label token. Exposed so tests in pkg/graph can assert that
// CreateTemporalIndex/DropTemporalIndex propagated to a specific Store
// instance (e.g. the refArchive shard inside TieredStore).
func (bs *Store) HasTemporalIndexForTest(token uint16) bool {
	bs.idxMu.RLock()
	defer bs.idxMu.RUnlock()
	_, ok := bs.temporalIndexes[token]
	return ok
}

// HasHFIndexForTest reports whether a high-frequency temporal index exists
// for the given label token. Same purpose as HasTemporalIndexForTest.
func (bs *Store) HasHFIndexForTest(token uint16) bool {
	bs.idxMu.RLock()
	defer bs.idxMu.RUnlock()
	_, ok := bs.hfIndexes[token]
	return ok
}

// HFIndexPointQueryForTest returns the high-frequency index candidates for t.
// Exported solely for store-index assertions; not for production use.
func (bs *Store) HFIndexPointQueryForTest(token uint16, t types.Instant) []types.NodeID {
	bs.idxMu.RLock()
	defer bs.idxMu.RUnlock()
	hfi := bs.hfIndexes[token]
	if hfi == nil {
		return nil
	}
	return hfi.PointQuery(t)
}

// VectorIndexOptionsForTest returns the engine/tuning options currently in
// effect for the vector index at (labelToken, propertyKey) — i.e. what
// CreateVectorIndexWithOptions actually applied — and whether the index
// exists. Exported so callers outside this package (core, io, cross-backend
// parity tests) can assert that a non-default VectorIndexOptions took effect
// without reaching into the unexported vectorIndexes map. Not for production use.
func (bs *Store) VectorIndexOptionsForTest(labelToken uint16, propertyKey string) (storecontract.VectorIndexOptions, bool) {
	bs.idxMu.RLock()
	defer bs.idxMu.RUnlock()
	vi, ok := bs.vectorIndexes[indexpkg.VectorIndexKey{LabelToken: labelToken, PropertyKey: propertyKey}]
	if !ok {
		return storecontract.VectorIndexOptions{}, false
	}
	return storecontract.VectorIndexOptions{
		UseBruteForce:  vi.BruteForce,
		M:              vi.HNSWM,
		EfConstruction: vi.HNSWEfConstruction,
		EfSearch:       vi.HNSWEfSearch,
	}, true
}

// LockIdxMuRForTest / UnlockIdxMuRForTest expose the in-memory index mutex's
// read side. Tests use this to verify lock-ordering and to simulate readers
// holding the lock during a write. Acquires must always pair with a release.
func (bs *Store) LockIdxMuRForTest()   { bs.idxMu.RLock() }
func (bs *Store) UnlockIdxMuRForTest() { bs.idxMu.RUnlock() }

// ReadOnlyForTest reports whether the Store was opened read-only.
// Exposed so tests can assert tier-state plumbing through TieredStore.
func (bs *Store) ReadOnlyForTest() bool { return bs.readOnly }

// FlushDoneForTest / GCDoneForTest return the lifecycle done-channels for
// tests that wait on goroutine shutdown.
func (bs *Store) FlushDoneForTest() <-chan struct{} { return bs.flushDone }
func (bs *Store) GCDoneForTest() <-chan struct{}    { return bs.gcDone }

// DurableSyncCountForTest reports how many write-ahead-log fsyncs DurableFlush
// has issued. Exported solely for tests; not for production use.
func (bs *Store) DurableSyncCountForTest() int64 { return bs.durableSyncs.Load() }

// MetaSyncCountForTest reports how many fsyncs MetaSetDurable issued.
func (bs *Store) MetaSyncCountForTest() int64 { return bs.metaSyncs.Load() }

// SyncCountForTest returns the number of syncs this store asked of Badger for
// row data: WriteBatch commits Badger synced (SyncWrites) plus DurableFlush's
// WAL fsyncs. Badger splits a batch above its transaction size limit into
// several synced commits; this counts the batch once. Not for production use.
func (bs *Store) SyncCountForTest() int64 {
	return bs.syncedFlushes.Load() + bs.durableSyncs.Load()
}

// FailNextFlushForTest makes the next flush that has something to write fail
// with err just before its WriteBatch commits, through the real requeue path
// (the operations go back to the pending buffer). Not for production use.
func (bs *Store) FailNextFlushForTest(err error) { bs.failNextFlush.Store(&err) }

// FailNextCloseForTest makes the next Close return err after it closed the DB
// (a close fault: the handle is gone whatever the error says). Not for
// production use.
func (bs *Store) FailNextCloseForTest(err error) { bs.failNextClose.Store(&err) }

// FailNextChangeLogPersistForTest makes the next close's write of the
// in-memory change log fail with err.
func (bs *Store) FailNextChangeLogPersistForTest(err error) { bs.failNextPersist.Store(&err) }

// FailNextDurableSyncForTest makes the next WAL fsync of DurableFlush fail with
// err (the written rows stay marked unsynced). Not for production use.
func (bs *Store) FailNextDurableSyncForTest(err error) { bs.failNextSync.Store(&err) }

// SetMoveTestHookForTest installs moveTestHook (see the Store field): fn runs
// inside every with-history door between the two halves of publishing the
// move. Exported solely for tests; not for production use.
func (bs *Store) SetMoveTestHookForTest(fn func()) { bs.moveTestHook = fn }

// SetAsOfAfterCurrentTestHookForTest installs asOfAfterCurrentTestHook (see
// the Store field). Exported solely for tests; not for production use.
func (bs *Store) SetAsOfAfterCurrentTestHookForTest(fn func()) { bs.asOfAfterCurrentTestHook = fn }

// SetHistoryScanTestHookForTest installs historyScanTestHook (see the Store
// field): fn runs between a history read's overlay capture and its Badger
// read. Exported solely for tests; not for production use.
func (bs *Store) SetHistoryScanTestHookForTest(fn func()) { bs.historyScanTestHook = fn }

// SetFlushClearedTestHookForTest installs flushClearedTestHook (see the Store
// field): fn runs inside flush right after the committed rows left the
// overlay. Exported solely for tests; not for production use.
func (bs *Store) SetFlushClearedTestHookForTest(fn func()) { bs.flushClearedTestHook = fn }

// ReadTxnsTotalForTest reports the badger read transactions the read paths of
// every store in this process have opened. Not for
// production use.
func ReadTxnsTotalForTest() int64 { return readTxnsTotal.Load() }

// OpenReadTxnsForTest reports the snapshot read transactions open in this
// process right now. Not for production use.
func OpenReadTxnsForTest() int64 { return openReadTxns.Load() }

// SetMaxReadableStoreFormatVersionForTest makes this process read store
// markers up to v only, playing an older release's open,
// and returns the function that restores the cap. Not concurrency-safe: call
// it from a test that runs alone. Not for production use.
func SetMaxReadableStoreFormatVersionForTest(v uint16) (restore func()) {
	prev := maxReadableStoreFormatVersion
	maxReadableStoreFormatVersion = v
	return func() { maxReadableStoreFormatVersion = prev }
}

// NodeRowDecodesForTest returns how many node rows the point and scan reads
// read from badger (ELEMPROBE).
func (bs *Store) NodeRowDecodesForTest() int64 { return bs.nodeRowDecodes.Load() }

// RelRowDecodesForTest returns how many relationship rows the point and scan
// reads read from badger (RH list R2).
func (bs *Store) RelRowDecodesForTest() int64 { return bs.relRowDecodes.Load() }

// HistoryMetaDecodesForTest returns how many history rows were decoded to their
// temporal skeleton (a counter the read meter does not keep).
func (bs *Store) HistoryMetaDecodesForTest() int64 { return bs.historyMetaDecodes.Load() }

// HistoryRowDecodesForTest returns how many history rows (node and
// relationship versions) were decoded in full (a counter the read meter does
// not keep).
func (bs *Store) HistoryRowDecodesForTest() int64 { return bs.historyRowDecodes.Load() }

// HistoryRowCopiesForTest returns how many committed history rows a read
// snapshot copied out of Badger for a whole-chain read (a counter the read
// meter does not keep).
func (bs *Store) HistoryRowCopiesForTest() int64 { return bs.historyRowCopies.Load() }

// ValidEndRowDecodesForTest returns how many rows the valid-end index's bulk
// read decoded (a counter the read meter does not keep).
func (bs *Store) ValidEndRowDecodesForTest() int64 { return bs.validEndRowDecodes.Load() }

// ValidEndIteratorStepsForTest counts forward key steps during valid-end reads.
func (bs *Store) ValidEndIteratorStepsForTest() int64 { return bs.validEndIteratorSteps.Load() }

// ValidEndAttribLookupsForTest returns how many attribution lookups the
// valid-end index's first calls made on this store (validEndRowsBulk's walk of
// the former sets and the entities read). Not for production use.
func (bs *Store) ValidEndAttribLookupsForTest() int64 { return bs.validEndAttribLookups.Load() }

// PropertyDiskLookupsForTest returns how many equality lookups the on-disk
// property index answered in this process (UNIQUELOOK). Not for production use.
func PropertyDiskLookupsForTest() int64 { return propertyDiskLookups.Load() }

// FailNextUniqueOwnerClaimForTest fails the next PutUniqueOwner with err,
// once (UNIQUELOOK). Not for production use.
func (bs *Store) FailNextUniqueOwnerClaimForTest(err error) {
	bs.owner.claimMu.Lock()
	bs.owner.failNextClaim = err
	bs.owner.claimMu.Unlock()
}

// LabelMapStateForTest reports whether this open left the label maps to be
// built per label on first use (Config.TransientRead on a read-only open with a
// trusted image) and how many label maps are in RAM now: the open's own, or the
// lazy ones built so far (an empty label's counts). Not for production use.
func (bs *Store) LabelMapStateForTest() (lazy bool, inRAM int) {
	bs.idxMu.RLock()
	defer bs.idxMu.RUnlock()
	if bs.labelLazy {
		bs.lazyLabelMu.Lock()
		defer bs.lazyLabelMu.Unlock()
		return true, len(bs.lazyLabelSets)
	}
	return false, len(bs.labelIdx)
}

// LabelMapBuildsForTest is how many label maps a lazy open (Config.TransientRead)
// has read from their keys so far; a label asked twice counts once. Not for
// production use.
func (bs *Store) LabelMapBuildsForTest() int64 { return bs.lazyLabelBuilds.Load() }

// LabelKeysWalkedForTest is how many label keys the lazy label maps' walks
// visited (a counter the read meter does not keep).
func (bs *Store) LabelKeysWalkedForTest() int64 { return bs.lazyLabelKeysWalked.Load() }

// IDSetsEncodedForTest reports whether this open kept the live node set and the
// live rel set in their encoded form (Config.TransientRead on a read-only open
// with a trusted image) and how many rel-type sets it did; an empty set is never
// encoded. Not for production use.
func (bs *Store) IDSetsEncodedForTest() (nodes, rels bool, relTypes int) {
	bs.idxMu.RLock()
	defer bs.idxMu.RUnlock()
	for _, set := range bs.typeIdx {
		if set.Encoded() {
			relTypes++
		}
	}
	return bs.nodeIDs.Encoded(), bs.relIDs.Encoded(), relTypes
}

// RevTablesMadeForTest reports whether the node and the rel revision tables
// (128 KB each) are made. A transient read-only open (Config.TransientRead)
// leaves them unmade until a write bumps a stripe. Not for production use.
func (bs *Store) RevTablesMadeForTest() (nodes, rels bool) {
	bs.idxMu.RLock()
	defer bs.idxMu.RUnlock()
	return bs.nodeRevs.stripes != nil, bs.relRevs.stripes != nil
}

// openHook, tests only, sees the directory and mode of every badger open
// (New, just before OpenDB): a count of shard opens no caller keeps.
var openHook atomic.Pointer[func(dir string, readOnly bool)]

// SetOpenHookForTest installs fn on every badger open in this process (nil
// removes it) and returns the function that restores the previous hook. fn
// runs on the opening goroutine; filter by directory in a test that shares
// the process. Not for production use.
func SetOpenHookForTest(fn func(dir string, readOnly bool)) (restore func()) {
	var next *func(string, bool)
	if fn != nil {
		next = &fn
	}
	prev := openHook.Swap(next)
	return func() { openHook.Store(prev) }
}

// SuppressCloseImageForTest makes Close write no open image, as when the
// open's index-key repair failed: the directory closes without a close header
// at its newest version. Not for production use.
func (bs *Store) SuppressCloseImageForTest() { bs.openImageSuppressed.Store(true) }

// SetNodeHashCapForTest lowers the node hash cache's cap (nodeHashLimit); 0
// restores nodeHashCacheCap. Exported for the memory account's tests.
func (bs *Store) SetNodeHashCapForTest(n int) {
	bs.idxMu.Lock()
	bs.nodeHashCap = n
	bs.idxMu.Unlock()
}

// SetAdjByStartSeekHookForTest calls fn at each seek of a gather of the
// entries ordered by valid start; it returns the restore. Not for parallel tests.
func SetAdjByStartSeekHookForTest(fn func()) (restore func()) {
	prev := adjByStartIterOptsTestHook
	adjByStartIterOptsTestHook = func(badgerv4.IteratorOptions) { fn() }
	return func() { adjByStartIterOptsTestHook = prev }
}

// TypeIndexEntriesForTest is the number of relationship IDs the RAM type
// index holds: its sets and the scans' kept member lists. Not for production
// use.
func (bs *Store) TypeIndexEntriesForTest() int {
	bs.idxMu.RLock()
	defer bs.idxMu.RUnlock()
	n := bs.typeOrder.Held()
	for _, set := range bs.typeIdx {
		n += set.Len()
	}
	return n
}
