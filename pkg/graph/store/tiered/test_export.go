package tiered

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"

	snowflake "github.com/bds421/rho-snowflake-2026"
	indexpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/index"
	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
	"github.com/dgraph-io/badger/v4/options"
)

// This file exposes a curated set of unexported Store and EventShard
// internals so tests in pkg/graph can keep poking at them after the
// restructure. Production code must not call these helpers — they exist
// solely to keep the moves-only restructure reviewable without rewriting
// dozens of integration tests.

// --- Store field accessors ---

// SetDayEntryFaultForTest makes the write of day entries return fn's error
// (nil fn: none). Set it before the writes it fails.
func (ts *Store) SetDayEntryFaultForTest(fn func() error) { ts.dayEntryFault = fn }

// SetDaySeekHookForTest calls fn at each seek of a node's day entries in the
// global index (nil fn: none).
func (ts *Store) SetDaySeekHookForTest(fn func()) { ts.daySeekHook = fn }

// RefShardForTest returns the reference shard's BadgerStore.
func (ts *Store) RefShardForTest() *BadgerStore { return ts.refShard }

// SetTypeScanHookForTest installs fn as the whole-label/type/history scan
// observer (nil removes it). Set it before the reads it observes.
func (ts *Store) SetTypeScanHookForTest(fn func(door string)) { ts.typeScanHook = fn }

// SetAsOfAfterCurrentTestHookForTest installs fn on the reference and hot
// shards, between NodeAsOfWalk's current-row read and its history scan.
func (ts *Store) SetAsOfAfterCurrentTestHookForTest(fn func()) {
	ts.refShard.SetAsOfAfterCurrentTestHookForTest(fn)
	ts.hotShard.store.SetAsOfAfterCurrentTestHookForTest(fn)
}

// SetAsOfWalkGapHookForTest installs fn between NodeAsOfWalk's liveness check
// and its read of the shard.
func (ts *Store) SetAsOfWalkGapHookForTest(fn func()) { ts.asOfWalkGapHook = fn }

// SetFanoutRefReadHookForTest installs fn between a fan-out's reference shard
// read and the rest of its shards (refArchiveGapHook; nil removes it). Set it
// before the reads it observes.
func (ts *Store) SetFanoutRefReadHookForTest(fn func()) { ts.fanoutRefReadHook = fn }

// RefActiveReqsForTest returns the refcount on the reference shard.
func (ts *Store) RefActiveReqsForTest() *atomic.Int64 { return &ts.refActiveReqs }

// RefArchiveForTest returns the atomic pointer to the reference archive.
func (ts *Store) RefArchiveForTest() *atomic.Pointer[BadgerStore] { return &ts.refArchive }

// ArchiveActiveReqsForTest returns the refcount on the reference archive.
func (ts *Store) ArchiveActiveReqsForTest() *atomic.Int64 { return &ts.archiveActiveReqs }

// OpenColdShardsForTest is the count of cold shards holding a handle, which
// MaxOpenColdShards caps.
func (ts *Store) OpenColdShardsForTest() int64 { return ts.openColdShards.Load() }

// HotShardForTest returns the current hot event shard.
func (ts *Store) HotShardForTest() *EventShard { return ts.hotShard }

// EventShardsForTest returns the event-shard map. Caller must hold MuForTest.
func (ts *Store) EventShardsForTest() map[string]*EventShard { return ts.eventShards }

// EventShardNamesForTest returns the event shards' names, read under the store's lock.
func (ts *Store) EventShardNamesForTest() []string {
	ts.mu.RLock()
	defer ts.mu.RUnlock()
	names := make([]string, 0, len(ts.eventShards))
	for name := range ts.eventShards {
		names = append(names, name)
	}
	return names
}

// CatalogForTest returns the shard catalog.
func (ts *Store) CatalogForTest() *ShardCatalog { return ts.catalog }

// SavesForTest is the number of catalog saves attempted since the catalog was
// made (each a JSON rewrite and two fsyncs when it succeeds).
func (sc *ShardCatalog) SavesForTest() int64 { return sc.saves.Load() }

// ClosedForTest returns the closed flag (atomic.Bool).
func (ts *Store) ClosedForTest() *atomic.Bool { return &ts.closed }

// MuForTest returns the Store-level RW mutex.
func (ts *Store) MuForTest() *sync.RWMutex { return &ts.mu }

// CompressionForTest returns the configured compression algorithm.
func (ts *Store) CompressionForTest() options.CompressionType { return ts.compression }

// NoCompressionForTest reports whether every shard writes uncompressed tables.
func (ts *Store) NoCompressionForTest() bool { return ts.noCompression }

// ZSTDLevelForTest returns the configured ZSTD compression level.
func (ts *Store) ZSTDLevelForTest() int { return ts.zstdLevel }

// SetIdleTimeoutForTest overrides the idle-timeout for cold shards. Tests use
// this to drive closeIdleShards quickly.
func (ts *Store) SetIdleTimeoutForTest(d time.Duration) { ts.idleTimeout.Store(int64(d)) }

// TempIdxLabelsForTest returns the tracked temporal-index labels under lock.
// Returns a fresh copy.
func (ts *Store) TempIdxLabelsForTest() []uint16 {
	ts.tempIdxMu.Lock()
	defer ts.tempIdxMu.Unlock()
	out := make([]uint16, len(ts.tempIdxLabels))
	copy(out, ts.tempIdxLabels)
	return out
}

// HFBucketsForTest returns the tracked high-frequency index labels under lock.
// Returns a fresh copy.
func (ts *Store) HFBucketsForTest() map[uint16]time.Duration {
	ts.tempIdxMu.Lock()
	defer ts.tempIdxMu.Unlock()
	out := make(map[uint16]time.Duration, len(ts.hfIdxBuckets))
	for tok, bucket := range ts.hfIdxBuckets {
		out[tok] = bucket
	}
	return out
}

// HasArchiveShardForTest reports whether the catalog has an archive entry.
func (ts *Store) HasArchiveShardForTest() bool { return ts.hasArchiveShard() }

// EnsureRefArchiveForTest forces lazy-open of the reference archive.
func (ts *Store) EnsureRefArchiveForTest() error { return ts.ensureRefArchive() }

// CloseIdleShardsForTest invokes the closeIdleShards loop body once.
func (ts *Store) CloseIdleShardsForTest() { ts.closeIdleShards() }

// CheckRotationForTest invokes the rotation check.
func (ts *Store) CheckRotationForTest() error { return ts.checkRotation() }

// ResolveShardStoreForTest exposes resolveShardStore.
func (ts *Store) ResolveShardStoreForTest(name string) (*BadgerStore, func(), error) {
	return ts.resolveShardStore(name)
}

// ShardForNodeForTest exposes shardForNode (reference vs event routing).
func (ts *Store) ShardForNodeForTest(primaryLabel uint16) *BadgerStore {
	return ts.shardForNode(primaryLabel)
}

// ShardForNodeIDForTest exposes shardForNodeID (the unpinned variant).
func (ts *Store) ShardForNodeIDForTest(nid types.NodeID) (*BadgerStore, error) {
	return ts.shardForNodeID(nid)
}

// ShardForRelIDForTest resolves the shard for a rel ID (checked variant; handles checkin internally).
func (ts *Store) ShardForRelIDForTest(rid types.RelID) (*BadgerStore, error) {
	shard, checkin, err := ts.shardForRelIDChecked(rid)
	if err != nil {
		return nil, err
	}
	checkin()
	return shard, nil
}

// --- EventShard field accessors ---

// Name returns the event-shard name (e.g., "2026-W10").
func (es *EventShard) Name() string { return es.name }

// Path returns the on-disk relative path for the event-shard.
func (es *EventShard) Path() string { return es.path }

// Tier returns the shard's tier (hot, warm, cold).
func (es *EventShard) Tier() ShardTier { return es.currentTier() }

// SetTierForTest mutates the tier without rotating. Tests use this to
// simulate demote-to-cold without shipping bytes between shards.
func (es *EventShard) SetTierForTest(t ShardTier) { es.setTier(t) }

// ShardConfigForTest returns the badger config badgerCfg builds for shard name.
func (ts *Store) ShardConfigForTest(name string, readOnly bool) BadgerStoreConfig {
	return ts.badgerCfg(name, readOnly)
}

// ReadOnlyForTest reports whether the shard is marked read-only.
func (es *EventShard) ReadOnlyForTest() bool { return es.readOnly }

// Store returns the underlying BadgerStore (or nil for cold + closed shards).
func (es *EventShard) Store() *BadgerStore { return es.store }

// SetStoreForTest replaces the underlying store. Used by close-idle tests.
func (es *EventShard) SetStoreForTest(bs *BadgerStore) {
	es.store = bs
	if bs == nil {
		es.readTransientOpen = false
	}
	es.noteHandle()
}

// LockShardMuForTest / UnlockShardMuForTest expose the lazy-open mutex.
func (es *EventShard) LockShardMuForTest()   { es.shardMu.Lock() }
func (es *EventShard) UnlockShardMuForTest() { es.shardMu.Unlock() }

// CheckoutStoreForTest exposes the activeReqs-pinned checkout path.
func (es *EventShard) CheckoutStoreForTest(ts *Store) (*BadgerStore, error) {
	return es.checkoutStore(ts)
}

// CheckinStoreForTest decrements the activeReqs counter.
func (es *EventShard) CheckinStoreForTest() { es.checkinStore() }

// ActiveReqsForTest returns the activeReqs atomic counter.
func (es *EventShard) ActiveReqsForTest() *atomic.Int64 { return &es.activeReqs }

// SetLastAccessForTest mutates the lastAccess atomic counter (Unix ms).
func (es *EventShard) SetLastAccessForTest(t int64) { es.lastAccess.Store(t) }

// SetTimeEndForTest mutates the shard's window end. Tests use this to drive
// rotation paths without waiting for the actual ShardWindow to elapse.
func (es *EventShard) SetTimeEndForTest(t time.Time) { es.timeEnd = t }

// --- More Store field accessors ---

// ShardForRelIDCheckedForTest exposes the pinned rel-id router.
func (ts *Store) ShardForRelIDCheckedForTest(rid types.RelID) (*BadgerStore, func(), error) {
	return ts.shardForRelIDChecked(rid)
}

// ShardForNodeIDCheckedForTest exposes the pinned node-id router.
func (ts *Store) ShardForNodeIDCheckedForTest(nid types.NodeID) (*BadgerStore, func(), error) {
	return ts.shardForNodeIDChecked(nid)
}

// FindRelInAnyShardStoreForTest exposes the cross-shard rel probe.
func (ts *Store) FindRelInAnyShardStoreForTest(relID snowflake.ID, stores []NamedStore) *BadgerStore {
	return ts.findRelInAnyShardStore(relID, stores)
}

// AllShardStoresWithLazyOpenForTest exposes the shard-snapshot helper.
func (ts *Store) AllShardStoresWithLazyOpenForTest() ([]NamedStore, func(), error) {
	return ts.allShardStoresWithLazyOpen()
}

// ForEachHistoryShardForTest exposes the history-shard fan-out helper.
func (ts *Store) ForEachHistoryShardForTest(skip *BadgerStore, fn func(*BadgerStore) (bool, error)) error {
	return ts.forEachHistoryShard(skip, fn)
}

// NamedStore is the (name, store) pair returned by allShardStoresWithLazyOpen.
type NamedStore = namedStore

// StoreForTest returns the BadgerStore in the named-store pair.
func (ns NamedStore) StoreForTest() *BadgerStore { return ns.store }

// OntologyForTest returns the ontology mapping.
func (ts *Store) OntologyForTest() *OntologyMapping { return ts.ontology }

// HasIncomingEntryForTest exposes the package-private hasIncomingEntry helper
// (used by the repair tests).
func HasIncomingEntryForTest(store *BadgerStore, nodeID, relID snowflake.ID) bool {
	return hasIncomingEntry(store, nodeID, relID)
}

// VectorIndexOptionsForTest returns the engine/tuning options currently in
// effect for the Store-level vector index at (labelToken, propertyKey) — i.e.
// what CreateVectorIndexWithOptions actually applied — and whether the index
// exists. Exported so callers outside this package (core, io, cross-backend
// parity tests) can assert that a non-default VectorIndexOptions took effect
// without reaching into the unexported vectorIndexes map. Not for production use.
func (ts *Store) VectorIndexOptionsForTest(labelToken uint16, propertyKey string) (storecontract.VectorIndexOptions, bool) {
	ts.vectorIdxMu.RLock()
	defer ts.vectorIdxMu.RUnlock()
	vi, ok := ts.vectorIndexes[indexpkg.VectorIndexKey{LabelToken: labelToken, PropertyKey: propertyKey}]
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

// SetMoveFaultForTest makes MoveShard stop, as a crash would, when fault
// returns an error after a step ("gated", "copied", "renamed", "saved",
// "removed"); a fault that blocks holds the move there.
func (ts *Store) SetMoveFaultForTest(fault func(step string) error) { ts.setMoveFault(fault) }

// ClosingForTest reports whether Close has begun.
func (ts *Store) ClosingForTest() bool { return ts.closing.Load() }

// SweepHandlesForTest runs the handle sweep (handle_sweep.go) on the calling
// goroutine until it has nothing left it can do: passes, one settle step
// each, while steps run and shards are queued. A pass the sweep goroutine has
// in progress is waited for (passes do not overlap), so on return every shard
// that owed work when the call began was visited and every closed cold shard
// queued by then is settled (or held, gated or failed).
func (ts *Store) SweepHandlesForTest() {
	for ts.sweepHandles() {
	}
}

// SweepPassForTest runs one pass of the handle sweep on the calling goroutine
// and reports whether it ran a settle step with shards still queued.
func (ts *Store) SweepPassForTest() bool { return ts.sweepHandles() }

// HoldSettleStepsForTest holds the handle sweep's settle steps (the "settle"
// step hook) until SetSweepFaultForTest(nil): the shards queued for one stay
// queued and no step opens a shard. For a test that sets a closed cold shard's
// seal, mark or directory by hand, opens a shard's directory itself, or counts
// every open of the store.
func (ts *Store) HoldSettleStepsForTest() { ts.SetSweepFaultForTest(holdSettleSteps) }

var errSettleStepsHeld = errors.New("settle steps held by the test")

// holdSettleSteps is a handle sweep step hook that holds every settle step.
func holdSettleSteps(step string) error {
	if step == "settle" {
		return errSettleStepsHeld
	}
	return nil
}

// SetSweepFaultForTest installs fault as the handle sweep's step hook ("gated"
// once a swap holds the shard's gate, "closed" between a warm swap's close and
// its reopen, "abandoned" when the pins did not drain by the deadline, the
// gate still up, "reopen" just before the warm reopen, "unopened" once a swap
// that closed the handle gave up reopening it, the gate still up); a non-nil
// error ends the swap there (at "reopen" it stands for a failed open). At
// "settle", before a settle step starts on its shard (under the shard's lock),
// an error holds the step: the shard stays queued and the pass ends. At
// "build", inside a build step with its read-only handle open and the shard's
// gate up, before the walk, an error stands for a failed walk. "looked" runs
// after a pass looked at a queued shard and released its lock (its result is
// ignored). nil removes it.
func (ts *Store) SetSweepFaultForTest(fault func(step string) error) {
	if fault == nil {
		ts.sweep.fault.Store(nil)
		return
	}
	ts.sweep.fault.Store(&fault)
}

// SetDemoteHookForTest installs the rotation's demote hook (Store.demoteHook):
// fn runs for each shard a rotation demotes, its tier already cold, before the
// rotation counts its handle; the rotation holds ts.mu, not the shard's lock.
// nil removes it.
func (ts *Store) SetDemoteHookForTest(fn func(es *EventShard)) { ts.demoteHook = fn }

// SetSweepDrainTimeoutForTest sets how long a swap waits for its shard's
// pins before it gives up (the "abandoned" step); 0 restores the default.
func (ts *Store) SetSweepDrainTimeoutForTest(d time.Duration) { ts.sweep.drain.Store(int64(d)) }

// HandleSweepCountsForTest returns the warm handles the sweep reopened and the
// demoted handles it closed.
func (ts *Store) HandleSweepCountsForTest() (swaps, closes int64) {
	return ts.sweep.swaps.Load(), ts.sweep.closes.Load()
}

// SweepPassCountsForTest returns the handle sweep's passes finished and the
// shards those passes looked at, since New.
func (ts *Store) SweepPassCountsForTest() (passes, visited int64) {
	return ts.sweep.passes.Load(), ts.sweep.visited.Load()
}

// HotArenaForTest reports whether the shard's handle was opened as a hot one.
func (es *EventShard) HotArenaForTest() bool {
	es.shardMu.Lock()
	defer es.shardMu.Unlock()
	return es.hotArena
}

// StoreStateForTest returns the shard's handle and whether it is read-only,
// under shardMu.
func (es *EventShard) StoreStateForTest() (*BadgerStore, bool) {
	es.shardMu.Lock()
	defer es.shardMu.Unlock()
	return es.store, es.storeRO
}

// SetShardOpenHookForTest makes fn see the config of every shard open
// (newShardStore); nil removes it.
func (ts *Store) SetShardOpenHookForTest(fn func(BadgerStoreConfig)) {
	if fn == nil {
		ts.shardOpenHook.Store(nil)
		return
	}
	ts.shardOpenHook.Store(&fn)
}

// GrowNextForTest reports whether es's next writable open takes MemTableSize
// (EventShard.growNext, R3-3 the grow).
func (es *EventShard) GrowNextForTest() bool {
	es.shardMu.Lock()
	defer es.shardMu.Unlock()
	return es.growNext
}

// SetColdGrowBytesForTest lowers what a small cold handle commits before the
// handle sweep closes it for the grow (coldGrowBytes) on this store; 0
// restores the constant.
func (ts *Store) SetColdGrowBytesForTest(n int64) { ts.coldGrowBytesForTest.Store(n) }

// CountValidEndMergeCopiesForTest observes tiered union copies independently of
// the read meter. Tests using this process-wide observer run alone.
var validEndMergeCopies atomic.Pointer[atomic.Int64]

func CountValidEndMergeCopiesForTest() (copied func() int64, stop func()) {
	c := new(atomic.Int64)
	validEndMergeCopies.Store(c)
	return c.Load, func() { validEndMergeCopies.Store(nil) }
}

// historyMetaCopies observes actual retained entries after copying, separately
// from admission. Tests installing this process-wide observer run alone.
type historyMetaCopyCounts struct {
	parts  atomic.Int64
	rows   atomic.Int64
	shards atomic.Int64
}

var historyMetaCopies atomic.Pointer[historyMetaCopyCounts]

// SealsForTest is the number of shard count seals since New.
func (ts *Store) SealsForTest() int64 { return ts.seals.Load() }

// SetNameGatheredHookForTest sets the hook a naming runs with its rows gathered (nil clears it).
func SetNameGatheredHookForTest(ts *Store, hook func()) { ts.nameGatheredHook = hook }

// SetUpgradeWaitHookForTest sets the hook a writable upgrade runs while it waits for the read-only handle's readers (nil clears it).
func SetUpgradeWaitHookForTest(ts *Store, hook func()) { ts.upgradeWaitHook = hook }
