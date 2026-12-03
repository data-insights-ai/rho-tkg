package badger

import (
	"encoding/binary"
	"fmt"
	"sort"

	snowflake "github.com/bds421/rho-snowflake-2026"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/storeutil"
	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
	badgerv4 "github.com/dgraph-io/badger/v4"
)

// This file implements the in-backend change-log (op-log): the write-side
// record producer (logChangeRaw / clearAndReanchorChangeLog), the restart LSN seed
// (seedLogLSN / maxChangeLogLSN), and the read side (the
// store.ChangeFeedCapability methods). Records are persisted by flush() in the
// same WriteBatch as the data; this file only buffers them and reads them back.

// changeFeedPageSize bounds how many records changeFeedPage materializes per
// Badger read transaction. ForEachChange pages through the log so the callback
// runs OUTSIDE the read transaction (it may re-enter Store methods) and peak
// memory stays bounded regardless of log length.
const changeFeedPageSize = 256

// ChangeLogSeqSource is an injectable store-global change-log LSN allocator. A
// standalone badger Store owns its LSN counter (logSeq); a sharded owner (the
// tiered store) injects ONE allocator via Config.ChangeLogSeqSource so every
// shard draws change-log LSNs from a single monotonic sequence — the global
// commit order the merged feed depends on. nil (the default) keeps the
// self-owned counter, so standalone badger is byte-for-byte unchanged.
type ChangeLogSeqSource interface {
	// Next returns the next LSN. Called under the shard's wbMu, once per
	// buffered record, so within one shard buffer order == LSN order.
	Next() uint64
	// Observe folds a durable watermark the shard read at open (its LastLSNKey)
	// into the allocator's seed so the store-global sequence resumes strictly
	// above every shard's persisted max. Idempotent and monotonic (a lower
	// watermark never lowers the allocator).
	Observe(watermark uint64)
}

// nextLSN mints the next change-log LSN, drawing from the injected store-global
// allocator when one is present (tiered) or from the shard-local logSeq
// otherwise (standalone). Called only under wbMu, so the mint is serialized
// with record buffering.
func (bs *Store) nextLSN() uint64 {
	var lsn uint64
	if bs.logSeqSource != nil {
		lsn = bs.logSeqSource.Next()
	} else {
		lsn = bs.logSeq.Add(1)
	}
	bs.noteLogLSN(lsn)
	return lsn
}

// noteLogLSN raises the store's highest held LSN (ChangeLogHighLSN) to lsn.
func (bs *Store) noteLogLSN(lsn uint64) {
	for cur := bs.logHigh.Load(); lsn > cur && !bs.logHigh.CompareAndSwap(cur, lsn); cur = bs.logHigh.Load() {
	}
}

// logChangeRaw buffers one change-log record for the next flush, assigning it a
// monotonic LSN. It is a no-op when the change-log is disabled (zero overhead).
//
// The LSN is allocated and the record appended under wbMu in a single critical
// section, so the LSN order equals the buffer order — a total commit order.
// Callers MUST invoke logChangeRaw while holding idxMu.Lock (the door's mutation
// lock), so the record and the entity ops it describes are both buffered before
// any flush can snapshot them (flush snapshots under idxMu.RLock).
func (bs *Store) logChangeRaw(tag storecontract.ChangeTag, payload []byte) {
	if !bs.logEnabled.Load() {
		return
	}
	value := storepkg.EncodeChangeValue(tag, payload)
	bs.wbMu.Lock()
	lsn := bs.nextLSN()
	bs.appendLogLocked(lsn, value)
	bs.wbMu.Unlock()
}

// buildChangePayload msgpack-encodes a composite change-log body BEFORE the
// mutation enqueues its entity ops, so a (practically impossible) marshal error
// aborts the door without leaving an entity op without its record. Returns nil
// when the change-log is disabled — the matching logChangeRaw is then a no-op.
// Put-style records pass the already-marshaled entity wire bytes straight to
// logChangeRaw and never need this.
func (bs *Store) buildChangePayload(body any) ([]byte, error) {
	if !bs.logEnabled.Load() {
		return nil, nil
	}
	payload, err := storepkg.MarshalChangeBody(body)
	if err == nil {
		err = bs.checkChangePayload(payload)
	}
	return payload, err
}

// historyVersionNodePayload builds a ChangeNodeHistoryVersion body for an
// explicit-version history write (PutNodeVersion). nil when the log is disabled.
// buildNodePutPayload / buildRelPutPayload marshal a ChangeNodePut/ChangeRelPut
// body (untokenized wire + WithHistory bit) for the new current state. nil
// payload when the log is disabled — the matching logChangeRaw call is then a
// no-op. Every node/rel-put door calls these BEFORE bs.idxMu.Lock() and before
// any mutation (mirroring buildChangePayload / DeleteNode), so a marshal error
// aborts the door with nothing mutated and no op enqueued.
// The door then emits the pre-built payload via bs.logChangeRaw
// UNDER idxMu.Lock, atomically with the entity ops it describes.
func (bs *Store) buildNodePutPayload(n *types.Node, withHistory bool) ([]byte, error) {
	if !bs.logEnabled.Load() {
		return nil, nil
	}
	payload, err := storepkg.NodePutPayload(n, withHistory)
	if err != nil {
		return nil, fmt.Errorf("graph: encode change-log: %w", err)
	}
	return payload, bs.checkChangePayload(payload)
}

func (bs *Store) buildRelPutPayload(r *types.Relationship, withHistory bool) ([]byte, error) {
	if !bs.logEnabled.Load() {
		return nil, nil
	}
	payload, err := storepkg.RelPutPayload(r, withHistory)
	if err != nil {
		return nil, fmt.Errorf("graph: encode change-log: %w", err)
	}
	return payload, bs.checkChangePayload(payload)
}

// relPutTag chooses the ChangeForeignIncoming tag for a cross-machine incoming
// half-edge stub (ADR-0010 Model A) so a replica routes apply by the END-node
// slot, else the ordinary ChangeRelPut. Pure — safe to call before the lock.
func relPutTag(foreignIncoming bool) storecontract.ChangeTag {
	if foreignIncoming {
		return storecontract.ChangeForeignIncoming
	}
	return storecontract.ChangeRelPut
}

func (bs *Store) historyVersionNodePayload(version uint32, n *types.Node) ([]byte, error) {
	if !bs.logEnabled.Load() {
		return nil, nil
	}
	return bs.checkedPayload(storepkg.NodeHistoryVersionPayload(version, n))
}

// historyVersionRelPayload is the relationship counterpart of historyVersionNodePayload.
func (bs *Store) historyVersionRelPayload(version uint32, r *types.Relationship) ([]byte, error) {
	if !bs.logEnabled.Load() {
		return nil, nil
	}
	return bs.checkedPayload(storepkg.RelHistoryVersionPayload(version, r))
}

// nodeDeleteWithHistoryPayload builds a with-history ChangeNodeDelete body: the
// node tombstone, every connected-relationship tombstone, and the cascaded rel
// IDs. nil when the log is disabled.
func (bs *Store) nodeDeleteWithHistoryPayload(id snowflake.ID, nodeTombstone *types.Node, relTombstones []RelTombstone) ([]byte, error) {
	if !bs.logEnabled.Load() {
		return nil, nil
	}
	return bs.checkedPayload(storepkg.NodeDeleteWithHistoryPayload(id, nodeTombstone, relTombstones))
}

// logCascadeNodeDelete is logCascadeNodeDelete's token-aware sibling —
// see logChangeRoutedRaw's routing rule.
func (bs *Store) logCascadeNodeDelete(id snowflake.ID, deleted []RelDeleteInfo) error {
	if !bs.logEnabled.Load() {
		return nil
	}
	body := storepkg.NodeDeleteBody{ID: int64(id)}
	for _, d := range deleted {
		body.CascadedRelIDs = append(body.CascadedRelIDs, int64(d.ID))
	}
	// Sort ascending so the record is DETERMINISTIC: `deleted` is built by
	// ranging a Go map (randomized iteration order), so without this the same
	// cascade emits different durable bytes run-to-run and diverges from the
	// memory backend, which also sorts. CascadedRelIDs is defined as the rel rows
	// actually removed by the cascade (orphan-only adjacency entries are purged
	// separately and excluded), sorted ascending.
	sort.Slice(body.CascadedRelIDs, func(i, j int) bool { return body.CascadedRelIDs[i] < body.CascadedRelIDs[j] })
	payload, err := storepkg.MarshalChangeBody(body)
	if err != nil {
		return err
	}
	bs.logChangeRaw(storecontract.ChangeNodeDelete, payload)
	return nil
}

// relDeleteWithHistoryPayload builds a with-history ChangeRelDelete body.
func (bs *Store) relDeleteWithHistoryPayload(id snowflake.ID, tombstone *types.Relationship) ([]byte, error) {
	if !bs.logEnabled.Load() {
		return nil, nil
	}
	return bs.checkedPayload(storepkg.RelDeleteWithHistoryPayload(id, tombstone))
}

// clearAndReanchorChangeLog wipes the store while keeping the durable change-log
// watermark (LastLSNKey) continuously present, then re-anchors the log with a
// fresh ChangeClear record at a new (still strictly monotonic) LSN. Called from
// Clear() while holding idxMu.Lock and flushMu, so no concurrent writer/flush can
// race.
//
// Why not db.DropAll() + a separate marker write: DropAll wipes LastLSNKey too,
// so a crash AFTER DropAll commits but BEFORE the marker is flushed reopens the
// store with neither change-log records nor a watermark — seedLogLSN then reseeds
// the LSN allocator to 0, so post-Clear LSNs collide with a consumer's pre-Clear
// watermark, silently leaving the consumer stuck (it never sees LSNs <= its
// checkpoint). Here LastLSNKey is never dropped: the data/history/change-log
// keyspaces are dropped by prefix (meta left intact), then ONE atomic WriteBatch
// deletes the stale metadata keys (registries, counters, index defs, …) EXCEPT
// LastLSNKey and overwrites LastLSNKey with the new watermark alongside the
// marker. A crash at any point leaves LastLSNKey at its old (or new) value, never
// absent, so the allocator never moves backward.
func (bs *Store) clearAndReanchorChangeLog() error {
	// Step ordering is dictated by two durable invariants that must hold at EVERY
	// crash point: (a) LastLSNKey is never absent (watermark monotonicity), and
	// (b) the persisted entity counters never exceed the live rows — loadIndexes
	// treats persisted > liveRows as fatal data loss (reconcilePersistedCounter),
	// while persisted == 0 (absent) safely trusts the live rows. So the counter
	// keys MUST be removed BEFORE the data is dropped; if the order were reversed,
	// a crash between the data drop and the counter delete would leave the counter
	// claiming rows that no longer exist, and the store would refuse to reopen.

	// Steps 1-3: wipe data + all meta except LastLSNKey (shared with the
	// change-log-disabled Clear arm so BOTH preserve the watermark).
	if err := bs.clearDataPreservingLastLSN(); err != nil {
		return err
	}

	// 4. Write the fresh ChangeClear marker and overwrite LastLSNKey with the new
	//    (still strictly monotonic) watermark, atomically.
	lsn := bs.nextLSN()
	value := storepkg.EncodeChangeValue(storecontract.ChangeClear, nil)
	lsnBuf := make([]byte, 8)
	binary.BigEndian.PutUint64(lsnBuf, lsn)

	wb := bs.db.NewWriteBatch()
	defer wb.Cancel()
	if err := wb.SetEntry(badgerv4.NewEntry(storepkg.ChangeLogKey(lsn), value)); err != nil {
		return fmt.Errorf("graph: clear marker record: %w", err)
	}
	if err := wb.SetEntry(badgerv4.NewEntry(storepkg.LastLSNKey, lsnBuf)); err != nil {
		return fmt.Errorf("graph: clear marker watermark: %w", err)
	}
	if bs.dbClosed.Load() {
		wb.Cancel()
		return fmt.Errorf("graph: clear marker flush: %w", badgerv4.ErrDBClosed)
	}
	if err := wb.Flush(); err != nil {
		return fmt.Errorf("graph: clear marker flush: %w", err)
	}
	bs.memLog.mu.Lock()
	bs.memLog.clearLocked(lsn)
	bs.memLog.mu.Unlock()
	return clearStepFault(4)
}

// clearDataPreservingLastLSN wipes every data / index / history / change-log
// keyspace and all metadata EXCEPT LastLSNKey, which stays continuously durable.
// Every Clear wipes through it (DROPALL: never DropAll), so the LSN watermark is
// never absent across a Clear: a future change-log-enabled reopen reseeds the allocator FROM it,
// never from 0, so post-Clear LSNs cannot collide with a consumer's pre-Clear
// checkpoint. Called under idxMu.Lock + flushMu.
//
// Order (CLEARMETA): a crash after any step reopens the old store or an empty
// one, never rows without the metadata that interprets them: (1) the entity
// counters, (2) the data, (3) the rest of the metadata.
func (bs *Store) clearDataPreservingLastLSN() error {
	// Collect every metadata key except LastLSNKey, the by-start marker (the
	// store keeps the entries for good) and the change-log floor (a read below
	// it stays refused). Scanning (rather than a hard-coded list) also reaps
	// dynamically-set meta keys (registries, index defs, the replica watermark,
	// the id-slot lease, …).
	lastLSN, byStart, floor := string(storepkg.LastLSNKey), string(storepkg.AdjacencyByValidStartKey), string(storepkg.ChangeLogFloorKey)
	var metaKeys [][]byte
	if err := bs.view(func(txn *badgerv4.Txn) error {
		opts := badgerv4.DefaultIteratorOptions
		opts.PrefetchValues = false
		opts.Prefix = []byte{storepkg.KeyMeta}
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Rewind(); it.Valid(); it.Next() {
			k := it.Item().KeyCopy(nil)
			if string(k) == lastLSN || string(k) == byStart || string(k) == floor {
				continue
			}
			metaKeys = append(metaKeys, k)
		}
		return nil
	}); err != nil {
		return fmt.Errorf("graph: clear scan meta: %w", err)
	}
	if bs.dbClosed.Load() {
		return fmt.Errorf("graph: clear: %w", badgerv4.ErrDBClosed)
	}

	// 1. The entity counters, one commit. A crash here reopens the old store:
	//    absent counters make the open count the live rows
	//    (reconcilePersistedCounter), and the commit puts the store past the
	//    open-image header, so the old image is not trusted.
	if err := bs.update(func(txn *badgerv4.Txn) error {
		for _, k := range [][]byte{counterNodeCountKey, counterRelCountKey} {
			if err := txn.Delete(k); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return fmt.Errorf("graph: clear delete counters: %w", err)
	}
	if err := clearStepFault(1); err != nil {
		return err
	}

	// 2. Bulk-drop every data / index / history / change-log-record keyspace.
	//    KeyMeta (which holds LastLSNKey) is deliberately left intact. A crash
	//    here reopens an empty store with its old metadata: no row needs it,
	//    and new labels continue the old registries instead of reusing tokens.
	if err := bs.db.DropPrefix(
		[]byte{storepkg.KeyNode}, []byte{storepkg.KeyRel},
		[]byte{storepkg.KeyLabel}, []byte{storepkg.KeyRelType},
		[]byte{storepkg.KeyOut}, []byte{storepkg.KeyIn},
		[]byte{storepkg.KeyHistNode}, []byte{storepkg.KeyHistRel},
		[]byte{storepkg.KeyChangeLog}, []byte{storepkg.KeyExAdj},
		[]byte{storepkg.KeyFlushStage}, []byte{storepkg.KeyEntityIndex},
		[]byte{storepkg.KeyPropertyIndex}, []byte{storepkg.KeyTemporalIndex},
		[]byte{storepkg.KeyUniqueOwner},
		[]byte{storepkg.KeyHistoryAsOf},
		[]byte{storepkg.KeyOutByStart}, []byte{storepkg.KeyInByStart},
	); err != nil {
		return fmt.Errorf("graph: clear drop data: %w", err)
	}
	if err := clearStepFault(2); err != nil {
		return err
	}

	// 3. The rest of the metadata (registries, format marker, index
	//    definitions, …), now that no row needs it. Deleted before the data
	//    (before CLEARMETA), a crash left rows whose label, type and
	//    property-key tokens the emptied registries handed out again.
	if len(metaKeys) > 0 {
		wbMeta := bs.db.NewWriteBatch()
		defer wbMeta.Cancel()
		for _, k := range metaKeys {
			if err := wbMeta.Delete(k); err != nil {
				return fmt.Errorf("graph: clear delete meta: %w", err)
			}
		}
		if bs.dbClosed.Load() {
			wbMeta.Cancel()
			return fmt.Errorf("graph: clear delete meta: %w", badgerv4.ErrDBClosed)
		}
		if err := wbMeta.Flush(); err != nil {
			return fmt.Errorf("graph: clear delete meta: %w", err)
		}
	}
	return clearStepFault(3)
}

// clearStepFaultForTest (tests only) runs after each durable step of Clear
// (1: the entity counters deleted, 2: the data dropped, 3: the rest of the
// metadata deleted, 4: the change-log arm's re-anchor marker written); a test
// may stop the process there or fail Clear.
var clearStepFaultForTest func(step int) error

func clearStepFault(step int) error {
	if clearStepFaultForTest != nil {
		return clearStepFaultForTest(step)
	}
	return nil
}

// seedLogLSN reads the durable change-log watermark within the open-time
// transaction so the LSN allocator resumes strictly above every persisted
// record. LastLSNKey commits in the same WriteBatch as its records, so it is
// crash-consistent with the maximum KeyChangeLog key; the max-key scan is a
// defensive fallback for an absent marker (a fresh store has neither and
// seeds 0). A marker at or below the dropped floor leaves no record to scan.
func seedLogLSN(txn *badgerv4.Txn, floor uint64) (uint64, error) {
	item, err := txn.Get(storepkg.LastLSNKey)
	switch {
	case err == badgerv4.ErrKeyNotFound:
		return maxChangeLogLSN(txn), nil
	case err != nil:
		return 0, err
	}
	var marker uint64
	if e := item.Value(func(v []byte) error {
		if len(v) != 8 {
			return fmt.Errorf("graph: last_lsn value size %d, want 8", len(v))
		}
		marker = binary.BigEndian.Uint64(v)
		return nil
	}); e != nil {
		return 0, e
	}
	if marker <= floor {
		return marker, nil
	}
	if scanned := maxChangeLogLSN(txn); scanned > marker {
		marker = scanned
	}
	return marker, nil
}

// maxChangeLogLSN returns the highest LSN present in the KeyChangeLog keyspace,
// or 0 when it is empty. It seeks the upper bound of the prefix with a reverse
// iterator so it touches only the single largest key.
func maxChangeLogLSN(txn *badgerv4.Txn) uint64 {
	opts := badgerv4.DefaultIteratorOptions
	opts.PrefetchValues = false
	opts.Reverse = true
	prefix := storepkg.ChangeLogPrefix()
	opts.Prefix = prefix // dropped records' tombstones end the walk at the prefix
	it := txn.NewIterator(opts)
	defer it.Close()

	// Largest possible key in the prefix: prefix byte followed by 8 x 0xFF. The
	// reverse iterator lands on the greatest key <= seek, i.e. the max LSN.
	seek := append(storepkg.ChangeLogPrefix(), 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff)
	it.Seek(seek)
	if it.ValidForPrefix(prefix) {
		if lsn, ok := storepkg.ChangeLogLSNFromKey(it.Item().KeyCopy(nil)); ok {
			return lsn
		}
	}
	return 0
}

// readChangeLogFloor reads the durable change-log floor, 0 when nothing was
// dropped.
func readChangeLogFloor(txn *badgerv4.Txn) (uint64, error) {
	item, err := txn.Get(storepkg.ChangeLogFloorKey)
	if err == badgerv4.ErrKeyNotFound {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	var floor uint64
	err = item.Value(func(v []byte) error {
		if len(v) != 8 {
			return fmt.Errorf("graph: change-log floor value size %d, want 8: %w", len(v), storecontract.ErrCorruptWire)
		}
		floor = binary.BigEndian.Uint64(v)
		return nil
	})
	return floor, err
}

// LastCommittedLSN returns the highest durably-committed change-log LSN, or 0
// when the log is empty. It reads the durable watermark (committed records
// only) — a record buffered but not yet flushed is intentionally not counted.
// With the change log in memory it is the highest LSN the feed holds.
func (bs *Store) LastCommittedLSN() (uint64, error) {
	if err := bs.checkOpen(); err != nil {
		return 0, err
	}
	if bs.memLogOn {
		bs.memLog.mu.Lock()
		defer bs.memLog.mu.Unlock()
		return bs.memLog.committed, nil
	}
	var lsn uint64
	err := bs.view(func(txn *badgerv4.Txn) error {
		item, err := txn.Get(storepkg.LastLSNKey)
		if err == badgerv4.ErrKeyNotFound {
			return nil
		}
		if err != nil {
			return err
		}
		return item.Value(func(v []byte) error {
			if len(v) != 8 {
				return fmt.Errorf("graph: last_lsn value size %d, want 8", len(v))
			}
			lsn = binary.BigEndian.Uint64(v)
			return nil
		})
	})
	if err != nil {
		return 0, err
	}
	return lsn, nil
}

// ChangeLogHighLSN is the highest LSN of a change-log record the store holds,
// committed or buffered; 0 when it holds none.
func (bs *Store) ChangeLogHighLSN() (uint64, error) {
	if err := bs.checkOpen(); err != nil {
		return 0, err
	}
	return bs.logHigh.Load(), nil
}

// ChangeLogEnabled reports whether this store is recording mutations to its
// change-log (store.ChangeLogStatusCapability). False when opened without the
// change-log — the feed methods still work but return empty.
func (bs *Store) ChangeLogEnabled() bool {
	if bs == nil {
		return false
	}
	return bs.logEnabled.Load()
}

// DisableChangeLog turns OFF change-log record production at runtime. It exists
// for a sharded owner (the tiered store) that must fail the change-log closed
// AFTER opening a shard with it enabled — specifically when the store-global
// reseed watermark is unreadable and continuing to hand out LSNs would risk
// reuse (ADR-0005 §2.1-reseed Problem 1). Called only at open, before any
// concurrent mutation, so a plain flag flip under wbMu is race-free.
func (bs *Store) DisableChangeLog() {
	if bs == nil {
		return
	}
	bs.wbMu.Lock()
	bs.logEnabled.Store(false)
	bs.wbMu.Unlock()
}

// EnableChangeLog re-enables change-log record production at runtime after a
// DisableChangeLog fence has been cleared (tiered RecoverChangeLog). The shard
// must have been opened with the change-log configured (writable, non-ReadOnly);
// a shard opened without it stays off. Called only at recovery, before resuming
// mutations, so a plain flag flip under wbMu is race-free.
func (bs *Store) EnableChangeLog() {
	if bs == nil {
		return
	}
	bs.wbMu.Lock()
	bs.logEnabled.Store(bs.logConfigured)
	bs.wbMu.Unlock()
}

// EnableChangeLogWithSource (re)configures AND enables change-log record
// production on this store at runtime, wiring in seq (the LSN allocator) and
// onFlush (the post-flush watermark-persistence hook). Unlike EnableChangeLog
// — which only restores production on a shard that was already opened WITH
// the change-log configured, and stays a no-op otherwise ("a shard opened
// without it stays off") — this brings a shard that was opened WITHOUT any
// change-log wiring at all into full production. That gap is reachable for a
// sharded owner (tiered): a shard opened while the owner's allocator was
// poisoned never receives Config.ChangeLogSeqSource (the owner's badgerCfg
// gates it on the allocator's poisoned state at open time), so a later
// EnableChangeLog on that shard would be forever inert. Called only by the
// owner's recovery path (tiered RecoverChangeLog), before resuming mutations
// on that shard, so a plain field set under wbMu is race-free. No-op on a
// ReadOnly store (mirrors the constructor invariant: logConfigured is never
// true for a ReadOnly shard — it never mutates and never produces records).
func (bs *Store) EnableChangeLogWithSource(seq ChangeLogSeqSource, onFlush func() error) {
	if bs == nil || bs.readOnly {
		return
	}
	bs.wbMu.Lock()
	bs.logSeqSource = seq
	bs.onChangeLogFlush = onFlush
	bs.logConfigured = true
	bs.logEnabled.Store(true)
	bs.wbMu.Unlock()
}

// ChangeFeed returns up to limit committed records with LSN > afterLSN, in
// ascending LSN order. limit <= 0 returns all available records. Payloads are
// owned copies, safe to retain.
func (bs *Store) ChangeFeed(afterLSN uint64, limit int) ([]storecontract.ChangeRecord, error) {
	if err := bs.checkOpen(); err != nil {
		return nil, err
	}
	var out []storecontract.ChangeRecord
	err := bs.ForEachChange(afterLSN, func(rec storecontract.ChangeRecord) bool {
		payload := make([]byte, len(rec.Payload))
		copy(payload, rec.Payload)
		out = append(out, storecontract.ChangeRecord{LSN: rec.LSN, Tag: rec.Tag, Payload: payload})
		return limit <= 0 || len(out) < limit
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// ForEachChange streams committed records with LSN > afterLSN in ascending LSN
// order, invoking fn for each until fn returns false or the log is exhausted.
// fn is called OUTSIDE the Badger read transaction (records are paged), so it
// may re-enter Store methods; the ChangeRecord.Payload it receives is valid only
// for the duration of the call (copy it to retain).
func (bs *Store) ForEachChange(afterLSN uint64, fn func(storecontract.ChangeRecord) bool) error {
	if err := bs.checkOpen(); err != nil {
		return err
	}
	if fn == nil {
		return ErrInvalidStoreMutation
	}
	cursor := afterLSN
	for {
		recs, err := bs.changeFeedPage(cursor, changeFeedPageSize)
		if err != nil {
			return err
		}
		if len(recs) == 0 {
			return nil
		}
		for i := range recs {
			cursor = recs[i].LSN
			if !fn(recs[i]) {
				return nil
			}
		}
		if len(recs) < changeFeedPageSize {
			return nil
		}
	}
}

// changeFeedIterOptsTestHook (tests only) sees the iterator options of a
// change feed page.
var changeFeedIterOptsTestHook func(badgerv4.IteratorOptions)

// changeFeedPage reads up to limit committed records with LSN > afterLSN within
// one Badger read transaction, copying each value so the records outlive the
// transaction. A corrupt or hostile record value fails closed with
// store.ErrCorruptWire via SplitChangeValue. An afterLSN below the floor the
// same transaction reads fails with ErrChangesDropped.
func (bs *Store) changeFeedPage(afterLSN uint64, limit int) ([]storecontract.ChangeRecord, error) {
	if afterLSN == ^uint64(0) {
		return nil, nil // no LSN can exceed MaxUint64
	}
	if bs.memLogOn {
		return bs.memChangeFeedPage(afterLSN, limit)
	}
	return bs.diskChangeFeedPage(afterLSN, limit)
}

// diskChangeFeedPage reads up to limit records after afterLSN from badger. The
// floor is the higher of the one the transaction reads and the store's.
func (bs *Store) diskChangeFeedPage(afterLSN uint64, limit int) ([]storecontract.ChangeRecord, error) {
	recs := make([]storecontract.ChangeRecord, 0, limit)
	err := bs.view(func(txn *badgerv4.Txn) error {
		floor, err := readChangeLogFloor(txn)
		if err != nil {
			return err
		}
		floor = max(floor, bs.logFloor.Load())
		if afterLSN < floor {
			return fmt.Errorf("graph: change feed after LSN %d: %w through LSN %d", afterLSN, storecontract.ErrChangesDropped, floor)
		}
		opts := badgerv4.DefaultIteratorOptions
		opts.PrefetchValues = false // values are inline: no goroutine per row (PREFETCH)
		prefix := storepkg.ChangeLogPrefix()
		opts.Prefix = prefix // merges only the change log's tables (docs/badger.md section 7 rule 4)
		if changeFeedIterOptsTestHook != nil {
			changeFeedIterOptsTestHook(opts)
		}
		it := txn.NewIterator(opts)
		defer it.Close()

		start := storepkg.ChangeLogKey(afterLSN + 1) // exclusive of afterLSN
		for it.Seek(start); it.ValidForPrefix(prefix); it.Next() {
			item := it.Item()
			lsn, ok := storepkg.ChangeLogLSNFromKey(item.KeyCopy(nil))
			if !ok {
				continue
			}
			val, err := item.ValueCopy(nil)
			if err != nil {
				return err
			}
			tag, payload, err := storepkg.SplitChangeValue(val)
			if err != nil {
				return err // ErrCorruptWire — a corrupt record fails the read closed
			}
			recs = append(recs, storecontract.ChangeRecord{LSN: lsn, Tag: tag, Payload: payload})
			if limit > 0 && len(recs) >= limit {
				return nil
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return recs, nil
}

// appendOpsLogged buffers ops and their change-log record in one wbMu section, so a flush
// snapshot holds both or neither; for doors that do not hold idxMu.Lock across the enqueue.
func (bs *Store) appendOpsLogged(tag storecontract.ChangeTag, payload []byte, ops ...writeOp) {
	bs.appendOpsLoggedRaising(0, tag, payload, ops...)
}

// appendOpsLoggedRaising is appendOpsLogged raising the
// store-level format marker to marker (0: none) in the same wbMu section that
// appends ops (raiseFormatMarkerPendingLocked).
func (bs *Store) appendOpsLoggedRaising(marker uint16, tag storecontract.ChangeTag, payload []byte, ops ...writeOp) {
	bs.wbMu.Lock()
	ops = bs.noteValidEndPruneLocked(ops)
	for _, op := range ops {
		bs.putPendingLocked(op)
		bs.noteHistoryKey(op)
		bs.noteValidEndOp(op)
		bs.noteRelValidOp(op)
	}
	bs.raiseFormatMarkerPendingLocked(marker)
	if !bs.logEnabled.Load() {
		bs.wbMu.Unlock()
		return
	}
	value := storepkg.EncodeChangeValue(tag, payload)
	lsn := bs.nextLSN()
	bs.appendLogLocked(lsn, value)
	bs.wbMu.Unlock()
}
