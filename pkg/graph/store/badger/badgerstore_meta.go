// Package badgerstore provides Store — the persistent Store
// implementation backed by Badger v4. Used as a backend by pkg/graph
// directly and as a shard implementation inside internal/tieredstore.
package badger

import (
	"encoding/binary"
	"fmt"
	"sync/atomic"

	registrypkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/registry"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/storeutil"
	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
	badgerv4 "github.com/dgraph-io/badger/v4"
	"github.com/vmihailenco/msgpack/v5"
)

// getCounter reads a big-endian int64 counter from the given key within txn.
// Returns 0 if the key does not exist.
func getCounter(txn *badgerv4.Txn, key []byte) (int64, error) {
	item, err := txn.Get(key)
	if err == badgerv4.ErrKeyNotFound {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	var val int64
	err = item.Value(func(v []byte) error {
		if len(v) != 8 {
			return fmt.Errorf("graph: counter value size %d, want 8", len(v))
		}
		val = int64(binary.BigEndian.Uint64(v)) // #nosec G115 — inverse of counter encoding
		if val < 0 {
			return fmt.Errorf("%w: counter value must be non-negative, got %d", ErrInvalidStoreMutation, val)
		}
		return nil
	})
	return val, err
}

// NodeCount returns the number of stored nodes. O(1).
func (bs *Store) NodeCount() (int, error) {
	if err := bs.checkOpen(); err != nil {
		return 0, err
	}
	return int(bs.nodeCount.Load()), nil // #nosec G115 — count is always non-negative and within int range
}

// RelationshipCount returns the number of stored relationships. O(1).
func (bs *Store) RelationshipCount() (int, error) {
	if err := bs.checkOpen(); err != nil {
		return 0, err
	}
	return int(bs.relCount.Load()), nil // #nosec G115 — count is always non-negative and within int range
}

// NodeCountByLabel returns the number of nodes with the given label token. O(1).
func (bs *Store) NodeCountByLabel(token uint16) (int, error) {
	if err := bs.checkOpen(); err != nil {
		return 0, err
	}
	if err := storecontract.ValidateLabelToken(token); err != nil {
		return 0, err
	}
	if v, ok := bs.labelCounts.Load(token); ok {
		return int(v.(*atomic.Int64).Load()), nil // #nosec G115 — count is always non-negative and within int range
	}
	return 0, nil
}

// RelCountByType returns the number of relationships with the given type token. O(1).
func (bs *Store) RelCountByType(token uint16) (int, error) {
	if err := bs.checkOpen(); err != nil {
		return 0, err
	}
	if err := storecontract.ValidateRelTypeToken(token); err != nil {
		return 0, err
	}
	if v, ok := bs.typeCounts.Load(token); ok {
		return int(v.(*atomic.Int64).Load()), nil // #nosec G115 — count is always non-negative and within int range
	}
	return 0, nil
}

// getOrCreateLabelCounter returns the atomic counter for the given label token,
// creating it if it doesn't exist.
func (bs *Store) getOrCreateLabelCounter(token uint16) *atomic.Int64 {
	if v, ok := bs.labelCounts.Load(token); ok {
		return v.(*atomic.Int64)
	}
	v, _ := bs.labelCounts.LoadOrStore(token, &atomic.Int64{})
	return v.(*atomic.Int64)
}

// getOrCreateTypeCounter returns the atomic counter for the given reltype token,
// creating it if it doesn't exist.
func (bs *Store) getOrCreateTypeCounter(token uint16) *atomic.Int64 {
	if v, ok := bs.typeCounts.Load(token); ok {
		return v.(*atomic.Int64)
	}
	v, _ := bs.typeCounts.LoadOrStore(token, &atomic.Int64{})
	return v.(*atomic.Int64)
}

// NodeCacheHits returns the total number of node cache hits since store creation.
// Implements StoreStats. Both indexpkg.CacheHit and indexpkg.CacheDeleted (tombstone) results count
// as hits, because both avoid a Badger read.
func (bs *Store) NodeCacheHits() int64 {
	if bs == nil || bs.nodeCache == nil || bs.isClosingOrClosed() {
		return 0
	}
	return bs.nodeCache.Hits()
}

// NodeCacheMisses returns the total number of node cache misses since store creation.
// Implements StoreStats.
func (bs *Store) NodeCacheMisses() int64 {
	if bs == nil || bs.nodeCache == nil || bs.isClosingOrClosed() {
		return 0
	}
	return bs.nodeCache.Misses()
}

// RelCacheHits returns the total number of relationship cache hits since store creation.
// Implements StoreStats.
func (bs *Store) RelCacheHits() int64 {
	if bs == nil || bs.relCache == nil || bs.isClosingOrClosed() {
		return 0
	}
	return bs.relCache.Hits()
}

// RelCacheMisses returns the total number of relationship cache misses since store creation.
// Implements StoreStats.
func (bs *Store) RelCacheMisses() int64 {
	if bs == nil || bs.relCache == nil || bs.isClosingOrClosed() {
		return 0
	}
	return bs.relCache.Misses()
}

// EntityCacheUsage returns the node and relationship caches' entries and
// estimated bytes, clean and dirty apart (CACHESTATS). It walks both caches,
// O(entries), under the index read lock (Clear replaces the caches).
func (bs *Store) EntityCacheUsage() (nodes, rels storecontract.EntityCacheUsage) {
	bs.idxMu.RLock()
	defer bs.idxMu.RUnlock()
	return storecontract.EntityCacheUsage(bs.nodeCache.Usage(func(n *types.Node) int64 { return int64(n.ApproxHeapBytes()) })),
		storecontract.EntityCacheUsage(bs.relCache.Usage(func(r *types.Relationship) int64 { return int64(r.ApproxHeapBytes()) }))
}

// SaveRegistries persists both the label and relationship-type registries
// atomically in a single Badger transaction. Either both writes commit or
// neither does — callers do not need to reason about a partially-applied
// registry on crash. This mirrors the contract of TieredStore.SaveRegistries
// so that lifecycle code can persist registries through a single uniform
// interface regardless of the underlying Store implementation.
func (bs *Store) SaveRegistries(labelReg *registrypkg.LabelRegistry, relTypeReg *registrypkg.RelTypeRegistry) error {
	if err := bs.checkWritable(); err != nil {
		return err
	}
	if labelReg == nil {
		return errNilLabelRegistry()
	}
	if relTypeReg == nil {
		return errNilRelTypeRegistry()
	}
	labelNames := labelReg.ExportNames()
	labelData, err := msgpack.Marshal(labelNames)
	if err != nil {
		return fmt.Errorf("graph: marshal label registry: %w", err)
	}
	relTypeNames := relTypeReg.ExportNames()
	relTypeData, err := msgpack.Marshal(relTypeNames)
	if err != nil {
		return fmt.Errorf("graph: marshal reltype registry: %w", err)
	}
	return bs.update(func(txn *badgerv4.Txn) error {
		if err := txn.Set(storepkg.MetaKey("label_tokens"), labelData); err != nil {
			return err
		}
		return txn.Set(storepkg.MetaKey("reltype_tokens"), relTypeData)
	})
}

// SaveLabelRegistry persists the label registry to the Badger store.
func (bs *Store) SaveLabelRegistry(reg *registrypkg.LabelRegistry) error {
	if err := bs.checkWritable(); err != nil {
		return err
	}
	if reg == nil {
		return errNilLabelRegistry()
	}
	names := reg.ExportNames()
	data, err := msgpack.Marshal(names)
	if err != nil {
		return fmt.Errorf("graph: marshal label registry: %w", err)
	}
	return bs.update(func(txn *badgerv4.Txn) error {
		return txn.Set(storepkg.MetaKey("label_tokens"), data)
	})
}

// LoadLabelRegistry loads the label registry from the Badger store.
// Returns false if no saved data exists (fresh database).
func (bs *Store) LoadLabelRegistry(reg *registrypkg.LabelRegistry) (bool, error) {
	if err := bs.checkOpen(); err != nil {
		return false, err
	}
	if reg == nil {
		return false, errNilLabelRegistry()
	}
	var names []string
	err := bs.view(func(txn *badgerv4.Txn) error {
		item, err := txn.Get(storepkg.MetaKey("label_tokens"))
		if err == badgerv4.ErrKeyNotFound {
			return nil
		}
		if err != nil {
			return err
		}
		return item.Value(func(val []byte) error {
			return storepkg.SafeUnmarshal(val, &names)
		})
	})
	if err != nil {
		return false, fmt.Errorf("graph: load label registry: %w", err)
	}
	if names == nil {
		return false, nil
	}
	return true, reg.ImportNames(names)
}

// SaveRelTypeRegistry persists the relationship type registry to the Badger store.
func (bs *Store) SaveRelTypeRegistry(reg *registrypkg.RelTypeRegistry) error {
	if err := bs.checkWritable(); err != nil {
		return err
	}
	if reg == nil {
		return errNilRelTypeRegistry()
	}
	names := reg.ExportNames()
	data, err := msgpack.Marshal(names)
	if err != nil {
		return fmt.Errorf("graph: marshal reltype registry: %w", err)
	}
	return bs.update(func(txn *badgerv4.Txn) error {
		return txn.Set(storepkg.MetaKey("reltype_tokens"), data)
	})
}

// LoadRelTypeRegistry loads the relationship type registry from the Badger store.
// Returns false if no saved data exists (fresh database).
func (bs *Store) LoadRelTypeRegistry(reg *registrypkg.RelTypeRegistry) (bool, error) {
	if err := bs.checkOpen(); err != nil {
		return false, err
	}
	if reg == nil {
		return false, errNilRelTypeRegistry()
	}
	var names []string
	err := bs.view(func(txn *badgerv4.Txn) error {
		item, err := txn.Get(storepkg.MetaKey("reltype_tokens"))
		if err == badgerv4.ErrKeyNotFound {
			return nil
		}
		if err != nil {
			return err
		}
		return item.Value(func(val []byte) error {
			return storepkg.SafeUnmarshal(val, &names)
		})
	})
	if err != nil {
		return false, fmt.Errorf("graph: load reltype registry: %w", err)
	}
	if names == nil {
		return false, nil
	}
	return true, reg.ImportNames(names)
}

// MetaGet returns the bytes stored under storepkg.MetaKey(key), or (nil, nil) if absent.
func (bs *Store) MetaGet(key string) ([]byte, error) {
	if err := bs.checkOpen(); err != nil {
		return nil, err
	}
	var out []byte
	err := bs.view(func(txn *badgerv4.Txn) error {
		item, err := txn.Get(storepkg.MetaKey(key))
		if err == badgerv4.ErrKeyNotFound {
			return nil
		}
		if err != nil {
			return err
		}
		return item.Value(func(val []byte) error {
			out = make([]byte, len(val))
			copy(out, val)
			return nil
		})
	})
	if err != nil {
		return nil, fmt.Errorf("graph: meta get %q: %w", key, err)
	}
	return out, nil
}

// MetaSet stores value under storepkg.MetaKey(key). This is a BLIND overwrite
// (last-writer-wins), NOT a read-modify-write primitive: the badger store runs
// with DetectConflicts=false (see New), so concurrent same-key writers do not
// error — they must be serialized above the store (registry keys are guarded by
// the core registry lock; other meta keys are written single-threaded).
// Change-log note: MetaSet does NOT emit a ChangeMeta record (tag reserved for
// Phase 1). It commits synchronously via its own transaction — distinct from the
// async pending/flush path that owns the LSN allocator and the LastLSNKey
// watermark — and reconciling a synchronous meta write with the buffered LSN
// sequence (without lowering the watermark or leaving a gap under a concurrent
// entity write) is designed alongside meta replication in Phase 1. A replica
// receives schema/migration markers via the base snapshot it bootstraps from.
func (bs *Store) MetaSet(key string, value []byte) error {
	if err := bs.checkWritable(); err != nil {
		return err
	}
	return bs.update(func(txn *badgerv4.Txn) error {
		return txn.Set(storepkg.MetaKey(key), value)
	})
}

// MetaSetDurable is MetaSet followed by db.Sync, as SavePropertyKeyRegistry
// does, unless SyncWrites already synced the write or the store is InMemory.
// For a meta entry that must not be lost while a row written after it (to
// another store) survives a power loss.
//
// What holds (METASYNC): a process crash never loses it (the write is in the
// WAL, in the OS page cache). A power loss does not either, unless badger
// rotated its memtable between the write and the Sync: db.Sync syncs only the
// active memtable's WAL and the value log (db.go:673-693), so a write left in
// a retired memtable is on disk only once that memtable's flush to L0
// completes (seconds later). With SyncWrites every write is synced as it
// commits and the gap does not exist.
func (bs *Store) MetaSetDurable(key string, value []byte) error {
	if err := bs.MetaSet(key, value); err != nil {
		return err
	}
	if !bs.syncWrites && !bs.inMemory {
		if err := bs.db.Sync(); err != nil {
			return fmt.Errorf("graph: sync meta %q: %w", key, err)
		}
		bs.metaSyncs.Add(1)
	}
	return nil
}

// MetaSetDurableRaising is MetaSetDurable that also raises the store-level
// format marker to marker (store.MetaFormatMarkerCapability) and
// replicates the entry: the entry, the marker raise (the one tracker,
// raiseFormatMarkerPendingLocked) and a ChangeMeta change-log record land in
// the pending batch in one wbMu section, and a durable flush then commits that
// batch with every write buffered before it (an InMemory store flushes). So
// the entry is never on disk before the rows written ahead of it on this
// store, and a replica applies it in LSN order. A marker at or below the
// store's keeps it.
func (bs *Store) MetaSetDurableRaising(key string, value []byte, marker uint16) error {
	return bs.metaSetDurableRaising(key, value, marker, true)
}

// MetaSetLocalDurableRaising is MetaSetDurableRaising for an entry about this store's own files,
// which a replica does not apply: it writes no change record.
func (bs *Store) MetaSetLocalDurableRaising(key string, value []byte, marker uint16) error {
	return bs.metaSetDurableRaising(key, value, marker, false)
}

func (bs *Store) metaSetDurableRaising(key string, value []byte, marker uint16, replicate bool) error {
	if err := bs.checkWritable(); err != nil {
		return err
	}
	if marker > maxReadableStoreFormatVersion {
		return fmt.Errorf("%w: format marker %d above the readable %d", storecontract.ErrInvalidStoreMutation, marker, maxReadableStoreFormatVersion)
	}
	// The entry and its record go to the write buffer: refuse what the flush
	// could not commit (ErrEntryTooLarge), as every buffered door does.
	if err := bs.checkEntryValue("meta value", len(value)); err != nil {
		return err
	}
	val := append([]byte(nil), value...)
	op := writeOp{opType: writeOpSet, key: storepkg.MetaKey(key), value: val}
	if replicate {
		payload, err := storepkg.MarshalChangeBody(storepkg.MetaBody{Key: key, Value: value})
		if err != nil {
			return fmt.Errorf("graph: meta %q change record: %w", key, err)
		}
		if bs.logEnabled.Load() {
			if err := bs.checkChangePayload(payload); err != nil {
				return err
			}
		}
		if err := bs.appendOpsLoggedRoutedRaising(marker, storecontract.ChangeMeta, payload, 0, op); err != nil {
			return err
		}
	} else {
		bs.appendOpsRaising(marker, op)
	}
	if bs.inMemory {
		return bs.Flush()
	}
	if err := bs.DurableFlush(); err != nil {
		return fmt.Errorf("graph: durable meta %q: %w", key, err)
	}
	bs.metaSyncs.Add(1)
	return nil
}

// ForEachMetaName calls fn with the name (MetaKey's argument) of every meta
// entry whose name starts with prefix, in key order. An error from fn stops
// the walk and is returned.
func (bs *Store) ForEachMetaName(prefix string, fn func(name string) error) error {
	if err := bs.checkOpen(); err != nil {
		return err
	}
	if fn == nil {
		return errNilIterationCallback()
	}
	return bs.view(func(txn *badgerv4.Txn) error {
		opts := badgerv4.DefaultIteratorOptions
		opts.PrefetchValues = false
		opts.Prefix = storepkg.MetaKey(prefix)
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Rewind(); it.Valid(); it.Next() {
			if err := fn(string(it.Item().Key()[1:])); err != nil {
				return err
			}
		}
		return nil
	})
}

// SavePropertyKeyRegistry persists the property-key registry to the Badger store.
func (bs *Store) SavePropertyKeyRegistry(reg *registrypkg.PropertyKeyRegistry) error {
	if err := bs.checkWritable(); err != nil {
		return err
	}
	if reg == nil {
		return fmt.Errorf("graph: nil property-key registry")
	}
	names := reg.ExportNames()
	data, err := msgpack.Marshal(names)
	if err != nil {
		return fmt.Errorf("graph: marshal property-key registry: %w", err)
	}
	if err := bs.update(func(txn *badgerv4.Txn) error {
		return txn.Set(storepkg.MetaKey("property_keys"), data)
	}); err != nil {
		return fmt.Errorf("graph: persist property-key registry: %w", err)
	}
	// Write-ahead durability: the registry MUST reach stable storage before any
	// row that references its newly-assigned tokens. Entity rows are buffered
	// (bs.pending) and flushed asynchronously to a DIFFERENT Badger DB (the
	// event shard) under SyncWrites=false, so plain db.Update ordering is not
	// enough — without an fsync here a crash could leave a tokenized row durable
	// while its token is still in an unsynced refShard buffer, making the row
	// undecodable on reload (counter mismatch → fatal). New keys are rare
	// (bounded by the schema), so this fsync amortizes to near-zero.
	//
	// The Sync covers the active WAL only: a memtable rotation between the
	// write and the Sync leaves the registry in a retired memtable until its
	// flush to L0, a power-loss gap of seconds without SyncWrites (METASYNC;
	// MetaSetDurable).
	//
	// Skip when SyncWrites is on (db.Update already fsynced) or in InMemory mode
	// (no WAL — mt.wal is nil, so db.Sync would nil-panic, and there is nothing
	// to make durable).
	if !bs.syncWrites && !bs.inMemory {
		if err := bs.db.Sync(); err != nil {
			return fmt.Errorf("graph: sync property-key registry: %w", err)
		}
	}
	return nil
}

// LoadPropertyKeyRegistry loads the property-key registry from the Badger store.
// Returns false if no saved data exists (fresh database).
func (bs *Store) LoadPropertyKeyRegistry(reg *registrypkg.PropertyKeyRegistry) (bool, error) {
	if err := bs.checkOpen(); err != nil {
		return false, err
	}
	if reg == nil {
		return false, fmt.Errorf("graph: nil property-key registry")
	}
	var names []string
	err := bs.view(func(txn *badgerv4.Txn) error {
		item, err := txn.Get(storepkg.MetaKey("property_keys"))
		if err == badgerv4.ErrKeyNotFound {
			return nil
		}
		if err != nil {
			return err
		}
		return item.Value(func(val []byte) error {
			return storepkg.SafeUnmarshal(val, &names)
		})
	})
	if err != nil {
		return false, fmt.Errorf("graph: load property-key registry: %w", err)
	}
	if names == nil {
		return false, nil
	}
	return true, reg.ImportNames(names)
}

// readPropertyKeyRegistryFromMeta loads the persisted property-key registry
// directly from the meta KV. Called by New BEFORE loadIndexes so the index
// rebuild can resolve tokenized property keys. Returns nil if no registry
// has been persisted yet (fresh store).
func readPropertyKeyRegistryFromMeta(bs *Store) *registrypkg.PropertyKeyRegistry {
	reg := registrypkg.NewPropertyKeyRegistry()
	found, err := bs.LoadPropertyKeyRegistry(reg)
	if err != nil || !found {
		return nil
	}
	return reg
}

// HoldsNoRows reports whether the store holds no entity, history, index or
// change-log row, pending writes included: nothing but meta. A tiered fan-out
// skips a closed shard this answered true for. Meta sorts last, so the walk stops
// at the first key of any store that holds a row.
func (bs *Store) HoldsNoRows() (bool, error) {
	if err := bs.checkOpen(); err != nil {
		return false, err
	}
	pending := false
	bs.rangePending(func(k string, _ writeOp) {
		pending = pending || (len(k) > 0 && k[0] != storepkg.KeyMeta)
	})
	if pending {
		return false, nil
	}
	none := true
	err := bs.view(func(txn *badgerv4.Txn) error {
		opts := badgerv4.DefaultIteratorOptions
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		defer it.Close()
		it.Rewind()
		none = !it.Valid() || it.Item().Key()[0] == storepkg.KeyMeta
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("graph: shard row probe: %w", err)
	}
	return none, nil
}

// CountSnapshot returns every count this store maintains, in one read.
//
// It exists so a caller holding an open store can record what it contains
// before closing it, and answer counting questions afterwards without
// reopening. Every value here is an O(1) atomic or a small map, so taking all
// of them costs no more than taking one.
//
// The snapshot is only as current as the moment it is taken; it is the
// caller's responsibility to take it when no further writes can happen — for a
// tiered store, immediately before the shard is closed.
func (bs *Store) CountSnapshot() (nodes, rels int, byLabel, byRelType map[uint16]int, err error) {
	if err := bs.checkOpen(); err != nil {
		return 0, 0, nil, nil, err
	}
	nodes = int(bs.nodeCount.Load()) // #nosec G115 — non-negative, within int range
	rels = int(bs.relCount.Load())   // #nosec G115 — non-negative, within int range

	byLabel = make(map[uint16]int)
	bs.labelCounts.Range(func(k, v any) bool {
		token, ok := k.(uint16)
		if !ok {
			return true
		}
		counter, ok := v.(*atomic.Int64)
		if !ok {
			return true
		}
		byLabel[token] = int(counter.Load()) // #nosec G115 — non-negative, within int range
		return true
	})

	byRelType = make(map[uint16]int)
	bs.typeCounts.Range(func(k, v any) bool {
		token, ok := k.(uint16)
		if !ok {
			return true
		}
		counter, ok := v.(*atomic.Int64)
		if !ok {
			return true
		}
		byRelType[token] = int(counter.Load()) // #nosec G115 — non-negative, within int range
		return true
	})
	return nodes, rels, byLabel, byRelType, nil
}
