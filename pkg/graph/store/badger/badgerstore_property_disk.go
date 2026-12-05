// Package badgerstore provides Store — the persistent Store
// implementation backed by Badger v4. Used as a backend by pkg/graph
// directly and as a shard implementation inside internal/tieredstore.
package badger

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	snowflake "github.com/bds421/rho-snowflake-2026"
	indexpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/index"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/storeutil"
	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
	badgerv4 "github.com/dgraph-io/badger/v4"
)

// Disk-resident property-value index (opt-in via Config.PropertyIndexOnDisk).
//
// Mirrors the LabelIndexOnDisk / AdjacencyIndexOnDisk pattern (see
// badgerstore_label_disk.go): persisted keyspace + prefix/range iteration +
// a pending-write overlay that resolves set-vs-delete PER KEY, not a running
// aggregate. The one structural difference: the label and
// adjacency keyspaces have ALWAYS been written transactionally (since the
// format's inception), so enabling their on-disk mode needs no migration —
// but the 0x0A property-index keyspace is NEW as of this feature, so an
// existing directory that already has property-index DEFINITIONS (from
// CreatePropertyIndex) needs an explicit one-time backfill the first time
// PropertyIndexOnDisk is turned on. See commitPropertyIndexOnDiskBackfill
// (called from loadIndexesScan in badgerstore.go), guarded by
// storeutil.PropertyIndexOnDiskBuiltKey so it runs exactly once.
//
// On-disk key format and value-byte encoding: see
// internal/storeutil/property_index_key.go.
//
// Key design point the WRITE-PATH maintenance functions below all rely on:
// the on-disk key does NOT include the label token (unlike PropertyIndexKey,
// which is scoped to (LabelToken, PropertyKey) in RAM). A property key
// shared by two active index definitions on DIFFERENT labels therefore
// shares ONE physical row per (node, value) — written once, read by both
// definitions. Every reader (equality and range) already re-fetches the
// candidate node and re-checks HasLabelTokenRaw before trusting a match
// (see badgerstore_node_query.go / badgerstore_node_range_scan.go — this is
// the SAME "over-select then recheck" contract those callers already use
// against the RAM-mode indexed path, not a new relaxation introduced here),
// so omitting the label from the physical key is safe: a false-positive
// candidate (row exists because some OTHER label's definition needed it) is
// filtered out by the recheck exactly like an orphaned/stale index entry
// would be. DropPropertyIndex reference-counts by PropertyKey (not the full
// (label,key) pair) before physically purging rows, so dropping one
// definition never corrupts a sibling definition still using the same
// property key under a different label.

// propKeyTokenFor resolves propertyKey to its registry token for the on-disk
// key. ok=false when no property-key registry is wired (badger.Config.
// PropertyKeyRegistry unset and no meta-persisted registry found) or the
// registry is full (GetOrCreate returns the reserved token 0) — callers
// degrade to a no-op in that case, the same graceful-fallback shape
// storeutil.ApplyPropertyKeyTokens already uses for wire encoding. A graph
// opened via pkg/graph always wires a registry before any door reachable by
// a caller runs, so this only bites a direct badger.Store user who enabled
// PropertyIndexOnDisk without ever supplying/growing a registry.
func (bs *Store) propKeyTokenFor(propertyKey string) (uint16, bool) {
	reg := bs.propKeyReg.Load()
	if reg == nil {
		return 0, false
	}
	tok, err := reg.GetOrCreate(propertyKey)
	if err != nil || tok == 0 {
		return 0, false
	}
	return tok, true
}

// propIdxOnDiskWanted reports whether a property index on labelToken keeps its
// entries on disk: every label's with PropertyIndexOnDisk, a listed label's with
// PropertyIndexOnDiskLabels, named by the graph's registry or else the one the
// open read. A label no registry names stays in RAM.
func (bs *Store) propIdxOnDiskWanted(labelToken uint16) bool {
	if bs.propIdxOnDisk {
		return true
	}
	return bs.labelListed(bs.propDiskLabels, labelToken)
}

// currentOnlyWanted reports whether an on-disk property index on labelToken is
// current-only: its label in PropertyIndexCurrentOnlyLabels (CURRENTONLY),
// named as propIdxOnDiskWanted names it.
func (bs *Store) currentOnlyWanted(labelToken uint16) bool {
	return bs.labelListed(bs.currentOnlyLabels, labelToken)
}

// labelListed reports whether labelToken's name is in listed, named by the
// graph's registry or else the one the open read; a label no registry names is
// not.
func (bs *Store) labelListed(listed map[string]struct{}, labelToken uint16) bool {
	if len(listed) == 0 {
		return false
	}
	reg := bs.labelNames.Load()
	if reg == nil {
		reg = bs.propDiskNames
	}
	if reg == nil {
		return false
	}
	_, ok := listed[reg.Resolve(labelToken)]
	return ok
}

// nodePropIndexOnDisk reports whether the property index on key keeps its
// entries on disk (false without one).
func (bs *Store) nodePropIndexOnDisk(key indexpkg.PropertyIndexKey) bool {
	bs.idxMu.RLock()
	defer bs.idxMu.RUnlock()
	return bs.propertyIndexes[key].OnDisk()
}

// propertyIndexDiskOp builds the writeOp for one (propertyKey, valueKey,
// nodeID) entry. ok=false when the value isn't indexable or no token could
// be resolved — callers simply skip the entry, mirroring AddKey/removeKey's
// own `if vk == "" { return }` no-op guard.
func (bs *Store) propertyIndexDiskOp(propertyKey, valueKey string, id snowflake.ID, opType writeOpType) (writeOp, bool) {
	tok, ok := bs.propKeyTokenFor(propertyKey)
	if !ok {
		return writeOp{}, false
	}
	payload, ok := storepkg.PropertyIndexValueBytes(valueKey)
	if !ok {
		return writeOp{}, false
	}
	key := storepkg.PropertyIndexEntryKey(tok, payload, id)
	if opType == writeOpDelete {
		return writeOp{opType: writeOpDelete, key: key}, true
	}
	bs.propIDs.widen(uint64(id)) // #nosec G115 — the entry key's ID suffix: int64 bits as uint64, the order nodeRowIDBounds reads
	return writeOp{opType: writeOpSet, key: key, value: []byte{}}, true
}

// propIDBounds holds bounds every on-disk property entry's node ID lies
// within: the node rows' bounds at the first lookup, widened by each entry a
// write builds before it commits, never narrowed (a deleted entry leaves them
// wider, and a walk within them only visits more keys). A lookup reads them
// instead of seeking both ends of the node keyspace (PROPBOUNDS).
type propIDBounds struct {
	once   sync.Once
	lo, hi atomic.Uint64 // lo 0: no entry yet (node IDs are positive)
}

func (b *propIDBounds) widen(id uint64) {
	for cur := b.lo.Load(); (cur == 0 || id < cur) && !b.lo.CompareAndSwap(cur, id); cur = b.lo.Load() {
	}
	for cur := b.hi.Load(); id > cur && !b.hi.CompareAndSwap(cur, id); cur = b.hi.Load() {
	}
}

// bounds returns the bounds in txn's snapshot, taking the node rows' at the
// first call.
func (b *propIDBounds) bounds(txn *badgerv4.Txn) (lo, hi uint64) {
	b.once.Do(func() {
		if lo, hi := nodeRowIDBounds(txn); lo != 0 {
			b.widen(lo)
			b.widen(hi)
		}
	})
	return b.lo.Load(), b.hi.Load()
}

// testHookPropIdxAdd, nil in production, sees each property-index add: one
// node's (batch false) or a batch's (true) (BATCHIDX).
// Set only by a test that does not call t.Parallel.
var testHookPropIdxAdd func(bs *Store, batch bool)

// maintainPropertyIndexesAdd is the write-path maintenance entry point every
// node-mutation door calls in place of indexpkg.AddNodeToPropertyIndexes.
// The RAM helper maintains the RAM indexes (it skips the on-disk ones); for
// each on-disk (label,propertyKey) definition that exists,
// propertyIndexDiskMaintain computes a disk writeOp instead — and marks
// the definition's Mutated set exactly like AddKey does (3-phase
// index-creation safety, see CreatePropertyIndex). Caller must already hold
// idxMu (every call site does) and is responsible for merging the returned
// ops into the SAME appendOps call as the entity row (crash consistency —
// see the call sites in badgerstore_node.go / badgerstore_history_node.go /
// badgerstore_node_batch.go).
//
// Composite property indexes are maintained here too — the ONE seam every
// node-mutation door already funnels through — rather than at each of those
// door call sites individually: the RAM ones by the index helper, those kept
// on disk by their entries (COMPDISK, compositeDiskOpsLocked).
//
// keys are n's value keys from the door's KEYSIZE check when built
// (checkNodeDiskKeysLocked), else built here once for the 0x0A and the member
// entries (PAGECOST).
func (bs *Store) maintainPropertyIndexesAdd(n *types.Node, id snowflake.ID, keys nodeDiskKeys, built bool) []writeOp {
	// Every door that writes a current node row calls Add, so it also records
	// the row into the property membership sidecars.
	bs.recordNodeRowLocked(n, true)
	indexpkg.AddNodeToCompositeIndexes(bs.compositeIndexes, bs.compositeIndexesByLabel, n, id)
	if testHookPropIdxAdd != nil { // a test setting it must not use t.Parallel (BATCHIDX)
		testHookPropIdxAdd(bs, false)
	}
	if !bs.propIdxOnDisk {
		indexpkg.AddNodeToPropertyIndexes(bs.propertyIndexes, n, id)
		if len(bs.propDiskLabels) == 0 {
			return nil
		}
	}
	if !built {
		keys = bs.nodeDiskKeysLocked(n)
	}
	ops := append(bs.propertyIndexDiskMaintainKeys(n, id, writeOpSet, keys), bs.nodeMemberOpsKeysLocked(n, id, keys)...)
	return append(ops, bs.compositeDiskOpsLocked(n, id, writeOpSet)...)
}

// maintainPropertyIndexesAddBatch is maintainPropertyIndexesAdd of each new
// node nodes[i] under ids[i], with the property indexes maintained once for
// the batch (BATCHIDX, ai-soc's cut: 106 ms of 219 in per-node index
// inserts): the RAM ones by indexpkg.AddNodesToPropertyIndexes, those on disk
// by propertyIndexDiskAddBatch. The sidecars, composites and member entries
// stay per node. Same lock and ops contract as maintainPropertyIndexesAdd.
func (bs *Store) maintainPropertyIndexesAddBatch(nodes []*types.Node, ids []snowflake.ID, keys []nodeDiskKeys) []writeOp {
	for i, n := range nodes {
		bs.recordNodeRowLocked(n, true)
		indexpkg.AddNodeToCompositeIndexes(bs.compositeIndexes, bs.compositeIndexesByLabel, n, ids[i])
	}
	if testHookPropIdxAdd != nil { // a test setting it must not use t.Parallel (BATCHIDX)
		testHookPropIdxAdd(bs, true)
	}
	if !bs.propIdxOnDisk {
		indexpkg.AddNodesToPropertyIndexes(bs.propertyIndexes, nodes, ids)
		if len(bs.propDiskLabels) == 0 {
			return nil
		}
	}
	ops := bs.propertyIndexDiskAddBatch(nodes, ids, keys)
	for i, n := range nodes {
		ops = append(ops, bs.nodeMemberOpsKeysLocked(n, ids[i], keys[i])...)
		ops = append(ops, bs.compositeDiskOpsLocked(n, ids[i], writeOpSet)...)
	}
	return ops
}

// propertyIndexDiskAddBatch is propertyIndexDiskMaintain(writeOpSet) of each
// new node nodes[i] under ids[i], per on-disk definition at once: its
// property key's token resolved once, each distinct value's bytes built once,
// the ID bounds widened once by the batch's lowest and highest entry.
func (bs *Store) propertyIndexDiskAddBatch(nodes []*types.Node, ids []snowflake.ID, keys []nodeDiskKeys) []writeOp {
	var ops []writeOp
	empty := []byte{}
	for d, def := range bs.propDiskDefs {
		var byValue map[string][]snowflake.ID
		for i, n := range nodes {
			if !n.HasLabelTokenRaw(def.key.LabelToken) {
				continue
			}
			id := ids[i]
			for _, k := range keys[i] {
				if k.def != d {
					continue
				}
				if byValue == nil {
					byValue = make(map[string][]snowflake.ID)
				}
				byValue[k.valueKey] = append(byValue[k.valueKey], id)
			}
			if def.idx.Mutated != nil {
				def.idx.Mutated[id] = struct{}{}
			}
		}
		if len(byValue) == 0 {
			continue
		}
		tok, ok := bs.propKeyTokenFor(def.key.PropertyKey)
		if !ok {
			continue
		}
		lo, hi := ^uint64(0), uint64(0)
		for valueKey, vids := range byValue {
			payload, ok := storepkg.PropertyIndexValueBytes(valueKey)
			if !ok {
				continue
			}
			for _, id := range vids {
				ops = append(ops, writeOp{opType: writeOpSet, key: storepkg.PropertyIndexEntryKey(tok, payload, id), value: empty})
				u := uint64(id) // #nosec G115 — the entry key's ID suffix: int64 bits as uint64, the order nodeRowIDBounds reads
				lo, hi = min(lo, u), max(hi, u)
			}
		}
		if hi != 0 {
			bs.propIDs.widen(lo)
			bs.propIDs.widen(hi)
		}
	}
	return ops
}

// maintainPropertyIndexesUpdate is maintainPropertyIndexesAdd for the new node
// n of an update of a node whose ops already hold its Remove ops. An on-disk
// entry the update deletes and sets again keeps its value, so the pair is
// dropped: writing it again only added a version that every lookup of the
// value visits until compaction drops it (PROPREWRITE, sigma's rewritten
// state units). A member entry is n's own, its version in the key and its
// span in the value (RELDISKWIN): it is written, unless n is old's row again,
// same key and same value (an in-place rewrite that changed nothing). An entry
// of a trusted valid-end definition is written again, unknown: n may extend
// the node's validity past the bound it carried (VALIDENDPRUNE). Not while a
// property index builds: its backfill skips a node the write path marked, so
// the write path writes the entry itself.
func (bs *Store) maintainPropertyIndexesUpdate(ops []writeOp, old, n *types.Node, id snowflake.ID) []writeOp {
	return bs.maintainPropertyIndexesUpdateKeys(ops, old, n, id, nil, false)
}

// maintainPropertyIndexesUpdateKeys is maintainPropertyIndexesUpdate with n's
// value keys from the door's KEYSIZE check (maintainPropertyIndexesAdd).
func (bs *Store) maintainPropertyIndexesUpdateKeys(ops []writeOp, old, n *types.Node, id snowflake.ID, keys nodeDiskKeys, built bool) []writeOp {
	from := len(ops)
	ops = append(ops, bs.maintainPropertyIndexesAdd(n, id, keys, built)...)
	if bs.nodeMembersOnDisk && old != nil && !bs.propertyIndexBuildingLocked() && bs.nodeMemberRow(old, nil) == bs.nodeMemberRow(n, nil) {
		ops = dropHeldOps(ops, from, bs.nodeMemberOpsLocked(old, id)) // n is old's row again: its member entries stand
	}
	ops = append(ops, bs.nodeRewrittenTimeOpsLocked(old, n, id)...) // an in-place rewrite moves the row's time-ordered entries
	var removed, unchanged map[string]struct{}                      // removed: the old node's ops, deletes of its entries
	for _, op := range ops[:from] {
		if removed == nil {
			removed = make(map[string]struct{})
		}
		removed[string(op.key)] = struct{}{}
	}
	bounded := bs.validEndEntryKeysLocked(n, id) // written again, unknown (VALIDENDPRUNE)
	for _, op := range ops[from:] {              // the on-disk entry sets
		if op.key[0] == storepkg.KeyEntityIndex && (op.key[1] == storepkg.EntityIndexNodeSpan || op.key[1] == storepkg.EntityIndexNodeTime) {
			continue // a member entry is the new row's own (its version in the key, its span in the value): never unchanged (RELDISKWIN)
		}
		if _, reset := bounded[string(op.key)]; reset {
			continue
		}
		if _, ok := removed[string(op.key)]; ok {
			if unchanged == nil {
				unchanged = make(map[string]struct{})
			}
			unchanged[string(op.key)] = struct{}{}
		}
	}
	if unchanged == nil || bs.propertyIndexBuildingLocked() || bs.compositeDiskBuildingLocked() {
		return ops
	}
	kept := ops[:0]
	for _, op := range ops {
		if _, ok := unchanged[string(op.key)]; !ok {
			kept = append(kept, op)
		}
	}
	return kept
}

// propertyIndexBuildingLocked reports whether a property index is being
// created (CreatePropertyIndex between its phases 1 and 3). Caller holds idxMu.
func (bs *Store) propertyIndexBuildingLocked() bool {
	for _, idx := range bs.propertyIndexes {
		if idx.Mutated != nil {
			return true
		}
	}
	return false
}

// maintainPropertyIndexesRemove is the Remove counterpart of
// maintainPropertyIndexesAdd — see its doc comment.
func (bs *Store) maintainPropertyIndexesRemove(n *types.Node, id snowflake.ID) []writeOp {
	indexpkg.RemoveNodeFromCompositeIndexes(bs.compositeIndexes, bs.compositeIndexesByLabel, n, id)
	if !bs.propIdxOnDisk {
		indexpkg.RemoveNodeFromPropertyIndexes(bs.propertyIndexes, n, id)
		if len(bs.propDiskLabels) == 0 {
			return nil
		}
	}
	return append(bs.propertyIndexDiskMaintain(n, id, writeOpDelete), bs.compositeDiskOpsLocked(n, id, writeOpDelete)...)
}

func (bs *Store) propertyIndexDiskMaintain(n *types.Node, id snowflake.ID, opType writeOpType) []writeOp {
	return bs.propertyIndexDiskMaintainKeys(n, id, opType, bs.nodeDiskKeysLocked(n))
}

// propertyIndexDiskMaintainKeys is propertyIndexDiskMaintain with n's value
// keys already built (nodeDiskKeysLocked).
func (bs *Store) propertyIndexDiskMaintainKeys(n *types.Node, id snowflake.ID, opType writeOpType, keys nodeDiskKeys) []writeOp {
	var ops []writeOp
	for _, k := range keys {
		if op, ok := bs.propertyIndexDiskOp(bs.propDiskDefs[k.def].key.PropertyKey, k.valueKey, id, opType); ok {
			ops = append(ops, op)
		}
	}
	for _, def := range bs.propDiskDefs {
		if def.idx.Mutated != nil && n.HasLabelTokenRaw(def.key.LabelToken) {
			def.idx.Mutated[id] = struct{}{}
		}
	}
	return ops
}

// diskKey is one value key of a node row under propDiskDefs[def].
type diskKey struct {
	def      int
	valueKey string
}

// nodeDiskKeys holds a node row's value keys under the on-disk definitions,
// in propDiskDefs order, built once per write and shared by the KEYSIZE check,
// the 0x0A entries and the member entries (PAGECOST: each searched the row's
// properties for every definition before, three times per create). Valid only
// under the idxMu hold that built it: propDiskDefs changes under idxMu.
type nodeDiskKeys []diskKey

// testHookDiskValueKeys, nil in production, sees each search of a row's
// properties for one on-disk definition (PAGECOST). Set only by a test that
// does not call t.Parallel.
var testHookDiskValueKeys func()

// nodeDiskKeysLocked builds n's nodeDiskKeys. Caller holds idxMu.
func (bs *Store) nodeDiskKeysLocked(n *types.Node) nodeDiskKeys {
	if n == nil {
		return nil
	}
	var keys nodeDiskKeys
	for i, def := range bs.propDiskDefs { // a value key for an indexed property only (IDXKEYLAZY)
		if !n.HasLabelTokenRaw(def.key.LabelToken) {
			continue
		}
		forEachDiskValueKey(n, def.key.PropertyKey, def.elements, func(valueKey string) {
			keys = append(keys, diskKey{i, valueKey})
		})
	}
	return keys
}

// forEachDiskValueKey calls fn with each index key n has under an on-disk
// definition of propertyKey: the scalar's, or with elements each distinct list
// element's (ELEMDISK). An element's key is the scalar's of the same value,
// in the 0x0A keyspace every label indexing propertyKey shares: a lookup
// rechecks each candidate's row by its own definition's match (the over-select
// contract above), so a scalar definition never answers an element and an
// Elements one never answers a whole list.
func forEachDiskValueKey(n *types.Node, propertyKey string, elements bool, fn func(valueKey string)) {
	if testHookDiskValueKeys != nil { // a test setting it must not use t.Parallel
		testHookDiskValueKeys()
	}
	if !elements {
		if valueKey, _ := n.IndexablePropertyValueKey(propertyKey); valueKey != "" {
			fn(valueKey)
		}
		return
	}
	n.ForEachPropertyIndexKey(propertyKey, true, func(valueKey string) bool {
		fn(valueKey)
		return true
	})
}

// propDiskDef is one on-disk definition of Store.propDiskDefs; members
// reports whether its member entries are in 0x0C (nodeMemberDisk), elements
// whether it keys each list element (ELEMDISK).
type propDiskDef struct {
	key      indexpkg.PropertyIndexKey
	idx      *indexpkg.PropertyIndex
	members  bool
	elements bool
}

// refreshPropDiskDefsLocked rebuilds propDiskDefs from propertyIndexes and
// nodeMemberDisk, dropping the member and current-only marks of a definition
// gone or in RAM, and the trusted valid-end definitions
// (refreshValidEndDefsLocked). Caller holds idxMu.
func (bs *Store) refreshPropDiskDefsLocked() {
	var defs []propDiskDef
	bs.nodeMembersOnDisk = false
	for key, idx := range bs.propertyIndexes {
		if idx.OnDisk() {
			_, members := bs.nodeMemberDisk[key]
			defs = append(defs, propDiskDef{key, idx, members, idx.Elements()})
			bs.nodeMembersOnDisk = bs.nodeMembersOnDisk || members
		}
	}
	for key := range bs.nodeMemberDisk {
		if !bs.propertyIndexes[key].OnDisk() {
			delete(bs.nodeMemberDisk, key)
		}
	}
	for key := range bs.nodeCurrentOnly {
		if !bs.propertyIndexes[key].OnDisk() {
			delete(bs.nodeCurrentOnly, key)
		}
	}
	bs.propDiskDefs = defs
	bs.refreshValidEndDefsLocked()
	bs.publishIndexOptionsLocked()
}

// maintainPropertyIndexesPurge is the corruption-path brute-force fallback
// (node data unavailable, so the value can't be computed) — mirrors
// indexpkg.PurgeNodeFromAllPropertyIndexes. For every DISTINCT property key
// currently referenced by any definition, scans its entire on-disk
// sub-keyspace for a row whose trailing node ID matches id and deletes it.
// O(index size) per distinct key — corruption-only path, same complexity
// class as the RAM-mode brute-force sweep it mirrors. Caller holds idxMu.
//
// The composite indexes are purged here too: the RAM ones by the index
// helper, those kept on disk by a scan of their entries (COMPDISK).
func (bs *Store) maintainPropertyIndexesPurge(id snowflake.ID) []writeOp {
	indexpkg.PurgeNodeFromAllCompositeIndexes(bs.compositeIndexes, id)
	if !bs.propIdxOnDisk {
		indexpkg.PurgeNodeFromAllPropertyIndexes(bs.propertyIndexes, id)
	}
	var ops []writeOp
	if len(bs.compositeDiskDefs) > 0 {
		heads := make([][]byte, len(bs.compositeDiskDefs))
		for i, def := range bs.compositeDiskDefs {
			heads[i] = def.head
		}
		ops, _ = bs.compositeDiskResidueOpsLocked(id, heads) // as the scan below, best effort
	}
	tokens := bs.distinctPropertyKeyTokensLocked()
	if len(tokens) == 0 {
		return ops
	}
	// Purge any unflushed SET for this ID under a purged token FIRST — before the
	// Badger scan. A concurrent flush() commits a parked index SET to Badger and
	// THEN clears `flushing`, so a scan-first purge that read Badger before the
	// commit and the overlay after `flushing` was cleared would emit NO delete for
	// that key and ORPHAN the just-committed index entry for the deleted node.
	// Capturing the overlay first closes the window; a key seen by both passes
	// yields a duplicate delete op, which coalesces harmlessly (idempotent delete,
	// last-write-wins in the pending map).
	bs.rangePending(func(k string, op writeOp) {
		kb := []byte(k)
		if len(kb) < 3 || kb[0] != storepkg.KeyPropertyIndex {
			return
		}
		tok := uint16(kb[1])<<8 | uint16(kb[2])
		if _, ok := tokens[tok]; !ok {
			return
		}
		if len(kb) < 8 || op.opType != writeOpSet {
			return
		}
		if storepkg.PropertyIndexNodeIDFromKey(kb) == id {
			ops = append(ops, writeOp{opType: writeOpDelete, key: kb})
		}
	})
	_ = bs.view(func(txn *badgerv4.Txn) error {
		opts := badgerv4.DefaultIteratorOptions
		opts.PrefetchValues = false
		for tok := range tokens {
			prefix := storepkg.PropertyIndexTokenPrefix(tok)
			it := txn.NewIterator(opts)
			for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
				key := it.Item().KeyCopy(nil)
				if len(key) >= 8 && storepkg.PropertyIndexNodeIDFromKey(key) == id {
					ops = append(ops, writeOp{opType: writeOpDelete, key: key})
				}
			}
			it.Close()
		}
		return nil
	})
	return ops
}

// distinctPropertyKeyTokensLocked returns the set of propertyKey tokens
// referenced by any CURRENT on-disk property-index definition. Caller holds
// idxMu.
func (bs *Store) distinctPropertyKeyTokensLocked() map[uint16]struct{} {
	seenKeys := make(map[string]struct{})
	tokens := make(map[uint16]struct{})
	for k, idx := range bs.propertyIndexes {
		if !idx.OnDisk() {
			continue
		}
		if _, dup := seenKeys[k.PropertyKey]; dup {
			continue
		}
		seenKeys[k.PropertyKey] = struct{}{}
		if tok, ok := bs.propKeyTokenFor(k.PropertyKey); ok {
			tokens[tok] = struct{}{}
		}
	}
	return tokens
}

// nodeRowIDBounds returns the smallest and the largest ID of a node row in
// txn's snapshot (0, 0 when there is none): one seek from each end of the
// node keyspace.
func nodeRowIDBounds(txn *badgerv4.Txn) (lo, hi uint64) {
	opts := badgerv4.DefaultIteratorOptions
	opts.PrefetchValues = false
	opts.Prefix = []byte{storepkg.KeyNode}
	end := func(reverse bool) uint64 {
		opts.Reverse = reverse
		it := txn.NewIterator(opts)
		defer it.Close()
		seek := opts.Prefix
		if reverse {
			seek = append(bytes.Repeat([]byte{0xFF}, storepkg.SizeNodeKey), 0xFF) // after every node key
			seek[0] = storepkg.KeyNode
		}
		for it.Seek(seek); it.ValidForPrefix(opts.Prefix); it.Next() {
			if k := it.Item().Key(); len(k) == storepkg.SizeNodeKey {
				return binary.BigEndian.Uint64(k[1:])
			}
		}
		return 0
	}
	return end(false), end(true)
}

// propertyDiskVisitTestHook (tests only) is called for each key an equality
// lookup on the on-disk property index visits.
var propertyDiskVisitTestHook func()

// propertyDiskLookups counts the equality lookups on the on-disk property
// index, in every store of the process (tests: PropertyDiskLookupsForTest).
var propertyDiskLookups atomic.Int64

// propertyDiskSeekTestHook (tests only) is called for each Seek an equality
// lookup on the on-disk property index makes.
var propertyDiskSeekTestHook func()

// propertyDiskIterOptsTestHook (tests only) sees the iterator options of an
// equality lookup on the on-disk property index.
var propertyDiskIterOptsTestHook func(badgerv4.IteratorOptions)

// propertyIndexDiskKeysCandidatesTalliedLocked resolves propertyKey and its value
// keys to the (unsorted, possibly repeated) on-disk candidate node IDs in one
// pending-write overlay pass and one iterator, seeking once per numeric
// magnitude (its typed keys share a seek prefix) or raw value (ROWPROBE: a
// lookup per value key cost a read txn, an iterator and an overlay pass
// each). Set and delete resolve PER KEY over the persisted keyspace: a node
// moved from one listed value to another keeps the new entry. A
// property key with no token or a non-indexable value matches nothing, the
// RAM path's silent-empty contract. Caller holds idxMu (R or W).
//
// Every pending operation and committed iterator entry is admitted before it
// is examined, including deletes, repeats and rejected numeric subtypes.
// Prefixes, overlays, copied keys, IDs and bounds pay for buffers before they
// are allocated; a bound's stored bytes are charged before its decode. A
// pending entry is admitted by its overlay walk, not again when emitted.
func (bs *Store) propertyIndexDiskKeysCandidatesTalliedLocked(propertyKey string, valueKeys []string, bounds map[types.NodeID]types.Instant, t *storecontract.ReadTally) ([]types.NodeID, error) {
	propertyDiskLookups.Add(1)
	tok, ok := bs.propKeyTokenFor(propertyKey)
	if !ok {
		return nil, nil
	}
	// The value prefixes, sorted and distinct in one buffer.
	var prefixBytes int
	for _, vk := range valueKeys {
		// Raw payloads contain the value key; numeric payloads have fixed size.
		// Allocate the admitted upper bound once, before encoding any prefix.
		n := max(4+len(vk), 3+storepkg.PropIdxNumericPayloadLen)
		if err := t.Buffer(n + 8 + 24); err != nil { // prefix bytes, end, slice header
			return nil, err
		}
		prefixBytes += n
	}
	buf := make([]byte, 0, prefixBytes)
	ends := make([]int, 0, len(valueKeys))
	for _, vk := range valueKeys {
		if buf, ok = storepkg.AppendPropertyIndexValuePrefix(buf, tok, vk); ok {
			ends = append(ends, len(buf))
		}
	}
	if len(ends) == 0 {
		return nil, nil
	}
	prefixes := make([][]byte, len(ends))
	for i, end := range ends {
		start := 0
		if i > 0 {
			start = ends[i-1]
		}
		prefixes[i] = buf[start:end:end]
	}
	slices.SortFunc(prefixes, bytes.Compare)
	prefixes = slices.CompactFunc(prefixes, bytes.Equal)
	// listed reports whether an entry key's value prefix is one of ours.
	listed := func(key []byte) bool {
		if len(key) <= 8 {
			return false
		}
		_, hit := slices.BinarySearchFunc(prefixes, key[:len(key)-8], bytes.Compare)
		return hit
	}

	var adds, dels map[string]types.NodeID
	var pendingBounds map[string]types.Instant // bounds != nil: the pending sets' bounds
	var pendingErr error
	bs.walkPendingPrefixes(prefixes, func(k string, op writeOp) bool {
		if pendingErr = t.Candidates(1); pendingErr != nil {
			return false
		}
		if pendingErr = t.Buffer(40); pendingErr != nil { // key reference, ID and map entry
			return false
		}
		nid := types.NodeID(storepkg.PropertyIndexNodeIDFromKey([]byte(k)))
		if op.opType == writeOpSet {
			if adds == nil {
				adds = make(map[string]types.NodeID)
			}
			adds[k] = nid
			delete(dels, k)
			if bounds != nil {
				if pendingErr = t.Decoded(len(op.value)); pendingErr != nil {
					return false
				}
				if b, ok := decodePropertyValidEndBound(op.value); ok {
					if pendingErr = t.Buffer(40); pendingErr != nil {
						return false
					}
					if pendingBounds == nil {
						pendingBounds = make(map[string]types.Instant)
					}
					pendingBounds[k] = b
				} else {
					delete(pendingBounds, k)
				}
			}
		} else {
			if dels == nil {
				dels = make(map[string]types.NodeID)
			}
			dels[k] = nid
			delete(adds, k)
		}
		return true
	})
	if pendingErr != nil {
		return nil, pendingErr
	}

	// A raw-domain (string, bool, temporal) value prefix has no terminator, so
	// every longer value that extends it shares it: a walk of the prefix visits
	// all of them (PROPSTR, ai-soc's folder paths). Its entries are
	// prefix||nodeID, so the walk runs from prefix||lo to prefix||hi, bounds
	// of the node IDs the entries carry (positive, store.ValidateNodeID): a
	// longer value sorts there only if its next eight bytes fall between two
	// of them. The bounds are kept in memory (propIDBounds): seeking both ends
	// of the node keyspace per lookup walked its deleted and rewritten rows
	// (PROPBOUNDS, ai-soc's A/B on a production-sized dataset).
	//
	// The iterator returns every version and deleted entry (AllVersions), so
	// the walk stops at to: without, badger skips them inside Seek and Next
	// until it holds two live keys, wherever those are, and the bound above
	// never stopped that walk (PROPSEEK, ai-soc's rewritten node keys). The
	// newest version of each key decides.
	//
	// The walks share one run of the iterator (RHOPOST, sigma's block probe:
	// a seek through every table per value was 75 % of its lookup). A run
	// that began at start has visited every key below the one the iterator
	// stands on, so a walk whose from lies between the two goes on from
	// there: the values of a block, adjacent in the index, cost one Next
	// each. An invalid iterator stands past every key of the snapshot: the
	// run has visited all keys from start on, and a walk from there finds
	// nothing new. Otherwise it seeks. A string that extends another starts its walk
	// at value||lo, which can sort below the shorter string's start; that
	// walk seeks back and can visit keys an earlier walk counted, so the
	// candidates are compacted then.
	var nids []types.NodeID
	revisit := false // a walk sought below the start of the run before it
	err := bs.view(func(txn *badgerv4.Txn) error {
		lo, hi := bs.propIDs.bounds(txn) // no entry: 0, 0, which no entry carries
		opts := badgerv4.DefaultIteratorOptions
		opts.PrefetchValues = false
		opts.AllVersions = true
		// Every prefix shares the key byte and the property token: badger then
		// opens and seeks only the tables overlapping the token's range
		// (PROPPREFIX, ai-soc's twin: 321 s of Seek; -30 % per absent lookup on
		// an LSM of 151 tables, more on larger ones).
		opts.Prefix = prefixes[0][:3]
		if propertyDiskIterOptsTestHook != nil {
			propertyDiskIterOptsTestHook(opts)
		}
		it := txn.NewIterator(opts)
		defer it.Close()
		var last, prev, start []byte
		for _, prefix := range prefixes {
			seek := storepkg.PropertyIndexValueSeekPrefix(prefix)
			if last != nil && bytes.Equal(seek, last) {
				continue // the magnitude's typed keys were walked already
			}
			last = seek
			from, to := seek, []byte(nil)
			if prefix[3] == storepkg.PropIdxDomainRaw {
				if err := t.Buffer(2 * (len(seek) + 8)); err != nil {
					return err
				}
				from = make([]byte, len(seek), len(seek)+8)
				copy(from, seek)
				from = binary.BigEndian.AppendUint64(from, lo)
				to = make([]byte, len(seek), len(seek)+8)
				copy(to, seek)
				to = binary.BigEndian.AppendUint64(to, hi)
			}
			if start == nil || bytes.Compare(from, start) < 0 || (it.Valid() && bytes.Compare(it.Item().Key(), from) < 0) {
				if propertyDiskSeekTestHook != nil {
					propertyDiskSeekTestHook()
				}
				revisit = revisit || (start != nil && bytes.Compare(from, start) < 0)
				it.Seek(from)
				start = from
			}
			for ; it.ValidForPrefix(seek); it.Next() {
				item := it.Item()
				key := item.Key()
				if propertyDiskVisitTestHook != nil {
					propertyDiskVisitTestHook()
				}
				noteIndexEntryVisited()
				if err := t.Candidates(1); err != nil {
					return err
				}
				if to != nil && bytes.Compare(key, to) > 0 {
					break
				}
				if bytes.Equal(key, prev) {
					continue // an older version of the key just decided (in any walk: its newest version is the same)
				}
				if cap(prev) < len(key) {
					if err := t.Buffer(len(key)); err != nil {
						return err
					}
					prev = make([]byte, len(key))
				}
				prev = prev[:len(key)]
				copy(prev, key)
				if item.IsDeletedOrExpired() || !listed(key) {
					continue
				}
				if _, del := dels[string(key)]; del {
					continue
				}
				nid := types.NodeID(storepkg.PropertyIndexNodeIDFromKey(key))
				if _, pending := adds[string(key)]; pending && bounds != nil { // the pending set decides
					if b, ok := pendingBounds[string(key)]; ok {
						if err := t.Buffer(24); err != nil {
							return err
						}
						bounds[nid] = b
					}
				} else if bounds != nil {
					if err := t.Decoded(int(item.ValueSize())); err != nil { // #nosec G115 -- a bounded Badger value
						return err
					}
					if err := item.Value(func(v []byte) error {
						if b, ok := decodePropertyValidEndBound(v); ok {
							if err := t.Buffer(24); err != nil {
								return err
							}
							bounds[nid] = b
						}
						return nil
					}); err != nil {
						return err
					}
				}
				delete(adds, string(key))
				if err := t.Buffer(8); err != nil {
					return err
				}
				nids = append(nids, nid)
			}
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, storecontract.ErrReadBudget) {
			return nil, err
		}
		return nil, fmt.Errorf("graph: property index equality scan: %w", err)
	}
	if revisit {
		storepkg.SortNodeIDs(nids)
		nids = slices.Compact(nids)
	}
	for k, nid := range adds {
		if err := t.Buffer(8); err != nil {
			return nil, err
		}
		nids = append(nids, nid)
		if b, ok := pendingBounds[k]; ok {
			if err := t.Buffer(24); err != nil {
				return nil, err
			}
			bounds[nid] = b
		}
	}
	return nids, nil
}

// propertyIndexDiskRangeCandidatesLocked returns the (unsorted) node IDs
// whose numeric on-disk sort-key lies within the widened [lo,hi] byte
// bounds, merging the pending-write overlay (set/delete resolved PER KEY over
// the persisted keyspace). Over-selects exactly like the
// in-memory ordered view (property_index_range.go) — callers MUST
// post-filter with an exact comparison against the caller's own inclusivity
// flags. Caller holds idxMu.
func (bs *Store) propertyIndexDiskRangeCandidatesLocked(propKeyToken uint16, lo, hi []byte) ([]types.NodeID, error) {
	domainPrefix := storepkg.PropertyIndexNumericDomainPrefix(propKeyToken)
	boundLen := len(lo)

	ov := pendingKeyOverlay[types.NodeID]{}
	bs.rangePending(func(k string, op writeOp) {
		kb := []byte(k)
		if len(kb) != storepkg.PropIdxNumericEntryKeyLen || !bytes.HasPrefix(kb, domainPrefix) {
			return
		}
		if bytes.Compare(kb[:boundLen], lo) < 0 || bytes.Compare(kb[:boundLen], hi) > 0 {
			return
		}
		ov.note(k, op, types.NodeID(storepkg.PropertyIndexNodeIDFromKey(kb)))
	})

	var nids []types.NodeID
	err := bs.walkNumericRange(domainPrefix, lo, hi, func(key []byte) {
		if !ov.overrides(key) {
			nids = append(nids, types.NodeID(storepkg.PropertyIndexNodeIDFromKey(key)))
		}
	})
	if err != nil {
		return nil, fmt.Errorf("graph: property index range scan: %w", err)
	}
	for _, nid := range ov.sets {
		nids = append(nids, nid)
	}
	return nids, nil
}

// walkNumericRange calls fn with each live persisted key of the numeric
// domain whose sort-key lies within the widened [lo,hi] byte bounds, in key
// order. The iterator returns every version and deleted entry (AllVersions),
// so the walk stops at hi: without, badger skips the deleted entries after hi
// inside Next until it holds a live key, and the bound never stopped that walk
// (ITERTOMB, docs/badger.md rule 12). The newest version of each key decides.
func (bs *Store) walkNumericRange(domainPrefix, lo, hi []byte, fn func(key []byte)) error {
	boundLen := len(lo)
	return bs.view(func(txn *badgerv4.Txn) error {
		opts := badgerv4.DefaultIteratorOptions
		opts.PrefetchValues = false
		opts.AllVersions = true
		it := txn.NewIterator(opts)
		defer it.Close()
		var prev []byte
		for it.Seek(lo); it.ValidForPrefix(domainPrefix); it.Next() {
			item := it.Item()
			key := item.Key()
			if bytes.Compare(key[:boundLen], hi) > 0 {
				break
			}
			if bytes.Equal(key, prev) {
				continue // an older version of the key just decided
			}
			prev = append(prev[:0], key...)
			if !item.IsDeletedOrExpired() {
				fn(key)
			}
		}
		return nil
	})
}

// pendingKeyOverlay resolves the buffered 0x0A writes a scan visits PER KEY
// (PROPOVERLAY): a key's last op wins, so an update's delete of the
// old value and set of the new one, both in range, leave the node once. Per
// node ID, whichever op came last decided, and the node could vanish.
type pendingKeyOverlay[E any] struct {
	sets map[string]E        // buffered sets: the scan adds them
	dels map[string]struct{} // buffered deletes: the scan skips them on disk
}

// note records op on key k, e the scan's entry for it.
func (o *pendingKeyOverlay[E]) note(k string, op writeOp, e E) {
	if op.opType == writeOpSet {
		if o.sets == nil {
			o.sets = make(map[string]E)
		}
		o.sets[k] = e // overrides checks sets too: a delete before it no longer matters
		return
	}
	if o.dels == nil {
		o.dels = make(map[string]struct{})
	}
	o.dels[k] = struct{}{}
	delete(o.sets, k)
}

// overrides reports whether the buffer decides the persisted key: deleted, or
// set again (then added from sets, not twice).
func (o *pendingKeyOverlay[E]) overrides(key []byte) bool {
	if _, ok := o.dels[string(key)]; ok {
		return true
	}
	_, ok := o.sets[string(key)]
	return ok
}

// diskOrderedEntry pairs a numeric entry's order-preserving sort-key bits with
// its node ID for value-ordered sorting. sortBits is the same
// orderPreservingFloat64Bits encoding stored in the key, so sorting sortBits
// ascending is exactly value-ascending — and same-magnitude entries of
// different numeric subtypes share sortBits, so they interleave purely by node
// ID, matching the RAM ordered view's conflated per-magnitude bucket.
type diskOrderedEntry struct {
	sortBits uint64
	id       snowflake.ID
}

// propertyIndexDiskRangeOrderedLocked resolves propertyKey+[min,max] to disk
// range candidate node IDs in CONTRACTUAL VALUE ORDER (value asc, or desc when
// desc; ties by node ID ASCENDING in both directions), merging the
// pending-write overlay. Over-selects exactly like the in-memory ordered view
// (callers post-filter with exact comparison). supported=false when the
// property key has no token — matching the RAM ordered view's "index exists
// but nothing usable" contract. Caller holds idxMu.
func (bs *Store) propertyIndexDiskRangeOrderedLocked(propertyKey string, min, max float64, desc bool) ([]snowflake.ID, bool, error) {
	tok, ok := bs.propKeyTokenFor(propertyKey)
	if !ok {
		return nil, false, nil
	}
	lo, hi := storepkg.PropertyIndexNumericRangeBounds(tok, min, max)
	entries, err := bs.propertyIndexDiskRangeOrderedEntriesLocked(tok, lo, hi)
	if err != nil {
		return nil, false, err
	}
	sortDiskOrderedEntries(entries, desc)
	ids := make([]snowflake.ID, len(entries))
	for i, e := range entries {
		ids[i] = e.id
	}
	return ids, true, nil
}

// sortDiskOrderedEntries orders by (sortBits, nodeID) — ascending, or by
// (sortBits DESC, nodeID ASC) when desc so ties stay node-ID-ascending in both
// scan directions.
func sortDiskOrderedEntries(entries []diskOrderedEntry, desc bool) {
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].sortBits != entries[j].sortBits {
			if desc {
				return entries[i].sortBits > entries[j].sortBits
			}
			return entries[i].sortBits < entries[j].sortBits
		}
		return entries[i].id < entries[j].id
	})
}

// propertyIndexDiskRangeOrderedEntriesLocked returns the (sortBits, nodeID)
// entries whose numeric on-disk sort-key lies within the widened [lo,hi] byte
// bounds, merging the pending-write overlay (set/delete resolved PER KEY over
// the persisted keyspace). Caller holds idxMu.
func (bs *Store) propertyIndexDiskRangeOrderedEntriesLocked(propKeyToken uint16, lo, hi []byte) ([]diskOrderedEntry, error) {
	domainPrefix := storepkg.PropertyIndexNumericDomainPrefix(propKeyToken)
	boundLen := len(lo)

	// sortBitsFromKey extracts the 8-byte order-preserving sort key that
	// immediately follows the numeric domain prefix.
	sortBitsFromKey := func(kb []byte) uint64 {
		return binary.BigEndian.Uint64(kb[len(domainPrefix) : len(domainPrefix)+8])
	}

	ov := pendingKeyOverlay[diskOrderedEntry]{}
	bs.rangePending(func(k string, op writeOp) {
		kb := []byte(k)
		if len(kb) != storepkg.PropIdxNumericEntryKeyLen || !bytes.HasPrefix(kb, domainPrefix) {
			return
		}
		if bytes.Compare(kb[:boundLen], lo) < 0 || bytes.Compare(kb[:boundLen], hi) > 0 {
			return
		}
		ov.note(k, op, diskOrderedEntry{sortBits: sortBitsFromKey(kb), id: storepkg.PropertyIndexNodeIDFromKey(kb)})
	})

	var entries []diskOrderedEntry
	err := bs.walkNumericRange(domainPrefix, lo, hi, func(key []byte) {
		if !ov.overrides(key) {
			entries = append(entries, diskOrderedEntry{sortBits: sortBitsFromKey(key), id: storepkg.PropertyIndexNodeIDFromKey(key)})
		}
	})
	if err != nil {
		return nil, fmt.Errorf("graph: property index ordered range scan: %w", err)
	}
	for _, e := range ov.sets {
		entries = append(entries, e)
	}
	return entries, nil
}

// propertyIndexDiskRangeLocked resolves propertyKey+[min,max] to disk range
// candidates. supported=false (nil, false, nil error) when the property key
// has no token — matching the RAM ordered view's "index exists but nothing
// usable" contract. Caller holds idxMu.
func (bs *Store) propertyIndexDiskRangeLocked(propertyKey string, min, max float64) ([]types.NodeID, bool, error) {
	tok, ok := bs.propKeyTokenFor(propertyKey)
	if !ok {
		return nil, false, nil
	}
	lo, hi := storepkg.PropertyIndexNumericRangeBounds(tok, min, max)
	nids, err := bs.propertyIndexDiskRangeCandidatesLocked(tok, lo, hi)
	if err != nil {
		return nil, false, err
	}
	return nids, true, nil
}

// diskStrOrderedEntry pairs a string entry's order-preserving value bytes (the
// domain-tagged payload minus the trailing node ID) with its node ID. Byte
// ordering of val IS lexicographic value ordering: every string entry shares the
// constant [PropIdxDomainRaw]"s:" payload prefix, so comparing the payload bytes
// compares the underlying strings.
type diskStrOrderedEntry struct {
	val string
	id  snowflake.ID
}

func sortDiskStrOrderedEntries(entries []diskStrOrderedEntry, desc bool) {
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].val != entries[j].val {
			if desc {
				return entries[i].val > entries[j].val
			}
			return entries[i].val < entries[j].val
		}
		return entries[i].id < entries[j].id
	})
}

// propertyIndexDiskPrefixOrderedLocked resolves propertyKey + string prefix to
// disk candidate node IDs in CONTRACTUAL VALUE ORDER (lex value asc, or desc when
// desc; ties by node ID ASCENDING in both directions), merging the pending-write
// overlay. The string view is EXACT (no over-selection). supported=false when the
// property key has no token. An empty prefix matches every string value. Caller
// holds idxMu.
func (bs *Store) propertyIndexDiskPrefixOrderedLocked(propertyKey, prefix string, desc bool) ([]snowflake.ID, bool, error) {
	tok, ok := bs.propKeyTokenFor(propertyKey)
	if !ok {
		return nil, false, nil
	}
	// "s:"+prefix -> raw-domain payload [PropIdxDomainRaw]"s:"+prefix; the full key
	// prefix bounds exactly the string entries whose value begins with prefix (the
	// "s:" tag excludes bool/temporal raw-domain entries).
	payload, ok := storepkg.PropertyIndexValueBytes("s:" + prefix)
	if !ok {
		return nil, false, nil
	}
	keyPrefix := storepkg.PropertyIndexValuePrefix(tok, payload)
	entries, err := bs.propertyIndexDiskPrefixEntriesLocked(keyPrefix)
	if err != nil {
		return nil, false, err
	}
	sortDiskStrOrderedEntries(entries, desc)
	ids := make([]snowflake.ID, len(entries))
	for i, e := range entries {
		ids[i] = e.id
	}
	return ids, true, nil
}

// propertyIndexDiskPrefixEntriesLocked returns the (value, nodeID) entries whose
// on-disk key begins with keyPrefix, merging the pending-write overlay (set/delete
// resolved PER KEY over the persisted keyspace). The value is the
// order-preserving payload bytes between the KeyPropertyIndex(1)+token(2) header
// and the trailing 8-byte node ID. Caller holds idxMu.
func (bs *Store) propertyIndexDiskPrefixEntriesLocked(keyPrefix []byte) ([]diskStrOrderedEntry, error) {
	prefixStr := string(keyPrefix)
	minLen := len(keyPrefix) + 8
	valOf := func(kb []byte) string { return string(kb[3 : len(kb)-8]) }

	ov := pendingKeyOverlay[diskStrOrderedEntry]{}
	bs.rangePending(func(k string, op writeOp) {
		if len(k) < minLen || !strings.HasPrefix(k, prefixStr) {
			return
		}
		kb := []byte(k)
		ov.note(k, op, diskStrOrderedEntry{val: valOf(kb), id: storepkg.PropertyIndexNodeIDFromKey(kb)})
	})

	var entries []diskStrOrderedEntry
	err := bs.view(func(txn *badgerv4.Txn) error {
		opts := badgerv4.DefaultIteratorOptions
		opts.PrefetchValues = false
		opts.Prefix = keyPrefix // stops the skip of deleted entries at the prefix's end (ITERTOMB)
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Seek(keyPrefix); it.ValidForPrefix(keyPrefix); it.Next() {
			key := it.Item().Key()
			if len(key) < minLen {
				continue
			}
			if ov.overrides(key) {
				continue
			}
			entries = append(entries, diskStrOrderedEntry{val: valOf(key), id: storepkg.PropertyIndexNodeIDFromKey(key)})
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("graph: property index prefix scan: %w", err)
	}
	for _, e := range ov.sets {
		entries = append(entries, e)
	}
	return entries, nil
}

// purgePropertyKeyDiskEntriesLocked deletes every on-disk row for
// propertyKey's token — both persisted (via a Badger scan) and any unflushed
// SET still sitting in the write buffer. Called from DropPropertyIndex only
// after confirming no OTHER active definition still references the same
// PropertyKey (rows are physically shared across labels — see the file doc
// comment). Caller holds idxMu.
func (bs *Store) purgePropertyKeyDiskEntriesLocked(propertyKey string) ([]writeOp, error) {
	tok, ok := bs.propKeyTokenFor(propertyKey)
	if !ok {
		return nil, nil
	}
	prefix := storepkg.PropertyIndexTokenPrefix(tok)
	prefixStr := string(prefix)
	var ops []writeOp
	// Snapshot parked SETs for this token BEFORE the Badger scan so a flush that
	// commits a parked index entry and clears `flushing` in the scan->overlay
	// window cannot leave the entry un-deleted (orphan). Duplicate delete ops for
	// a key seen by both passes coalesce harmlessly.
	bs.rangePending(func(k string, op writeOp) {
		if !strings.HasPrefix(k, prefixStr) {
			return
		}
		if op.opType == writeOpSet {
			keyCopy := make([]byte, len(k))
			copy(keyCopy, k)
			ops = append(ops, writeOp{opType: writeOpDelete, key: keyCopy})
		}
	})
	err := bs.view(func(txn *badgerv4.Txn) error {
		opts := badgerv4.DefaultIteratorOptions
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			ops = append(ops, writeOp{opType: writeOpDelete, key: it.Item().KeyCopy(nil)})
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("graph: drop property index: purge disk entries: %w", err)
	}
	return ops, nil
}

// propDiskOpen is an open's plan for the on-disk property indexes
// (planPropertyIndexDisk).
type propDiskOpen struct {
	disk     map[indexpkg.PropertyIndexKey]struct{} // the definitions this open keeps on disk
	elements map[indexpkg.PropertyIndexKey]struct{} // the Elements definitions among those wanting disk (ELEMDISK)
	rebuild  map[string]struct{}                    // property keys whose 0x0A rows this open writes again
	ops      []writeOp                              // the rebuilt keys' rows (loadIndexesScan)
	stale    [][]byte                               // the rebuilt keys' rows before the rebuild
	mark     []writeOp                              // built markers to set (with the format marker)
	unmark   [][]byte                               // built markers to delete
	inexact  map[string]struct{}                    // property keys with an inexact marker this open keeps
	// validEnd: the on-disk definitions whose entries' valid-end bounds this
	// open trusts (VALIDENDPRUNE: listed, and marked or reset by this open).
	validEnd map[indexpkg.PropertyIndexKey]struct{}
}

func (p *propDiskOpen) writes() bool {
	return len(p.ops) > 0 || len(p.stale) > 0 || len(p.mark) > 0 || len(p.unmark) > 0
}

func (p *propDiskOpen) sets() []writeOp { return append(p.ops, p.mark...) }

func (p *propDiskOpen) deletes() [][]byte { return append(p.stale, p.unmark...) }

// planPropertyIndexDisk decides at open which property indexes keep their
// entries on disk and what the open writes for them (PROPDISKTOGGLE,
// PROPDISKLABEL). A definition whose label wants disk (propIdxOnDiskWanted) is
// on disk when its rows are trusted: the store-wide built marker
// (PropertyIndexOnDisk) or its own (PropertyIndexOnDiskLabels) is present, and
// a marker stays only while every writable open maintains what it covers. An
// untrusted one is rebuilt by a writable open with a property-key registry,
// together with every on-disk definition of its property key (they share the
// rows, and the rebuild drops the key's rows it does not write again);
// otherwise it stays in RAM for this open. A writable open then leaves the
// markers of what it maintains: the store-wide one with PropertyIndexOnDisk
// unless a definition stayed in RAM, a definition's own with
// PropertyIndexOnDiskLabels (raising the format marker to 12), and deletes the
// others.
func (bs *Store) planPropertyIndexDisk(txn *badgerv4.Txn, defs []propIdxDef) (*propDiskOpen, error) {
	p := &propDiskOpen{disk: make(map[indexpkg.PropertyIndexKey]struct{}), elements: make(map[indexpkg.PropertyIndexKey]struct{}), rebuild: make(map[string]struct{})}
	all, err := metaKeyPresent(txn, storepkg.PropertyIndexOnDiskBuiltKey)
	if err != nil {
		return nil, fmt.Errorf("graph: read property-index-on-disk marker: %w", err)
	}
	marked := make(map[string]struct{})
	it := txn.NewIterator(badgerv4.IteratorOptions{Prefix: storepkg.PropertyIndexOnDiskDefBuiltPrefix})
	for it.Rewind(); it.Valid(); it.Next() {
		marked[string(it.Item().Key())] = struct{}{}
	}
	it.Close()
	canBuild := !bs.readOnly && bs.propKeyReg.Load() != nil
	inRAM := false // a definition that wants disk stays in RAM this open
	for _, def := range defs {
		if !bs.propIdxOnDiskWanted(def.LabelToken) {
			continue
		}
		key := indexpkg.PropertyIndexKey{LabelToken: def.LabelToken, PropertyKey: def.PropertyKey}
		if def.Elements {
			p.elements[key] = struct{}{}
		}
		_, trusted := marked[string(storepkg.PropertyIndexOnDiskDefBuiltKey(def.LabelToken, def.PropertyKey))]
		switch {
		case trusted || all:
			p.disk[key] = struct{}{}
		case canBuild:
			if err := bs.openReadTally.RefuseUnsupported(); err != nil {
				return nil, err
			}
			p.disk[key] = struct{}{}
			p.rebuild[def.PropertyKey] = struct{}{}
		default:
			inRAM = true
		}
	}
	if bs.propIdxOnDisk && inRAM {
		// PropertyIndexOnDisk over rows this open cannot rebuild (read-only,
		// or no property-key registry): every index stays in RAM, as without
		// the flag.
		bs.propIdxOnDisk = false
		clear(p.disk)
		clear(p.rebuild)
	}
	veMark, veUnmark, err := bs.planValidEnd(txn, p)
	if err != nil {
		return nil, err
	}
	it = txn.NewIterator(badgerv4.IteratorOptions{Prefix: propDiskInexactPrefix})
	for it.Rewind(); it.Valid(); it.Next() {
		if p.inexact == nil {
			p.inexact = make(map[string]struct{})
		}
		p.inexact[string(it.Item().Key()[len(propDiskInexactPrefix):])] = struct{}{}
	}
	it.Close()
	if bs.readOnly {
		return p, nil
	}
	p.unmark = append(p.unmark, veUnmark...)
	for propertyKey := range p.inexact {
		if _, rebuilt := p.rebuild[propertyKey]; rebuilt { // written again from the rows: exact
			delete(p.inexact, propertyKey)
			p.unmark = append(p.unmark, propDiskInexactKey(propertyKey))
		}
	}
	for propertyKey := range p.rebuild {
		tok, ok := bs.propKeyTokenFor(propertyKey)
		if !ok {
			continue
		}
		it := txn.NewIterator(badgerv4.IteratorOptions{Prefix: storepkg.PropertyIndexTokenPrefix(tok)})
		for it.Rewind(); it.Valid(); it.Next() {
			p.stale = append(p.stale, it.Item().KeyCopy(nil))
		}
		it.Close()
	}
	switch {
	case bs.propIdxOnDisk && !all && !inRAM:
		p.mark = append(p.mark, writeOp{opType: writeOpSet, key: storepkg.PropertyIndexOnDiskBuiltKey, value: []byte{1}})
	case !bs.propIdxOnDisk && all:
		p.unmark = append(p.unmark, storepkg.PropertyIndexOnDiskBuiltKey)
	}
	keep := make(map[string]struct{}, len(p.disk))
	for key := range p.disk {
		k := string(storepkg.PropertyIndexOnDiskDefBuiltKey(key.LabelToken, key.PropertyKey))
		_, ok := marked[k]
		switch {
		case ok:
			keep[k] = struct{}{}
		case !bs.propIdxOnDisk: // the store-wide marker covers every definition
			p.mark = append(p.mark, writeOp{opType: writeOpSet, key: []byte(k), value: []byte{1}})
		}
	}
	for k := range marked {
		if _, ok := keep[k]; !ok {
			p.unmark = append(p.unmark, []byte(k))
		}
	}
	var level uint16
	if len(p.mark) > 0 && !bs.propIdxOnDisk {
		level = storepkg.PropDiskLabelsStoreFormatVersion
	}
	if len(veMark) > 0 {
		p.mark = append(p.mark, veMark...)
		level = storepkg.ValidEndStoreFormatVersion
	}
	if level > 0 {
		v := bs.raisedFormatMarker(level)
		p.mark = append(p.mark, writeOp{opType: writeOpSet, key: storepkg.WireFormatVersionKey, value: formatMarkerValue(v)})
	}
	if p.writes() {
		if err := bs.openReadTally.RefuseUnsupported(); err != nil {
			return nil, err
		}
	}
	return p, nil
}

// planValidEnd decides which on-disk definitions of p this open trusts for
// valid-end bounds (VALIDENDPRUNE): a listed one with its marker; a listed one
// without, when the open is writable, after writing its key's
// bounded entries unknown (unless the open rebuilds the key, which writes them
// fresh), with its marker to set. It returns the markers to set and those of
// definitions no longer listed or on disk, to delete.
func (bs *Store) planValidEnd(txn *badgerv4.Txn, p *propDiskOpen) (mark []writeOp, unmark [][]byte, err error) {
	marked := make(map[string]struct{})
	it := txn.NewIterator(badgerv4.IteratorOptions{Prefix: storepkg.PropertyIndexValidEndBuiltPrefix})
	for it.Rewind(); it.Valid(); it.Next() {
		marked[string(it.Item().Key())] = struct{}{}
	}
	it.Close()
	p.validEnd = make(map[indexpkg.PropertyIndexKey]struct{})
	keep := make(map[string]struct{})
	reset := make(map[string]struct{})
	for key := range p.disk {
		if _, elements := p.elements[key]; elements || !bs.validEndListed(key) { // an element's entry bounds no row (ELEMDISK)
			continue
		}
		k := string(storepkg.PropertyIndexValidEndBuiltKey(key.LabelToken, key.PropertyKey))
		if _, ok := marked[k]; ok {
			p.validEnd[key] = struct{}{}
			keep[k] = struct{}{}
			continue
		}
		if bs.readOnly {
			continue
		}
		if err := bs.openReadTally.RefuseUnsupported(); err != nil {
			return nil, nil, err
		}
		_, rebuilt := p.rebuild[key.PropertyKey]
		if _, done := reset[key.PropertyKey]; !rebuilt && !done {
			reset[key.PropertyKey] = struct{}{}
			p.ops = append(p.ops, bs.validEndResetOps(txn, key.PropertyKey)...)
		}
		mark = append(mark, writeOp{opType: writeOpSet, key: []byte(k), value: []byte{1}})
		p.validEnd[key] = struct{}{}
	}
	for k := range marked {
		if _, ok := keep[k]; !ok {
			unmark = append(unmark, []byte(k))
		}
	}
	return mark, unmark, nil
}

// commitPropertyIndexOnDiskBackfill writes an open's rebuild of on-disk
// property index rows and its built markers (planPropertyIndexDisk) in a
// single WriteBatch, so a crash mid-rebuild leaves either none of it (the next
// open plans it again) or all of it (never a half-built keyspace that a later
// open trusts as complete). stale holds keys to delete: the rebuilt keys' rows
// present before it, those ops do not set again (rows an earlier session with
// the flag wrote and a session without it left stale, PROPDISKTOGGLE), and
// markers.
func (bs *Store) commitPropertyIndexOnDiskBackfill(ops []writeOp, stale [][]byte) error {
	wb := bs.db.NewWriteBatch()
	defer wb.Cancel()
	set := make(map[string]struct{}, len(ops))
	for _, op := range ops {
		set[string(op.key)] = struct{}{}
		if err := wb.SetEntry(badgerv4.NewEntry(op.key, op.value)); err != nil {
			return fmt.Errorf("graph: property-index-on-disk backfill: %w", err)
		}
	}
	for _, key := range stale {
		if _, ok := set[string(key)]; ok {
			continue
		}
		if err := wb.Delete(key); err != nil {
			return fmt.Errorf("graph: property-index-on-disk backfill: drop stale entry: %w", err)
		}
	}
	// Guard against blocking forever: Badger v4's WriteBatch.Flush() hangs
	// when called after db.Close() (WaitForMark blocks on a stopped oracle) —
	// same guard as flush(). Currently unreachable (this runs
	// during New()'s own construction, before any caller could hold a Store
	// to Close()), but a landmine for a future refactor that starts
	// concurrent access earlier.
	if bs.dbClosed.Load() {
		wb.Cancel()
		return fmt.Errorf("graph: property-index-on-disk backfill: %w", badgerv4.ErrDBClosed)
	}
	if err := wb.Flush(); err != nil {
		return fmt.Errorf("graph: property-index-on-disk backfill: %w", err)
	}
	return nil
}
