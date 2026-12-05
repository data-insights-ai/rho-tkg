package badger

import (
	"errors"
	"fmt"
	"log/slog"

	snowflake "github.com/bds421/rho-snowflake-2026"
	"github.com/vmihailenco/msgpack/v5"

	indexpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/index"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/storeutil"
	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// Relationship property indexes: the rel mirror of badgerstore_index.go's node
// indexes, keyed by rel-type token. In RAM: value maps live in
// bs.relPropertyIndexes, only definitions persist (RelPropIndexDefsKey), and the
// maps are rebuilt from current relationships at open (loadIndexes). A listed
// type's definitions keep their entries on disk instead (RelPropertyIndexOnDiskTypes,
// badgerstore_entity_index.go).

// relPropIdxDef is the serialization format for relationship property index
// definitions (mirror of propIdxDef).
type relPropIdxDef struct {
	RelTypeToken uint16 `msgpack:"t"`
	PropertyKey  string `msgpack:"p"`
	RangeCounts  bool   `msgpack:"rc,omitempty"` // round 4 R2; written only when set
	Elements     bool   `msgpack:"el,omitempty"` // written only when set
}

// CreateRelPropertyIndex creates a relationship property index for the rel-type
// token and property key, in three phases (mirror of CreatePropertyIndex) so slow
// backfill I/O does not block rel writes: install an empty live index and
// snapshot the type's rel IDs under idxMu; prefetch outside any lock; merge the
// backfill under idxMu, skipping IDs a concurrent write handled or deleted.
// Returns ErrIndexExists if the index already exists.
func (bs *Store) CreateRelPropertyIndex(relTypeToken uint16, propertyKey string) error {
	return bs.CreateRelPropertyIndexWithOptions(relTypeToken, propertyKey, storecontract.PropertyIndexOptions{})
}

// CreateRelPropertyIndexWithOptions is CreateRelPropertyIndex with
// storecontract.PropertyIndexOptions, persisted with the definition.
func (bs *Store) CreateRelPropertyIndexWithOptions(relTypeToken uint16, propertyKey string, opts storecontract.PropertyIndexOptions) error {
	if err := bs.checkWritable(); err != nil {
		return err
	}
	if err := storecontract.ValidateRelTypeToken(relTypeToken); err != nil {
		return err
	}
	if err := storecontract.ValidateIndexPropertyKey(propertyKey); err != nil {
		return err
	}
	if err := storecontract.ValidatePropertyIndexOptions(opts); err != nil {
		return err
	}
	onDisk := bs.relIdxOnDiskWanted(relTypeToken)
	if onDisk && (opts.RangeCounts || opts.Elements) {
		return fmt.Errorf("graph: create relationship property index: range counts and elements need the RAM index, not RelPropertyIndexOnDiskTypes: %w", storecontract.ErrCapabilityNotSupported)
	}
	if onDisk {
		if _, ok := bs.propKeyTokenFor(propertyKey); !ok {
			return fmt.Errorf("graph: create relationship property index: property-key registry required for RelPropertyIndexOnDiskTypes: %w", ErrInvalidStoreMutation)
		}
	}

	// Phase 1: install empty live index, snapshot rel IDs.
	bs.idxMu.Lock()
	key := indexpkg.RelPropertyIndexKey{RelTypeToken: relTypeToken, PropertyKey: propertyKey}
	if _, exists := bs.relPropertyIndexes[key]; exists {
		bs.idxMu.Unlock()
		return ErrIndexExists
	}
	if onDisk {
		return bs.createRelPropertyIndexOnDiskLocked(key)
	}
	liveIdx := indexpkg.NewPropertyIndexWith(opts.RangeCounts, opts.Elements)
	liveIdx.Mutated = make(map[snowflake.ID]struct{})
	bs.relPropertyIndexes[key] = liveIdx
	bs.publishIndexOptionsLocked()
	rids := bs.relTypeRelIDsSnapshotLocked(relTypeToken)
	bs.idxMu.Unlock()

	// Phase 2: fetch outside any lock.
	backfill := indexpkg.NewPostingsBuild(opts.Elements)
	for _, rid := range rids {
		r, err := bs.prefetchRelScan(rid)
		if err != nil {
			if errors.Is(err, ErrRelNotFound) {
				continue // deleted between snapshot and fetch
			}
			bs.idxMu.Lock()
			deleteRelPropertyIndexIfCurrent(bs.relPropertyIndexes, key, liveIdx)
			bs.publishIndexOptionsLocked()
			bs.idxMu.Unlock()
			return fmt.Errorf("graph: create relationship property index: %w", err)
		}
		backfill.AddEntityKeys(rid.SnowflakeID(), propertyKey, r.ForEachPropertyIndexKey)
	}

	// Phase 3: merge backfill.
	bs.idxMu.Lock()
	if err := requireRelPropertyIndexCurrentForCreate(bs.relPropertyIndexes, key, liveIdx); err != nil {
		bs.idxMu.Unlock()
		return err
	}
	_ = liveIdx.FinishBuild(backfill, func(id snowflake.ID) (bool, error) {
		alive := bs.relIDs.Has(int64(types.RelID(id))) // a rel deleted during Phase 2 is skipped
		return alive, nil
	})
	bs.persistRelPropertyIndexDefs()
	bs.idxMu.Unlock()
	return bs.flushIfNeeded()
}

// DropRelPropertyIndex removes a relationship property index.
// Returns ErrIndexNotFound if the index does not exist.
func (bs *Store) DropRelPropertyIndex(relTypeToken uint16, propertyKey string) error {
	if err := bs.checkWritable(); err != nil {
		return err
	}
	if err := storecontract.ValidateRelTypeToken(relTypeToken); err != nil {
		return err
	}
	if err := storecontract.ValidateIndexPropertyKey(propertyKey); err != nil {
		return err
	}

	bs.idxMu.Lock()
	key := indexpkg.RelPropertyIndexKey{RelTypeToken: relTypeToken, PropertyKey: propertyKey}
	if _, exists := bs.relPropertyIndexes[key]; !exists {
		bs.idxMu.Unlock()
		return ErrIndexNotFound
	}
	dropped := bs.relPropertyIndexes[key]
	delete(bs.relPropertyIndexes, key)
	bs.publishIndexOptionsLocked()
	if _, ok := bs.relPropTx[key]; ok {
		delete(bs.relPropTx, key) // its membership sidecar goes with it
		bs.propTxGen++
	}
	var purgeErr error
	if dropped.OnDisk() {
		// Its 0x0C entries and built marker go with it (RELDISK).
		bs.refreshRelDiskDefsLocked()
		var ops []writeOp
		ops, purgeErr = bs.entityIndexDropOpsLocked(true, relTypeToken, propertyKey)
		bs.appendOps(ops...)
	}
	bs.persistRelPropertyIndexDefs()
	bs.idxMu.Unlock()
	if purgeErr != nil {
		return purgeErr
	}
	return bs.flushIfNeeded()
}

// CountsRelPropertyQueryCandidates marks store.RelPropertyQueryCandidatesMeteredCapability.
func (bs *Store) CountsRelPropertyQueryCandidates() {}

// RelationshipsByTypeAndProperty returns relationships with the rel-type token and
// property value, applying temporal/pagination options; uses the rel property
// index if one exists, else a type scan + property filter.
func (bs *Store) RelationshipsByTypeAndProperty(relTypeToken uint16, propKey string, value any, opts QueryOpts) ([]*types.Relationship, error) {
	return bs.relsByTypePropertyKeys(relTypeToken, propKey, opts, func() ([]string, error) {
		return storepkg.ValueIndexKeys(value, "relationships by type and property")
	})
}

var _ storecontract.RelPropertyKeysLookupCapability = (*Store)(nil)

// RelationshipsByTypeAndPropertyKeys implements
// storecontract.RelPropertyKeysLookupCapability: one paged walk over the
// keys' posting lists, or one type scan matching any key (round 11).
func (bs *Store) RelationshipsByTypeAndPropertyKeys(relTypeToken uint16, propKey string, valueKeys []string, opts QueryOpts) ([]*types.Relationship, error) {
	return bs.relsByTypePropertyKeys(relTypeToken, propKey, opts, func() ([]string, error) { return valueKeys, nil })
}

// relsByTypePropertyKeys is nodesByLabelPropertyKeys for relationships.
func (bs *Store) relsByTypePropertyKeys(relTypeToken uint16, propKey string, opts QueryOpts, keysOf func() ([]string, error)) ([]*types.Relationship, error) {
	if err := bs.checkOpen(); err != nil {
		return nil, err
	}
	if err := storecontract.ValidateRelTypeToken(relTypeToken); err != nil {
		return nil, err
	}
	if err := storecontract.ValidateIndexPropertyKey(propKey); err != nil {
		return nil, err
	}
	if err := storecontract.ValidateQueryOpts(opts); err != nil {
		return nil, err
	}
	targetKeys, err := keysOf()
	if err != nil {
		return nil, err
	}
	match := storepkg.DistinctIndexKeyMatch(targetKeys)
	if targetKeys = match.Keys(); len(targetKeys) == 0 {
		return nil, nil
	}

	bs.idxMu.RLock()
	key := indexpkg.RelPropertyIndexKey{RelTypeToken: relTypeToken, PropertyKey: propKey}
	if idx, ok := bs.relPropertyIndexes[key]; ok && idx.Mutated == nil && idx.OnDisk() {
		// RELDISK: the keys' current entries on disk, each admitted as the walk
		// produces it under a read budget (R2).
		var admit func() error
		if m, _ := opts.ReadMeter(); m != nil {
			admit = func() error { return opts.AddCandidates(1) }
		}
		rids, err := bs.relCurrentCandidatesAdmitLocked(relTypeToken, propKey, targetKeys, admit)
		bs.idxMu.RUnlock()
		if err != nil || len(rids) == 0 {
			return nil, err
		}
		storepkg.SortRelIDs(rids) // one entry per relationship: no repeats
		rids = bs.filterRelIDsByTemporalPeek(rids, opts)
		return bs.fetchRelsByTypePropertyIDs(relTypeToken, propKey, match, false, rids, opts)
	}
	if idx, ok := bs.relPropertyIndexes[key]; ok && idx.Mutated == nil {
		// The keys' sorted posting lists, paged from opts.After in batches:
		// no copy or sort of the whole key.
		ids := idx.PostingsOfKeys(targetKeys)
		empty := ids.Len() == 0
		elements := idx.Elements()
		bs.idxMu.RUnlock()
		if empty {
			return nil, nil
		}
		return pagePostings(bs, ids, opts, func(batch []snowflake.ID, page QueryOpts) ([]*types.Relationship, error) {
			if err := opts.AddCandidates(len(batch)); err != nil { // each match before its filter and decode
				return nil, err
			}
			rids := bs.filterRelIDsByTemporalPeek(storepkg.ToRelIDs(batch), page)
			return bs.fetchRelsByTypePropertyIDs(relTypeToken, propKey, match, elements, rids, page)
		})
	}

	// Fallback: type scan + property filter, with the declared index's match
	// while it is still building (an Elements index means "contains").
	scanElements := bs.relPropertyIndexes[key].Elements()
	rids := bs.typeIDsLocked(relTypeToken)
	bs.idxMu.RUnlock()
	if len(rids) == 0 {
		return nil, nil
	}
	// The type's every relationship counts before the scan reads one.
	if err := opts.AddCandidates(len(rids)); err != nil {
		return nil, err
	}
	storepkg.SortRelIDs(rids)
	return bs.fetchRelsByTypePropertyIDs(relTypeToken, propKey, match, scanElements, rids, opts)
}

func (bs *Store) fetchRelsByTypePropertyIDs(relTypeToken uint16, propKey string, match storepkg.IndexKeyMatch, elements bool, rids []types.RelID, opts QueryOpts) ([]*types.Relationship, error) {
	rids = storepkg.PaginateRelIDs(rids, opts.After, 0)
	if len(rids) == 0 {
		return nil, nil
	}
	hasTemporal := opts.HasValidTimeFilter()
	rels := make([]*types.Relationship, 0, capForLimit(opts.Limit))
	tally := opts.ReadTally()
	for _, rid := range rids {
		r, err := bs.prefetchRelScanTallied(rid, tally)
		if err != nil {
			if errors.Is(err, ErrRelNotFound) {
				continue // orphaned index entry
			}
			return nil, fmt.Errorf("graph: query relationship %d: %w", rid.SnowflakeID(), err)
		}
		if !r.HasTypeTokenRaw(relTypeToken) {
			continue
		}
		if !match.Rel(r, propKey, elements) {
			continue
		}
		if hasTemporal && !storepkg.MatchesTemporalFilter(bs.validAxis.Get(), rid.SnowflakeID(), r.Temporal(), opts) {
			continue
		}
		rels = append(rels, r)
		if opts.Limit > 0 && len(rels) >= opts.Limit {
			break
		}
	}
	if len(rels) == 0 {
		return nil, nil
	}
	return rels, nil
}

// ForEachRelByTypePropertyRange streams the type's relationships whose numeric
// propKey value lies within [min, max] (per the inclusivity flags) to fn in
// snowflake-ID order. Candidates come from the index's ordered numeric view,
// which over-selects by design, so fn MUST re-check the predicate exactly; false
// stops. Returns ErrIndexNotFound when no usable rel property index exists
// (callers fall back to a type scan).
func (bs *Store) ForEachRelByTypePropertyRange(relTypeToken uint16, propKey string, min, max float64, inclMin, inclMax bool, opts QueryOpts, fn func(*types.Relationship) bool) error {
	if err := bs.checkOpen(); err != nil {
		return err
	}
	if fn == nil {
		return storecontract.ErrInvalidStoreMutation
	}
	if err := storecontract.ValidateQueryOpts(opts); err != nil {
		return err
	}

	bs.idxMu.RLock()
	idx, ok := bs.relPropertyIndexes[indexpkg.RelPropertyIndexKey{RelTypeToken: relTypeToken, PropertyKey: propKey}]
	var rids []types.RelID
	supported := false
	if ok && idx.Mutated == nil {
		rids, supported = idx.RangeRelIDs(min, max, inclMin, inclMax)
	}
	bs.idxMu.RUnlock()
	if !ok || !supported {
		return storecontract.ErrIndexNotFound
	}
	if len(rids) == 0 {
		return nil
	}
	storepkg.SortRelIDs(rids)
	rids = storepkg.PaginateRelIDs(rids, opts.After, 0)

	hasTemporal := opts.HasValidTimeFilter()
	emitted := 0
	for _, rid := range rids {
		r, err := bs.prefetchRelScan(rid)
		if err != nil {
			if errors.Is(err, ErrRelNotFound) {
				continue
			}
			return fmt.Errorf("graph: range-scan relationship %d: %w", rid.SnowflakeID(), err)
		}
		if !r.HasTypeTokenRaw(relTypeToken) {
			continue
		}
		if hasTemporal && !storepkg.MatchesTemporalFilter(bs.validAxis.Get(), rid.SnowflakeID(), r.Temporal(), opts) {
			continue
		}
		if !fn(r) {
			return nil
		}
		emitted++
		if opts.Limit > 0 && emitted >= opts.Limit {
			return nil
		}
	}
	return nil
}

// relTypeRelIDsSnapshotLocked returns a snapshot of the type's current rel IDs.
// Caller holds idxMu.
func (bs *Store) relTypeRelIDsSnapshotLocked(relTypeToken uint16) []types.RelID {
	return bs.typeIDsLocked(relTypeToken)
}

// persistRelPropertyIndexDefs serializes the current rel property index
// definitions to Badger. Caller holds idxMu. Mirror of persistPropertyIndexDefs.
func (bs *Store) persistRelPropertyIndexDefs() {
	var defs []relPropIdxDef
	var marker uint16 // ElementsStoreFormatVersion when an Elements definition is persisted
	for key, idx := range bs.relPropertyIndexes {
		if idx == nil || idx.Mutated != nil {
			continue // still being created (Phase 2) — not yet durable
		}
		defs = append(defs, relPropIdxDef{RelTypeToken: key.RelTypeToken, PropertyKey: key.PropertyKey, RangeCounts: idx.RangeCounts(), Elements: idx.Elements()})
		if idx.Elements() {
			marker = storepkg.ElementsStoreFormatVersion
		}
	}
	if len(defs) == 0 {
		bs.appendOps(writeOp{opType: writeOpDelete, key: storepkg.RelPropIndexDefsKey})
		return
	}
	data, err := msgpack.Marshal(defs)
	if err != nil {
		slog.Error("graph: persist relationship property index defs: marshal failed", "error", err)
		return // index still works in-memory; will retry on next change
	}
	bs.appendOpsRaising(marker, writeOp{opType: writeOpSet, key: storepkg.RelPropIndexDefsKey, value: data})
}

// maintainRelPropertyIndexesAdd / Remove are the write-path entry points every
// rel-mutation door calls, mutating the RAM value maps under idxMu (held by the
// caller). Add also records the row into the property membership sidecars.
// Both return the 0x0C ops of the definitions kept on disk (RELDISK), which the
// caller writes in the batch of the row.
func (bs *Store) maintainRelPropertyIndexesAdd(r *types.Relationship, id snowflake.ID) []writeOp {
	indexpkg.AddRelToPropertyIndexes(bs.relPropertyIndexes, r, id)
	bs.recordRelRowLocked(r, true)
	return bs.relIndexDiskOpsLocked(r, id, writeOpSet, true)
}

func (bs *Store) maintainRelPropertyIndexesRemove(r *types.Relationship, id snowflake.ID) []writeOp {
	indexpkg.RemoveRelFromPropertyIndexes(bs.relPropertyIndexes, r, id)
	return bs.relIndexDiskOpsLocked(r, id, writeOpDelete, true)
}

// maintainRelPropertyIndexesUpdate is maintainRelPropertyIndexesAdd for the
// new row r of an update of old, ops being old's Remove ops: what the update
// writes again for an unchanged value is dropped (dropUnchangedEntityOps): the
// current entry, and the member entry of a row that is old's own again, same
// key and value (an in-place rewrite that changed nothing).
func (bs *Store) maintainRelPropertyIndexesUpdate(ops []writeOp, old, r *types.Relationship, id snowflake.ID) []writeOp {
	from := len(ops)
	ops = append(ops, bs.maintainRelPropertyIndexesAdd(r, id)...)
	ops = bs.dropSameRelMemberOps(ops, from, old, r, id)
	ops = append(ops, bs.relRewrittenTimeOpsLocked(old, r, id)...) // an in-place rewrite moves the row's time-ordered entries
	return bs.dropUnchangedEntityOps(ops, from)
}

// maintainRelPropertyIndexesPurge is the shared-seam removal of a deleted
// current row: brute force in RAM (deleteRelByInfo carries no property values),
// and old's current entries on disk; old nil (an unreadable row, which only
// PurgeRelationshipByInfo deletes) walks every on-disk definition for id's
// entries, its member entries too: the purge removes them all, and the row
// that would name them cannot be read. Caller holds idxMu.
func (bs *Store) maintainRelPropertyIndexesPurge(id snowflake.ID, old *types.Relationship) []writeOp {
	indexpkg.PurgeRelFromAllPropertyIndexes(bs.relPropertyIndexes, id)
	if old != nil {
		return bs.relIndexDiskOpsLocked(old, id, writeOpDelete, true)
	}
	return bs.relEntriesOfLocked(id)
}

func deleteRelPropertyIndexIfCurrent(idxs map[indexpkg.RelPropertyIndexKey]*indexpkg.PropertyIndex, key indexpkg.RelPropertyIndexKey, expected *indexpkg.PropertyIndex) {
	if cur, ok := idxs[key]; ok && cur == expected {
		delete(idxs, key)
	}
}

func requireRelPropertyIndexCurrentForCreate(idxs map[indexpkg.RelPropertyIndexKey]*indexpkg.PropertyIndex, key indexpkg.RelPropertyIndexKey, expected *indexpkg.PropertyIndex) error {
	cur, ok := idxs[key]
	if !ok || cur != expected {
		// Dropped or replaced during Phase 2: abort the create.
		return ErrIndexNotFound
	}
	return nil
}
