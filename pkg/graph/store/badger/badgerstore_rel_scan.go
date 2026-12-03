package badger

import (
	"errors"
	"fmt"

	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/storeutil"
	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// Streaming relationship scans — the rel-side mirror of
// badgerstore_node_scan.go (enterprise-scale ceiling 2: slice-materializing
// query APIs). Same contract throughout:
//
// Isolation: the ID set is snapshotted under the index lock, then rows are
// fetched and fn is called WITHOUT any store lock held — fn may freely call
// back into the store. Rows deleted between snapshot and fetch are skipped
// (same orphan tolerance as the materializing siblings); rows created after
// the snapshot are not seen.
//
// Rows are fetched through the scan (no-cache-fill) path and are FROZEN
// shared pointers — fn must not mutate them and must not retain them past
// its own return unless it accounts for the sharing.

// ForEachRelByType streams the type's relationships to fn in snowflake-ID
// order without materializing a result slice — the streaming sibling of
// RelationshipsByType for scan consumers (count/filter/aggregate pipelines)
// whose peak memory must stay O(1) in the type's cardinality. fn returning
// false stops the scan early.
//
// The ID snapshot is the type's kept ascending member list (see
// ForEachNodeByLabel), so an early stop costs the rows read. With the type
// index on disk the scan reads the members from the type keys in pages of
// typeScanPage instead: a relationship of the type created during the scan
// is seen when its ID lies above the page the scan has reached.
//
// Temporal-index fast paths are intentionally NOT consulted beyond the Peek
// pre-filter: with a temporal filter present the per-row
// MatchesTemporalFilter check below is authoritative, just not pre-pruned.
func (bs *Store) ForEachRelByType(token uint16, opts QueryOpts, fn func(*types.Relationship) bool) error {
	if err := bs.checkOpen(); err != nil {
		return err
	}
	if err := storecontract.ValidateRelTypeToken(token); err != nil {
		return err
	}
	if err := storecontract.ValidateQueryOpts(opts); err != nil {
		return err
	}

	scan := relTypeScan{bs: bs, token: token, opts: opts, fn: fn}
	if bs.typeOnDisk() {
		after := types.RelID(opts.After.SnowflakeID())
		for {
			bs.idxMu.RLock()
			page, err := bs.typeIDsPageLocked(token, after, typeScanPage, nil)
			bs.idxMu.RUnlock()
			if err != nil {
				return err
			}
			if len(page) == 0 {
				return nil
			}
			if done, err := scan.emit(bs.filterRelIDsByTemporalPeek(page, opts)); done || err != nil {
				return err
			}
			if len(page) < typeScanPage {
				return nil
			}
			after = page[len(page)-1]
		}
	}
	rids := bs.typeScanIDs(token)
	if len(rids) == 0 {
		return nil
	}
	rids = bs.filterRelIDsByTemporalPeek(rids, opts)
	rids = storepkg.PaginateRelIDs(rids, opts.After, 0)
	_, err := scan.emit(rids)
	return err
}

// relTypeScan is one ForEachRelByType call: it reads the rows of the IDs it
// is given, keeps those that still carry the type and pass the filter, and
// hands them to fn up to the limit.
type relTypeScan struct {
	bs      *Store
	token   uint16
	opts    QueryOpts
	fn      func(*types.Relationship) bool
	emitted int
}

// emit reports done when fn stopped the scan or the limit is reached.
func (s *relTypeScan) emit(rids []types.RelID) (done bool, err error) {
	hasTemporal := s.opts.HasValidTimeFilter()
	for _, rid := range rids {
		r, err := s.bs.prefetchRelScan(rid)
		if err != nil {
			if errors.Is(err, ErrRelNotFound) {
				continue // deleted since snapshot, or orphaned index entry
			}
			return true, fmt.Errorf("graph: scan relationship %d: %w", rid.SnowflakeID(), err)
		}
		if !r.HasTypeTokenRaw(s.token) {
			continue
		}
		if hasTemporal && !storepkg.MatchesTemporalFilter(s.bs.validAxis.Get(), rid.SnowflakeID(), r.Temporal(), s.opts) {
			continue
		}
		if !s.fn(r) {
			return true, nil
		}
		s.emitted++
		if s.opts.Limit > 0 && s.emitted >= s.opts.Limit {
			return true, nil
		}
	}
	return false, nil
}

// ForEachOutgoingRel streams the node's outgoing relationships (optionally
// type-filtered; typeToken 0 means all types) to fn in snowflake-ID order —
// the streaming sibling of OutgoingRelationships for hub-degree adjacency
// consumers. fn returning false stops the scan early. Returns
// ErrNodeNotFound when the node does not exist, matching the materializing
// sibling.
func (bs *Store) ForEachOutgoingRel(nid types.NodeID, typeToken uint16, fn func(*types.Relationship) bool) error {
	return bs.forEachAdjacentRel(nid, typeToken, false, fn)
}

// ForEachIncomingRel is ForEachOutgoingRel for the incoming direction.
func (bs *Store) ForEachIncomingRel(nid types.NodeID, typeToken uint16, fn func(*types.Relationship) bool) error {
	return bs.forEachAdjacentRel(nid, typeToken, true, fn)
}

func (bs *Store) forEachAdjacentRel(nid types.NodeID, typeToken uint16, incoming bool, fn func(*types.Relationship) bool) error {
	if err := bs.checkOpen(); err != nil {
		return err
	}
	if err := storecontract.ValidateNodeID(nid); err != nil {
		return err
	}
	if err := bs.ensureNodeRowLive(nid); err != nil {
		return err
	}

	bs.idxMu.RLock()
	if !bs.nodeIDs.Has(int64(nid)) {
		bs.idxMu.RUnlock()
		return ErrNodeNotFound
	}
	rids, idErr := bs.adjacentRelIDsSnapshotLocked(nid, typeToken, incoming)
	bs.idxMu.RUnlock()
	if idErr != nil {
		return idErr
	}

	if len(rids) == 0 {
		return nil
	}
	storepkg.SortRelIDs(rids)

	for _, rid := range rids {
		r, err := bs.prefetchRelScan(rid)
		if err != nil {
			if errors.Is(err, ErrRelNotFound) {
				continue // deleted since snapshot, or orphaned index entry
			}
			return fmt.Errorf("graph: scan relationship %d: %w", rid.SnowflakeID(), err)
		}
		match := relationshipMatchesOutgoing(r, nid, typeToken)
		if incoming {
			match = relationshipMatchesIncoming(r, nid, typeToken)
		}
		if !match {
			continue
		}
		if !fn(r) {
			return nil
		}
	}
	return nil
}

// ForEachAdjacentEndpoint streams (relID, otherEndpoint) for nid's adjacency in
// the given direction WITHOUT decoding any relationship row — the endpoint
// comes straight from the adjacency index value (RAM) or key (disk). It is the
// fast path for traversals that need only the neighbour and the relationship's
// identity, not its properties (the dominant per-edge cost in profiling was the
// msgpack rel decode). fn returning false stops the scan. Order is unspecified
// (the adjacency map is unordered); consumers needing order must sort. Relaxed
// isolation matches the other scan APIs: a relationship deleted after the
// snapshot may still be yielded — the consumer's per-target node fetch (which
// returns ErrNodeNotFound for a vanished endpoint) is the backstop.
func (bs *Store) ForEachAdjacentEndpoint(nid types.NodeID, typeToken uint16, incoming bool, fn func(rel types.RelID, other types.NodeID) bool) error {
	if err := bs.checkOpen(); err != nil {
		return err
	}
	if err := storecontract.ValidateNodeID(nid); err != nil {
		return err
	}
	if err := bs.ensureNodeRowLive(nid); err != nil {
		return err
	}

	bs.idxMu.RLock()
	if !bs.nodeIDs.Has(int64(nid)) {
		bs.idxMu.RUnlock()
		return ErrNodeNotFound
	}
	metas, err := bs.adjacentRelMetasSnapshotLocked(nid, typeToken, incoming)
	bs.idxMu.RUnlock()
	if err != nil {
		return err
	}

	for _, m := range metas {
		if !fn(m.rel, m.other) {
			return nil
		}
	}
	return nil
}

var _ storecontract.AdjacentEndpointOrdinalCapability = (*Store)(nil)

// ForEachAdjacentEndpointOrdinal is ForEachAdjacentEndpoint with the dense
// ordinals of each relationship and of its other endpoint, read from the RAM
// ID → ordinal maps under one lock for the node's whole adjacency: no
// relationship or node row is decoded. 0 where ordinals are off or the other
// endpoint has no current row.
func (bs *Store) ForEachAdjacentEndpointOrdinal(nid types.NodeID, typeToken uint16, incoming bool,
	fn func(rel types.RelID, relOrdinal uint32, other types.NodeID, otherOrdinal uint32) bool) error {
	if err := bs.checkOpen(); err != nil {
		return err
	}
	if err := storecontract.ValidateNodeID(nid); err != nil {
		return err
	}
	if err := bs.ensureNodeRowLive(nid); err != nil {
		return err
	}
	bs.idxMu.RLock()
	if !bs.nodeIDs.Has(int64(nid)) {
		bs.idxMu.RUnlock()
		return ErrNodeNotFound
	}
	metas, err := bs.adjacentRelMetasSnapshotLocked(nid, typeToken, incoming)
	bs.idxMu.RUnlock()
	if err != nil || len(metas) == 0 {
		return err
	}
	ords := bs.ords.adjacentOrdinals(metas)
	for i, m := range metas {
		if !fn(m.rel, ords[2*i], m.other, ords[2*i+1]) {
			return nil
		}
	}
	return nil
}

// typeScanIDs is the ID snapshot of ForEachRelByType: the type's kept
// ascending member list (shared, read only), built from typeIdx when none is
// kept. Takes and releases idxMu.
func (bs *Store) typeScanIDs(token uint16) []types.RelID {
	bs.idxMu.RLock()
	ids, gen, ok := bs.typeOrder.Ordered(token, bs.typeLenLocked(token))
	if ok {
		bs.idxMu.RUnlock()
		return ids
	}
	ids = bs.typeIDsLocked(token) // ascending
	bs.idxMu.RUnlock()
	if len(ids) == 0 {
		return nil
	}
	bs.idxMu.RLock()
	bs.typeOrder.Install(token, gen, ids)
	bs.idxMu.RUnlock()
	return ids
}
