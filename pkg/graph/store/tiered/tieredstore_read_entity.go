package tiered

import (
	"errors"
	"fmt"

	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/storeutil"
	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// --- Entity reads ---
// O(1) shard resolution: ref probe + timestamp extraction.

func (ts *Store) GetNode(nid types.NodeID) (*types.Node, error) {
	if ts != nil && ts.streams != nil {
		return ts.streamOfNode(nid).GetNode(nid)
	}
	return ts.getNodeVia(nid, directReads, nil, false)
}

// getNodeVia is GetNode (lend false) or LendNode (lend true) reading the
// routed shard through via, charging each closed shard's open to opens
// before it (nil: none; READBUDGET step 6).
func (ts *Store) getNodeVia(nid types.NodeID, via shardVia, opens *storecontract.ReadTally, lend bool) (*types.Node, error) {
	if err := ts.checkOpen(); err != nil {
		return nil, err
	}
	if err := storecontract.ValidateNodeID(nid); err != nil {
		return nil, err
	}
	move := ts.lockMoveRead() // route and read see the row on one shard
	defer move.unlock()
	store, checkin, _, err := ts.shardForNodeIDReadCharged(nid, opens)
	if err != nil {
		return nil, err
	}
	defer checkin()
	if lend {
		return via(store).LendNode(nid)
	}
	return via(store).GetNode(nid)
}

// NodeIntegrityHash returns a live node's integrity hash via the owning shard
// without fetching a defensive copy of the full node.
func (ts *Store) NodeIntegrityHash(nid types.NodeID) (string, error) {
	if ts != nil && ts.streams != nil {
		return ts.streamOfNode(nid).NodeIntegrityHash(nid)
	}
	if err := ts.checkOpen(); err != nil {
		return "", err
	}
	if err := storecontract.ValidateNodeID(nid); err != nil {
		return "", err
	}
	move := ts.lockMoveRead() // route and read see the row on one shard
	defer move.unlock()
	store, checkin, err := ts.shardForNodeIDRead(nid)
	if err != nil {
		return "", err
	}
	defer checkin()
	return store.NodeIntegrityHash(nid)
}

// EndpointIntegrityHashes returns both endpoint integrity hashes while each
// owning shard is pinned, without materializing node copies. Self-loop: one
// NodeIntegrityHash read returned twice (ErrNodeNotFound if missing). Same
// shard: the backend's atomic EndpointIntegrityHashes under one pin. Cross
// shard: two reads under their own pins (a concurrent Archive blocks on the
// entity lock held higher up the stack).
func (ts *Store) EndpointIntegrityHashes(startID, endID types.NodeID) (string, string, error) {
	if ts != nil && ts.streams != nil {
		return ts.sEndpointIntegrityHashes(startID, endID)
	}
	if err := ts.checkOpen(); err != nil {
		return "", "", err
	}
	if err := storecontract.ValidateNodeID(startID); err != nil {
		return "", "", err
	}
	if err := storecontract.ValidateNodeID(endID); err != nil {
		return "", "", err
	}
	move := ts.lockMoveRead() // route and read see the row on one shard
	defer move.unlock()
	startShard, startCheckin, err := ts.shardForNodeIDRead(startID)
	if err != nil {
		return "", "", err
	}
	defer startCheckin()
	if startID == endID {
		hash, err := startShard.NodeIntegrityHash(startID)
		if err != nil {
			return "", "", err
		}
		return hash, hash, nil
	}

	endShard, endCheckin, err := ts.shardForNodeIDRead(endID)
	if err != nil {
		return "", "", err
	}
	defer endCheckin()
	if startShard == endShard {
		return startShard.EndpointIntegrityHashes(startID, endID)
	}

	fromHash, err := startShard.NodeIntegrityHash(startID)
	if err != nil {
		return "", "", err
	}
	toHash, err := endShard.NodeIntegrityHash(endID)
	if err != nil {
		return "", "", err
	}
	return fromHash, toHash, nil
}

func (ts *Store) GetRelationship(rid types.RelID) (*types.Relationship, error) {
	if ts != nil && ts.streams != nil {
		return ts.streamOfRel(rid).GetRelationship(rid)
	}
	if err := ts.checkOpen(); err != nil {
		return nil, err
	}
	if err := storecontract.ValidateRelID(rid); err != nil {
		return nil, err
	}
	move := ts.lockMoveRead() // route and read see the row on one shard
	defer move.unlock()
	return ts.getRelationshipChecked(rid)
}

var _ storecontract.EntityLendCapability = (*Store)(nil)

// LendNode returns nid's current row frozen and without a copy from its owning
// shard (store.EntityLendCapability); it stays valid after checkin or
// idle-close.
func (ts *Store) LendNode(nid types.NodeID) (*types.Node, error) {
	if ts != nil && ts.streams != nil {
		return ts.streamOfNode(nid).LendNode(nid)
	}
	return ts.getNodeVia(nid, directReads, nil, true)
}

// LendRelationship is LendNode for relationships, routed as GetRelationship
// routes (reference shard, archive, the ID's event shard, then every other).
func (ts *Store) LendRelationship(rid types.RelID) (*types.Relationship, error) {
	if ts != nil && ts.streams != nil {
		return ts.streamOfRel(rid).LendRelationship(rid)
	}
	if err := ts.checkOpen(); err != nil {
		return nil, err
	}
	if err := storecontract.ValidateRelID(rid); err != nil {
		return nil, err
	}
	move := ts.lockMoveRead() // route and read see the row on one shard
	defer move.unlock()
	return routeRelRow(ts, rid, nil, lendRelationshipRow)
}

// getRelationshipVia is GetRelationship (lend: LendRelationship) reading each
// routed shard through via: a read snapshot's metered read (RH list R2).
func (ts *Store) getRelationshipVia(rid types.RelID, via relVia, opens *storecontract.ReadTally, lend bool) (*types.Relationship, error) {
	if err := ts.checkOpen(); err != nil {
		return nil, err
	}
	if err := storecontract.ValidateRelID(rid); err != nil {
		return nil, err
	}
	move := ts.lockMoveRead() // route and read see the row on one shard
	defer move.unlock()
	if lend {
		return routeRelRow(ts, rid, opens, func(s *BadgerStore, id types.RelID) (*types.Relationship, bool, error) {
			return lendRelationshipRowVia(s, id, via)
		})
	}
	return routeRelRow(ts, rid, opens, func(s *BadgerStore, id types.RelID) (*types.Relationship, bool, error) {
		return relationshipRowVia(s, id, via)
	})
}

// getRelationshipChecked returns a defensive relationship copy from the shard
// owning rid, keeping shardForRelIDChecked's stale-index guard and reading the
// row only once.
func (ts *Store) getRelationshipChecked(rid types.RelID) (*types.Relationship, error) {
	return routeRelRow(ts, rid, nil, relationshipRow)
}

// routeRelRow finds the shard holding rid's row and reads it with row (copy,
// lent row or stamps): reference, archive, the ID's event shard, then every
// other event shard; the first hit answers. opens (nil: none) is charged
// each closed shard's open before it (READBUDGET step 6).
func routeRelRow[T any](ts *Store, rid types.RelID, opens *storecontract.ReadTally, row func(*BadgerStore, types.RelID) (T, bool, error)) (T, error) {
	var zero T
	ref, refCheckin, err := ts.checkoutRefShard()
	if err != nil {
		return zero, err
	}
	rel, found, err := row(ref, rid)
	refCheckin()
	if err != nil {
		return zero, err
	}
	if found {
		return rel, nil
	}

	ts.refArchiveGapHook()
	archive, archiveCheckin, err := ts.checkoutArchiveCharged(opens)
	if err != nil {
		return zero, err
	}
	if archive != nil {
		rel, found, err = row(archive, rid)
		archiveCheckin()
		if err != nil {
			return zero, err
		}
		if found {
			return rel, nil
		}
	}

	candidateEntry := ts.relReadableOwner(ts.timestampToEventShardEntry(rid.SnowflakeID()), rid.SnowflakeID())
	candidate, candidateRelease, err := candidateEntry.checkoutForReadCharged(ts, true, opens)
	if err != nil {
		return zero, err
	}
	rel, found, err = row(candidate, rid)
	candidateRelease()
	if err != nil {
		return zero, err
	}
	if found {
		return rel, nil
	}

	ts.mu.RLock()
	probe := make([]*EventShard, 0, len(ts.eventShards))
	for _, es := range ts.eventShardsOrdered() {
		if es == candidateEntry || es.noRows.Load() || es.sealedWithoutRelID(rid.SnowflakeID()) {
			continue
		}
		probe = append(probe, es)
	}
	ts.mu.RUnlock()

	for _, es := range probe {
		store, release, err := es.checkoutForReadCharged(ts, true, opens)
		if err != nil {
			return zero, err
		}
		rel, found, err = row(store, rid)
		release()
		if err != nil {
			return zero, err
		}
		if found {
			return rel, nil
		}
	}
	return zero, ErrRelNotFound
}

func (ts *Store) GetNodesByIDs(ids []types.NodeID) ([]*types.Node, error) {
	if ts != nil && ts.streams != nil {
		return ts.sGetNodesByIDsMetered(ids, nil)
	}
	return ts.GetNodesByIDsMetered(ids, nil)
}

var _ storecontract.NodesByIDsMeteredCapability = (*Store)(nil)

// GetNodesByIDsMetered is GetNodesByIDs counting in t (nil: nothing) the bytes
// of each row a shard decodes on a cache miss, before the decode (RH list R2).
func (ts *Store) GetNodesByIDsMetered(ids []types.NodeID, t *storecontract.ReadTally) ([]*types.Node, error) {
	if ts != nil && ts.streams != nil {
		return ts.sGetNodesByIDsMetered(ids, t)
	}
	if err := ts.checkOpen(); err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return nil, nil
	}
	for _, id := range ids {
		if err := storecontract.ValidateNodeID(id); err != nil {
			return nil, err
		}
	}
	if len(ids) == 1 {
		var n *types.Node
		var err error
		if t == nil {
			n, err = ts.GetNode(ids[0])
		} else {
			n, err = ts.getNodeVia(ids[0], func(s *BadgerStore) shardNodeReads { return meteredShard{s, t} }, t, false)
		}
		if err != nil {
			return nil, fmt.Errorf("graph: get nodes by IDs %d: %w", ids[0], err)
		}
		return []*types.Node{n}, nil
	}

	move := ts.lockMoveRead() // route and read see the row on one shard
	defer move.unlock()
	if unique, ok := uniqueNodeIDsPreserveOrderIfDuplicate(ids); ok {
		return ts.getNodesByIDsWithDuplicates(ids, unique, t)
	}

	batches, err := ts.groupNodeIDsByShard(ids, t)
	if err != nil {
		return nil, err
	}

	result := make([]*types.Node, 0, len(ids))
	for _, batch := range batches {
		store, release, err := batch.checkout()
		if err != nil {
			return nil, err
		}
		nodes, err := store.GetNodesByIDsMetered(batch.ids, t)
		release()
		if err != nil {
			return nil, fmt.Errorf("graph: get nodes by IDs: %w", err)
		}
		result = append(result, nodes...)
	}
	if len(result) == 0 {
		return nil, nil
	}
	storepkg.SortNodesByID(result)
	return result, nil
}

func (ts *Store) getNodesByIDsWithDuplicates(ids, unique []types.NodeID, t *storecontract.ReadTally) ([]*types.Node, error) {
	batches, err := ts.groupNodeIDsByShard(unique, t)
	if err != nil {
		return nil, err
	}

	found := make(map[types.NodeID]*types.Node, len(unique))
	for _, batch := range batches {
		store, release, err := batch.checkout()
		if err != nil {
			return nil, err
		}
		nodes, err := store.GetNodesByIDsMetered(batch.ids, t)
		release()
		if err != nil {
			return nil, fmt.Errorf("graph: get nodes by IDs: %w", err)
		}
		for _, node := range nodes {
			found[node.ID()] = node
		}
	}

	result := make([]*types.Node, 0, len(ids))
	for _, id := range ids {
		node, ok := found[id]
		if !ok {
			return nil, fmt.Errorf("graph: get nodes by IDs %d: %w", id, ErrNodeNotFound)
		}
		result = append(result, node)
	}
	if len(result) == 0 {
		return nil, nil
	}
	storepkg.SortNodesByID(result)
	return result, nil
}

func (ts *Store) GetRelationshipsByIDs(ids []types.RelID) ([]*types.Relationship, error) {
	if ts != nil && ts.streams != nil {
		return ts.sGetRelationshipsByIDsMetered(ids, nil)
	}
	return ts.GetRelationshipsByIDsMetered(ids, nil)
}

var _ storecontract.RelsByIDsMeteredCapability = (*Store)(nil)

// GetRelationshipsByIDsMetered is GetRelationshipsByIDs counting in t (nil:
// nothing) the bytes of each row a shard decodes on a cache miss, before the
// decode, and charging each closed shard's open to t before it (RH list R2).
func (ts *Store) GetRelationshipsByIDsMetered(ids []types.RelID, t *storecontract.ReadTally) ([]*types.Relationship, error) {
	if ts != nil && ts.streams != nil {
		return ts.sGetRelationshipsByIDsMetered(ids, t)
	}
	if err := ts.checkOpen(); err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return nil, nil
	}
	for _, id := range ids {
		if err := storecontract.ValidateRelID(id); err != nil {
			return nil, err
		}
	}
	if len(ids) == 1 {
		var r *types.Relationship
		var err error
		if t == nil {
			r, err = ts.GetRelationship(ids[0])
		} else {
			r, err = ts.getRelationshipVia(ids[0], func(s *BadgerStore) shardRelReads { return meteredShard{s, t} }, t, false)
		}
		if err != nil {
			return nil, fmt.Errorf("graph: get relationships by IDs %d: %w", ids[0], err)
		}
		return []*types.Relationship{r}, nil
	}

	move := ts.lockMoveRead() // route and read see the row on one shard
	defer move.unlock()
	unique := uniqueRelIDsPreserveOrder(ids)
	found, err := ts.getUniqueRelationshipsByIDs(unique, t)
	if err != nil {
		return nil, err
	}

	result := make([]*types.Relationship, 0, len(ids))
	for _, id := range ids {
		rel, ok := found[id]
		if !ok {
			return nil, fmt.Errorf("graph: get relationships by IDs %d: %w", id, ErrRelNotFound)
		}
		result = append(result, rel)
	}
	if len(result) == 0 {
		return nil, nil
	}
	storepkg.SortRelsByID(result)
	return result, nil
}

func uniqueNodeIDsPreserveOrder(ids []types.NodeID) []types.NodeID {
	unique := make([]types.NodeID, 0, len(ids))
	seen := make(map[types.NodeID]struct{}, len(ids))
	for _, id := range ids {
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		unique = append(unique, id)
	}
	return unique
}

func uniqueNodeIDsPreserveOrderIfDuplicate(ids []types.NodeID) ([]types.NodeID, bool) {
	if len(ids) < 2 {
		return nil, false
	}
	if len(ids) <= 32 {
		for i, id := range ids {
			for _, prev := range ids[:i] {
				if id == prev {
					return uniqueNodeIDsPreserveOrder(ids), true
				}
			}
		}
		return nil, false
	}

	seen := make(map[types.NodeID]struct{}, len(ids))
	for _, id := range ids {
		if _, ok := seen[id]; ok {
			return uniqueNodeIDsPreserveOrder(ids), true
		}
		seen[id] = struct{}{}
	}
	return nil, false
}

func uniqueRelIDsPreserveOrder(ids []types.RelID) []types.RelID {
	unique := make([]types.RelID, 0, len(ids))
	seen := make(map[types.RelID]struct{}, len(ids))
	for _, id := range ids {
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		unique = append(unique, id)
	}
	return unique
}

// getUniqueRelationshipsByIDs reads each ID's row from the shard holding it.
// t (nil: none) counts the bytes of each row decoded and is charged each
// closed shard's open before it (RH list R2).
func (ts *Store) getUniqueRelationshipsByIDs(ids []types.RelID, t *storecontract.ReadTally) (map[types.RelID]*types.Relationship, error) {
	via := directRelReads
	if t != nil {
		via = func(s *BadgerStore) shardRelReads { return meteredShard{s, t} }
	}
	found := make(map[types.RelID]*types.Relationship, len(ids))
	pending := make(map[types.RelID]struct{}, len(ids))
	for _, id := range ids {
		pending[id] = struct{}{}
	}

	ref, refCheckin, err := ts.checkoutRefShard()
	if err != nil {
		return nil, err
	}
	err = collectRelationshipsFromStore(ref, ids, found, pending, via)
	refCheckin()
	if err != nil {
		return nil, err
	}
	if len(pending) == 0 {
		return found, nil
	}

	archive, archiveCheckin, err := ts.checkoutArchiveCharged(t)
	if err != nil {
		return nil, err
	}
	if archive != nil {
		err = collectRelationshipsFromStore(archive, ids, found, pending, via)
		archiveCheckin()
		if err != nil {
			return nil, err
		}
		if len(pending) == 0 {
			return found, nil
		}
	}

	candidateBuckets := make(map[*EventShard][]types.RelID)
	for id := range pending {
		es := ts.timestampToEventShardEntry(id.SnowflakeID())
		candidateBuckets[es] = append(candidateBuckets[es], id)
	}
	checkedCandidates := make(map[*EventShard]struct{}, len(candidateBuckets))
	for es, bucket := range candidateBuckets {
		if es.noRows.Load() {
			continue // proven empty: its IDs stay pending for the other shards
		}
		checkedCandidates[es] = struct{}{}
		store, release, err := es.checkoutForReadCharged(ts, true, t)
		if err != nil {
			return nil, err
		}
		err = collectRelationshipsFromStore(store, bucket, found, pending, via)
		release()
		if err != nil {
			return nil, err
		}
		if len(pending) == 0 {
			return found, nil
		}
	}

	ts.mu.RLock()
	probe := make([]*EventShard, 0, len(ts.eventShards))
	for _, es := range ts.eventShardsOrdered() {
		if _, checked := checkedCandidates[es]; checked || es.noRows.Load() {
			continue
		}
		probe = append(probe, es)
	}
	ts.mu.RUnlock()

	for _, es := range probe {
		store, release, err := es.checkoutForReadCharged(ts, true, t)
		if err != nil {
			return nil, err
		}
		err = collectPendingRelationshipsFromStore(store, found, pending, via)
		release()
		if err != nil {
			return nil, err
		}
		if len(pending) == 0 {
			return found, nil
		}
	}
	return found, nil
}

func collectRelationshipsFromStore(store *BadgerStore, ids []types.RelID, found map[types.RelID]*types.Relationship, pending map[types.RelID]struct{}, via relVia) error {
	for _, id := range ids {
		if _, want := pending[id]; !want {
			continue
		}
		rel, ok, err := relationshipRowVia(store, id, via)
		if err != nil {
			return fmt.Errorf("graph: get relationships by IDs %d: %w", id, err)
		}
		if !ok {
			continue
		}
		// The row fans out to every duplicate slot of the caller's result —
		// freeze it so the aliased rows cannot corrupt one another.
		rel.Freeze()
		found[id] = rel
		delete(pending, id)
	}
	return nil
}

func collectPendingRelationshipsFromStore(store *BadgerStore, found map[types.RelID]*types.Relationship, pending map[types.RelID]struct{}, via relVia) error {
	for id := range pending {
		rel, ok, err := relationshipRowVia(store, id, via)
		if err != nil {
			return fmt.Errorf("graph: get relationships by IDs %d: %w", id, err)
		}
		if !ok {
			continue
		}
		// See collectRelationshipsFromStore — frozen because rows fan out.
		rel.Freeze()
		found[id] = rel
		delete(pending, id)
	}
	return nil
}

type nodeShardIDBatch struct {
	ids      []types.NodeID
	checkout func() (*BadgerStore, func(), error)
}

// groupNodeIDsByShard groups ids by the shard that holds each; opens (nil:
// none) is charged a closed archive's open before it, and each closed event
// shard's open when its batch is checked out (READBUDGET step 6).
func (ts *Store) groupNodeIDsByShard(ids []types.NodeID, opens *storecontract.ReadTally) ([]nodeShardIDBatch, error) {
	batches := make([]nodeShardIDBatch, 0, 2)
	byKey := make(map[any]int, 2)

	add := func(key any, checkout func() (*BadgerStore, func(), error), id types.NodeID) {
		if idx, ok := byKey[key]; ok {
			batches[idx].ids = append(batches[idx].ids, id)
			return
		}
		byKey[key] = len(batches)
		batches = append(batches, nodeShardIDBatch{
			ids:      []types.NodeID{id},
			checkout: checkout,
		})
	}

	ref, refCheckin, err := ts.checkoutRefShard()
	if err != nil {
		return nil, err
	}
	defer refCheckin()

	archive, archiveCheckin, err := ts.checkoutArchiveCharged(opens)
	if err != nil {
		return nil, err
	}
	defer archiveCheckin()

	for _, id := range ids {
		raw := id.SnowflakeID()
		if ref.HasNodeID(raw) {
			add(ref, ts.checkoutRefShard, id)
			continue
		}
		if archive != nil && archive.HasNodeID(raw) {
			add(archive, ts.checkoutArchive, id)
			continue
		}

		es := ts.timestampToEventShardEntry(raw)
		add(es, func() (*BadgerStore, func(), error) {
			return ts.readableOwner(es).checkoutForReadCharged(ts, true, opens)
		}, id)
	}
	return batches, nil
}

// --- Adjacency queries ---

func (ts *Store) OutgoingRelationships(nid types.NodeID, typeToken uint16) ([]*types.Relationship, error) {
	if ts != nil && ts.streams != nil {
		return ts.foldLegs(nid, func(st *Store) ([]*types.Relationship, error) { return st.OutgoingRelationships(nid, typeToken) })
	}
	return ts.OutgoingRelationshipsByDepth(nid, typeToken, DepthAll)
}

// OutgoingRelationshipsByDepth implements store.AdjacencyDepthCapability:
// OutgoingRelationships with a reference-side node's mint-placed rels
// (Config.RelsByMint) read from the event shards depth selects.
func (ts *Store) OutgoingRelationshipsByDepth(nid types.NodeID, typeToken uint16, depth ShardDepth) ([]*types.Relationship, error) {
	if ts != nil && ts.streams != nil {
		return ts.foldLegs(nid, func(st *Store) ([]*types.Relationship, error) {
			return st.OutgoingRelationshipsByDepth(nid, typeToken, depth)
		})
	}
	return ts.outgoingRelationshipsTallied(nid, typeToken, depth, nil, nil)
}

var _ storecontract.AdjacencyMeteredCapability = (*Store)(nil)

// OutgoingRelationshipsMetered is OutgoingRelationships under a read budget
// (store.AdjacencyMeteredCapability): the node's shard and, for a reference
// node, each event shard holding its mint-placed rels charge their open to t
// before it, the adjacency entries count before they are collected and the
// bytes of each row decoded before the decode. A nil t is the plain door.
func (ts *Store) OutgoingRelationshipsMetered(nid types.NodeID, typeToken uint16, t *storecontract.ReadTally) ([]*types.Relationship, error) {
	if ts != nil && ts.streams != nil {
		return ts.foldLegs(nid, func(st *Store) ([]*types.Relationship, error) {
			return st.OutgoingRelationshipsMetered(nid, typeToken, t)
		})
	}
	return ts.outgoingRelationshipsTallied(nid, typeToken, DepthAll, nil, t)
}

// outgoingRelationshipsTallied is OutgoingRelationshipsByDepth counting in t
// (nil: nothing), its mint fan-out bounded by the valid-start filter starts
// (nil: none).
func (ts *Store) outgoingRelationshipsTallied(nid types.NodeID, typeToken uint16, depth ShardDepth, starts *storecontract.ValidStartRange, t *storecontract.ReadTally) ([]*types.Relationship, error) {
	if err := ts.checkOpen(); err != nil {
		return nil, err
	}
	if err := storecontract.ValidateNodeID(nid); err != nil {
		return nil, err
	}
	if err := validateDepth(depth); err != nil {
		return nil, err
	}
	// Entity + out/ are co-located in the node's shard. Use the checked
	// resolver so a cold owner stays pinned for the duration of the read.
	move := ts.lockMoveRead() // route and read see the row on one shard
	defer move.unlock()
	shard, checkin, _, err := ts.shardForNodeIDReadCharged(nid, t)
	if err != nil {
		return nil, err
	}
	defer checkin()
	if !ts.isForeign(nid.SnowflakeID()) && !shard.HasNodeID(nid.SnowflakeID()) {
		return nil, ErrNodeNotFound
	}
	rels, err := shard.OutgoingRelationshipsMetered(nid, typeToken, t)
	if err != nil && ts.isForeign(nid.SnowflakeID()) && errors.Is(err, ErrNodeNotFound) {
		rels, err = nil, nil // a foreign node: only its legs this stream holds by mint
	}
	if err != nil || !ts.mintFanOut(shard) {
		return rels, err
	}
	extra, err := ts.mintRelsTallied([]types.NodeID{nid}, typeToken, false, depth, starts, t)
	if err != nil {
		return nil, err
	}
	return unionRels(rels, extra[nid]), nil
}

// OutgoingRelationshipsForNodes batches outgoing queries across shards; each
// owner shard is pinned once so cold shards cannot close mid-query.
func (ts *Store) OutgoingRelationshipsForNodes(nodeIDs []types.NodeID, typeToken uint16) (map[types.NodeID][]*types.Relationship, error) {
	if ts != nil && ts.streams != nil {
		return ts.foldLegsForNodes(nodeIDs, func(st *Store, id types.NodeID) ([]*types.Relationship, error) {
			return st.OutgoingRelationships(id, typeToken)
		})
	}
	return ts.OutgoingRelationshipsForNodesByDepth(nodeIDs, typeToken, DepthAll)
}

// OutgoingRelationshipsForNodesByDepth is OutgoingRelationshipsForNodes with
// reference-side nodes' mint-placed rels read from the event shards depth
// selects (OutgoingRelationshipsByDepth).
func (ts *Store) OutgoingRelationshipsForNodesByDepth(nodeIDs []types.NodeID, typeToken uint16, depth ShardDepth) (map[types.NodeID][]*types.Relationship, error) {
	if ts != nil && ts.streams != nil {
		return ts.foldLegsForNodes(nodeIDs, func(st *Store, id types.NodeID) ([]*types.Relationship, error) {
			return st.OutgoingRelationshipsByDepth(id, typeToken, depth)
		})
	}
	if err := ts.checkOpen(); err != nil {
		return nil, err
	}
	if len(nodeIDs) == 0 {
		return nil, nil
	}
	for _, id := range nodeIDs {
		if err := storecontract.ValidateNodeID(id); err != nil {
			return nil, err
		}
	}
	if err := validateDepth(depth); err != nil {
		return nil, err
	}

	queryNodeIDs := nodeIDs
	move := ts.lockMoveRead() // route and read see the row on one shard
	defer move.unlock()
	if unique, ok := uniqueNodeIDsPreserveOrderIfDuplicate(nodeIDs); ok {
		queryNodeIDs = unique
	}

	batches, err := ts.groupNodeIDsByShard(queryNodeIDs, nil)
	if err != nil {
		return nil, err
	}

	result := make(map[types.NodeID][]*types.Relationship, len(queryNodeIDs))
	var fan []types.NodeID // reference-side nodes: their mint-placed rels join below
	for _, batch := range batches {
		store, release, err := batch.checkout()
		if err != nil {
			return nil, err
		}
		m, err := store.OutgoingRelationshipsForNodes(batch.ids, typeToken)
		if err == nil && ts.mintFanOut(store) {
			fan = append(fan, batch.ids...)
		}
		release()
		if err != nil {
			return nil, err
		}
		for nid, rels := range m {
			result[nid] = rels
		}
	}
	result, err = ts.withMintRels(result, fan, typeToken, false, depth)
	if err != nil {
		return nil, err
	}

	if len(result) == 0 {
		return nil, nil
	}
	return result, nil
}

// OutgoingDegree counts a node's outgoing relationships (type-filtered) from
// the owning shard's adjacency index without resolving entities. See
// store.DegreeCapability.
func (ts *Store) OutgoingDegree(nid types.NodeID, typeToken uint16) (int, error) {
	if ts != nil && ts.streams != nil {
		return ts.foldLegCount(nid, func(st *Store) (int, error) { return st.OutgoingDegree(nid, typeToken) })
	}
	return ts.adjacencyDegree(nid, typeToken, false, DepthAll)
}

// OutgoingDegreeByDepth is OutgoingDegree with a reference-side node's
// mint-placed legs counted on the event shards depth selects.
func (ts *Store) OutgoingDegreeByDepth(nid types.NodeID, typeToken uint16, depth ShardDepth) (int, error) {
	if ts != nil && ts.streams != nil {
		return ts.foldLegCount(nid, func(st *Store) (int, error) { return st.OutgoingDegreeByDepth(nid, typeToken, depth) })
	}
	return ts.adjacencyDegree(nid, typeToken, false, depth)
}

// IncomingDegreeByDepth is IncomingDegree with a reference-side node's
// mint-placed legs counted on the event shards depth selects.
func (ts *Store) IncomingDegreeByDepth(nid types.NodeID, typeToken uint16, depth ShardDepth) (int, error) {
	if ts != nil && ts.streams != nil {
		return ts.foldLegCount(nid, func(st *Store) (int, error) { return st.IncomingDegreeByDepth(nid, typeToken, depth) })
	}
	return ts.adjacencyDegree(nid, typeToken, true, depth)
}

// adjacencyDegree is the body of the degree doors: the owning shard's index
// count plus, for a reference-side node, its mint-placed legs.
func (ts *Store) adjacencyDegree(nid types.NodeID, typeToken uint16, incoming bool, depth ShardDepth) (int, error) {
	if err := ts.checkOpen(); err != nil {
		return 0, err
	}
	if err := storecontract.ValidateNodeID(nid); err != nil {
		return 0, err
	}
	if err := validateDepth(depth); err != nil {
		return 0, err
	}
	move := ts.lockMoveRead() // route and read see the row on one shard
	defer move.unlock()
	shard, checkin, err := ts.shardForNodeIDRead(nid)
	if err != nil {
		return 0, err
	}
	defer checkin()
	live, liveErr := nodeRowLive(shard, nid)
	if liveErr != nil {
		return 0, liveErr
	}
	if !live && !ts.isForeign(nid.SnowflakeID()) {
		return 0, ErrNodeNotFound
	}
	degree := shard.OutgoingDegree
	if incoming {
		degree = shard.IncomingDegree
	}
	n, err := degree(nid, typeToken)
	if err != nil && ts.isForeign(nid.SnowflakeID()) && errors.Is(err, ErrNodeNotFound) {
		n, err = 0, nil // a foreign node: only its legs this stream holds by mint
	}
	if err != nil || !ts.mintFanOut(shard) {
		return n, err
	}
	m, err := ts.mintDegree(nid, typeToken, incoming, depth)
	return n + m, err
}

// IncomingDegree counts a node's incoming relationships (type-filtered) from
// the owning shard's co-located adjacency index (single-shard lookup), plus a
// reference-side node's mint-placed legs. See store.DegreeCapability.
func (ts *Store) IncomingDegree(nid types.NodeID, typeToken uint16) (int, error) {
	if ts != nil && ts.streams != nil {
		return ts.foldLegCount(nid, func(st *Store) (int, error) { return st.IncomingDegree(nid, typeToken) })
	}
	return ts.adjacencyDegree(nid, typeToken, true, DepthAll)
}

func (ts *Store) IncomingRelationships(nid types.NodeID, typeToken uint16) ([]*types.Relationship, error) {
	if ts != nil && ts.streams != nil {
		return ts.foldLegs(nid, func(st *Store) ([]*types.Relationship, error) { return st.IncomingRelationships(nid, typeToken) })
	}
	return ts.IncomingRelationshipsByDepth(nid, typeToken, DepthAll)
}

// IncomingRelationshipsByDepth implements store.AdjacencyDepthCapability:
// IncomingRelationships with a reference-side node's mint-placed rels read
// from the event shards depth selects.
func (ts *Store) IncomingRelationshipsByDepth(nid types.NodeID, typeToken uint16, depth ShardDepth) ([]*types.Relationship, error) {
	if ts != nil && ts.streams != nil {
		return ts.foldLegs(nid, func(st *Store) ([]*types.Relationship, error) {
			return st.IncomingRelationshipsByDepth(nid, typeToken, depth)
		})
	}
	return ts.incomingRelationshipsTallied(nid, typeToken, depth, nil, nil)
}

// IncomingRelationshipsMetered is IncomingRelationships under a read budget, as
// OutgoingRelationshipsMetered; the rel rows of the node's incoming entries may
// lie on other shards, each charged before its open.
func (ts *Store) IncomingRelationshipsMetered(nid types.NodeID, typeToken uint16, t *storecontract.ReadTally) ([]*types.Relationship, error) {
	if ts != nil && ts.streams != nil {
		return ts.foldLegs(nid, func(st *Store) ([]*types.Relationship, error) {
			return st.IncomingRelationshipsMetered(nid, typeToken, t)
		})
	}
	return ts.incomingRelationshipsTallied(nid, typeToken, DepthAll, nil, t)
}

// incomingRelationshipsTallied is IncomingRelationshipsByDepth counting in t
// (nil: nothing), its mint fan-out bounded by the valid-start filter starts
// (nil: none).
func (ts *Store) incomingRelationshipsTallied(nid types.NodeID, typeToken uint16, depth ShardDepth, starts *storecontract.ValidStartRange, t *storecontract.ReadTally) ([]*types.Relationship, error) {
	if err := ts.checkOpen(); err != nil {
		return nil, err
	}
	if err := storecontract.ValidateNodeID(nid); err != nil {
		return nil, err
	}
	if err := validateDepth(depth); err != nil {
		return nil, err
	}
	// Get relIDs from the node's shard inIdx. The owner is checked out so a
	// cold node shard cannot be closed mid-read.
	move := ts.lockMoveRead() // route and read see the row on one shard
	defer move.unlock()
	shard, checkin, _, err := ts.shardForNodeIDReadCharged(nid, t)
	if err != nil {
		return nil, err
	}
	live, liveErr := nodeRowLive(shard, nid)
	if liveErr != nil {
		checkin()
		return nil, liveErr
	}
	if !live && !ts.isForeign(nid.SnowflakeID()) { // a foreign node: the legs this stream holds
		checkin()
		return nil, ErrNodeNotFound
	}
	relIDs, err := shard.IncomingRelIDsMetered(nid.SnowflakeID(), typeToken, t)
	if err != nil {
		checkin()
		return nil, err
	}
	var mint []*types.Relationship
	if ts.mintFanOut(shard) {
		extra, err := ts.mintRelsTallied([]types.NodeID{nid}, typeToken, true, depth, starts, t)
		if err != nil {
			checkin()
			return nil, err
		}
		mint = extra[nid]
	}
	checkin()

	if len(relIDs) == 0 {
		return unionRels(nil, mint), nil
	}

	// Fetch rel entities via the batched resolver so rels on shards aged to cold
	// stay reachable without the full probe sequence per relID.
	result := make([]*types.Relationship, 0, len(relIDs))
	typedRelIDs := make([]types.RelID, 0, len(relIDs))
	for _, relID := range relIDs {
		typedRelIDs = append(typedRelIDs, types.RelID(relID))
	}
	found, err := ts.getUniqueRelationshipsByIDs(typedRelIDs, t)
	if err != nil {
		return nil, err
	}
	for _, relID := range typedRelIDs {
		if r, ok := found[relID]; ok && relationshipMatchesIncoming(r, nid, typeToken) {
			result = append(result, r)
		}
	}
	if len(result) == 0 {
		return unionRels(nil, mint), nil
	}

	storepkg.SortRelsByID(result)
	return unionRels(result, mint), nil
}

// IncomingRelationshipsForNodes batches incoming queries. relIDs come from the
// node's shard inIdx; entities are resolved cross-shard because the owner may
// be an older start-node shard, not the relID timestamp shard.
func (ts *Store) IncomingRelationshipsForNodes(typedNodeIDs []types.NodeID, typeToken uint16) (map[types.NodeID][]*types.Relationship, error) {
	if ts != nil && ts.streams != nil {
		return ts.foldLegsForNodes(typedNodeIDs, func(st *Store, id types.NodeID) ([]*types.Relationship, error) {
			return st.IncomingRelationships(id, typeToken)
		})
	}
	return ts.IncomingRelationshipsForNodesByDepth(typedNodeIDs, typeToken, DepthAll)
}

// IncomingRelationshipsForNodesByDepth is IncomingRelationshipsForNodes with
// reference-side nodes' mint-placed rels read from the event shards depth
// selects (IncomingRelationshipsByDepth).
func (ts *Store) IncomingRelationshipsForNodesByDepth(typedNodeIDs []types.NodeID, typeToken uint16, depth ShardDepth) (map[types.NodeID][]*types.Relationship, error) {
	if ts != nil && ts.streams != nil {
		return ts.foldLegsForNodes(typedNodeIDs, func(st *Store, id types.NodeID) ([]*types.Relationship, error) {
			return st.IncomingRelationshipsByDepth(id, typeToken, depth)
		})
	}
	if err := ts.checkOpen(); err != nil {
		return nil, err
	}
	if len(typedNodeIDs) == 0 {
		return nil, nil
	}
	for _, id := range typedNodeIDs {
		if err := storecontract.ValidateNodeID(id); err != nil {
			return nil, err
		}
	}
	if err := validateDepth(depth); err != nil {
		return nil, err
	}

	// Phase 1: collect relIDs per node from each node's shard inIdx.
	type relRef struct {
		nodeID types.NodeID
		relID  types.RelID
	}
	var refs []relRef
	var fan []types.NodeID // reference-side nodes: their mint-placed rels join below
	seen := make(map[types.NodeID]struct{}, len(typedNodeIDs))
	uniqueNodeIDs := make([]types.NodeID, 0, len(typedNodeIDs))

	for _, tnid := range typedNodeIDs {
		if _, dup := seen[tnid]; dup {
			continue
		}
		seen[tnid] = struct{}{}
		uniqueNodeIDs = append(uniqueNodeIDs, tnid)
	}

	move := ts.lockMoveRead() // route and read see the row on one shard
	defer move.unlock()
	batches, err := ts.groupNodeIDsByShard(uniqueNodeIDs, nil)
	if err != nil {
		return nil, err
	}

	for _, batch := range batches {
		store, release, err := batch.checkout()
		if err != nil {
			return nil, err
		}
		for _, tnid := range batch.ids {
			live, liveErr := nodeRowLive(store, tnid)
			if liveErr != nil {
				release()
				return nil, liveErr
			}
			if !live {
				release()
				return nil, ErrNodeNotFound
			}
			relIDs := store.IncomingRelIDs(tnid.SnowflakeID(), typeToken)
			for _, rid := range relIDs {
				refs = append(refs, relRef{nodeID: tnid, relID: types.RelID(rid)})
			}
		}
		if ts.mintFanOut(store) {
			fan = append(fan, batch.ids...)
		}
		release()
	}

	if len(refs) == 0 {
		mint, err := ts.withMintRels(nil, fan, typeToken, true, depth)
		if err != nil || len(mint) == 0 {
			return nil, err
		}
		return mint, nil
	}

	// Phase 2: fetch rel entities via the batched resolver (see above).
	result := make(map[types.NodeID][]*types.Relationship, len(seen))
	relIDs := make([]types.RelID, 0, len(refs))
	for _, ref := range refs {
		relIDs = append(relIDs, ref.relID)
	}
	found, err := ts.getUniqueRelationshipsByIDs(relIDs, nil)
	if err != nil {
		return nil, err
	}
	for _, ref := range refs {
		if r, ok := found[ref.relID]; ok && relationshipMatchesIncoming(r, ref.nodeID, typeToken) {
			result[ref.nodeID] = append(result[ref.nodeID], r)
		}
	}

	// Sort per-node slices for deterministic output.
	for nid := range result {
		storepkg.SortRelsByID(result[nid])
	}
	result, err = ts.withMintRels(result, fan, typeToken, true, depth)
	if err != nil {
		return nil, err
	}

	if len(result) == 0 {
		return nil, nil
	}
	return result, nil
}

func relationshipMatchesIncoming(r *types.Relationship, nid types.NodeID, typeToken uint16) bool {
	if r == nil || r.EndNodeID() != nid {
		return false
	}
	return typeToken == 0 || r.HasTypeTokenRaw(typeToken)
}
