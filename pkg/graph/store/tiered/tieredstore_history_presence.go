package tiered

import (
	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

var _ storecontract.HistoryPresenceCapability = (*Store)(nil)

// HasNodeHistory reports whether GetNodeHistory(id) would return a row
// (store.HistoryPresenceCapability). It walks exactly the shards GetNodeHistory
// reads, in the same order with the same errors, asking each HasNodeHistory
// instead of reading rows: the owning shard; plus the archive for a node live
// on the reference shard; plus the reference shard for an archived node; every
// history shard for a node live nowhere. Cold shards open via
// checkoutStoreForRead and answer by a per-ID key probe (badger
// Config.HistoryPresenceProbeOnly).
func (ts *Store) HasNodeHistory(nid types.NodeID) (bool, error) {
	if ts != nil && ts.streams != nil {
		return ts.streamOfNode(nid).HasNodeHistory(nid)
	}
	return ts.hasNodeHistoryVia(nid, directReads, nil)
}

var _ storecontract.NodeStampsMeteredCapability = (*Store)(nil)

// HasNodeHistoryMetered is HasNodeHistory charging each closed shard's open
// to t before it (store.NodeStampsMeteredCapability; nil: none).
func (ts *Store) HasNodeHistoryMetered(nid types.NodeID, t *storecontract.ReadTally) (bool, error) {
	if ts != nil && ts.streams != nil {
		return ts.streamOfNode(nid).HasNodeHistoryMetered(nid, t)
	}
	return ts.hasNodeHistoryVia(nid, directReads, t)
}

// hasNodeHistoryVia is HasNodeHistory asking each shard through via, charging
// each closed shard's open to opens before it (nil: none; READBUDGET step 6).
func (ts *Store) hasNodeHistoryVia(nid types.NodeID, via shardVia, opens *storecontract.ReadTally) (bool, error) {
	if err := ts.checkOpen(); err != nil {
		return false, err
	}
	if err := storecontract.ValidateNodeID(nid); err != nil {
		return false, err
	}
	return walkNodeHistoryShards(ts, nid, opens, func(s *BadgerStore) (bool, error) { return via(s).HasNodeHistory(nid) }, orPresence)
}

// HasRelHistory is HasNodeHistory for relationships, walking the shards
// GetRelHistory reads.
func (ts *Store) HasRelHistory(rid types.RelID) (bool, error) {
	if ts != nil && ts.streams != nil {
		return ts.streamOfRel(rid).HasRelHistory(rid)
	}
	return ts.hasRelHistoryCharged(rid, nil)
}

var _ storecontract.RelStampsMeteredCapability = (*Store)(nil)

// HasRelHistoryMetered is HasRelHistory charging each closed shard's open to t
// before it (store.RelStampsMeteredCapability; nil: none).
func (ts *Store) HasRelHistoryMetered(rid types.RelID, t *storecontract.ReadTally) (bool, error) {
	if ts != nil && ts.streams != nil {
		return ts.streamOfRel(rid).HasRelHistoryMetered(rid, t)
	}
	return ts.hasRelHistoryCharged(rid, t)
}

// hasRelHistoryCharged is HasRelHistory charging each closed shard's open to
// opens before it (nil: none; READBUDGET step 6).
func (ts *Store) hasRelHistoryCharged(rid types.RelID, opens *storecontract.ReadTally) (bool, error) {
	if err := ts.checkOpen(); err != nil {
		return false, err
	}
	if err := storecontract.ValidateRelID(rid); err != nil {
		return false, err
	}
	return walkRelHistoryShards(ts, rid, opens, func(s *BadgerStore) (bool, error) { return s.HasRelHistory(rid) }, orPresence)
}

func orPresence(a, b bool) bool { return a || b }

// walkNodeHistoryShards asks every shard GetNodeHistory reads for nid, in its
// order and with its errors, and merges the answers (same shard rules as
// HasNodeHistory). HasNodeHistory and NodeHistoryStamps share it so presence
// and stamps of one ID come from the same rows. Liveness is read through the
// shard's current-row stamps, the same answer as GetNodeHistory
// except that a current row with a decodable temporal block but undecodable
// body is live here. No moveMu: moves leave history on its shard and the walk
// falls back to every shard (TestRefArchiveReadersSeeMovedEntityOnce). opens
// (nil: none) is charged each closed shard's open before it (READBUDGET step
// 6).
func walkNodeHistoryShards[T any](ts *Store, nid types.NodeID, opens *storecontract.ReadTally, ask func(*BadgerStore) (T, error), merge func(T, T) T) (T, error) {
	return walkNodeHistoryShardsMode(ts, nid, routeRead, opens, ask, merge)
}

// walkNodeHistoryShardsMode is walkNodeHistoryShards routing in mode (routeRead
// or routeIfOpen: a shard it would have to open ends it with errShardNotOpen).
func walkNodeHistoryShardsMode[T any](ts *Store, nid types.NodeID, mode routeMode, opens *storecontract.ReadTally, ask func(*BadgerStore) (T, error), merge func(T, T) T) (T, error) {
	var zero T
	r, err := ts.routeNodeHistory(nid, mode, opens)
	if err != nil {
		return zero, err
	}
	defer r.checkin()
	return walkNodeHistoryRoute(ts, r, mode, opens, ask, merge)
}

// nodeHistoryRoute is where a node's history walk goes: the owner shard,
// checked out until checkin, and the owner's liveness as the walk reads it.
type nodeHistoryRoute struct {
	owner     *BadgerStore
	checkin   func()
	liveHere  bool
	isArchive bool
}

// ownerOnly reports whether the walk asks the owner alone: a node live on an
// event shard without earlier lives elsewhere.
func (r nodeHistoryRoute) ownerOnly(ts *Store) bool {
	return r.liveHere && !r.isArchive && r.owner != ts.refShard
}

// routeNodeHistory routes nid's history walk in mode, each closed shard's open
// charged to opens before it (nil: none).
func (ts *Store) routeNodeHistory(nid types.NodeID, mode routeMode, opens *storecontract.ReadTally) (nodeHistoryRoute, error) {
	store, checkin, isArchive, err := ts.routeNodeShard(nid, mode, opens)
	if err != nil {
		return nodeHistoryRoute{}, err
	}
	_, liveHere, err := nodeCurrentStampsRow(store, nid)
	if err != nil {
		checkin()
		return nodeHistoryRoute{}, err
	}
	liveHere, isArchive = ts.nodeLivesRoute(nid, liveHere, isArchive)
	return nodeHistoryRoute{owner: store, checkin: checkin, liveHere: liveHere, isArchive: isArchive}, nil
}

// walkNodeHistoryRoute asks the owner of r, then the shards its liveness adds,
// and merges the answers; r stays checked out.
func walkNodeHistoryRoute[T any](ts *Store, r nodeHistoryRoute, mode routeMode, opens *storecontract.ReadTally, ask func(*BadgerStore) (T, error), merge func(T, T) T) (T, error) {
	var zero T
	acc, err := ask(r.owner)
	if err != nil {
		return zero, err
	}
	if r.liveHere && !r.isArchive {
		if r.owner == ts.refShard {
			return historyWalkWithArchive(ts, r.owner, mode, opens, acc, ask, merge)
		}
		return acc, nil
	}
	if r.isArchive {
		return historyWalkWithReference(ts, r.owner, acc, ask, merge)
	}
	return historyWalkAnywhere(ts, r.owner, mode, opens, nil, acc, ask, merge)
}

// walkRelHistoryShards is walkNodeHistoryShards for relationships. No moveMu
// (TestRefArchiveReadersSeeMovedEntityOnce).
func walkRelHistoryShards[T any](ts *Store, rid types.RelID, opens *storecontract.ReadTally, ask func(*BadgerStore) (T, error), merge func(T, T) T) (T, error) {
	return walkRelHistoryShardsMode(ts, rid, routeRead, opens, ask, merge)
}

// walkRelHistoryShardsMode is walkNodeHistoryShardsMode for relationships.
func walkRelHistoryShardsMode[T any](ts *Store, rid types.RelID, mode routeMode, opens *storecontract.ReadTally, ask func(*BadgerStore) (T, error), merge func(T, T) T) (T, error) {
	var zero T
	shard, checkin, isArchive, probe, err := ts.routeRelShardFor(rid, mode, opens)
	if err != nil {
		return zero, err
	}
	defer checkin()
	acc, err := ask(shard)
	if err != nil {
		return zero, err
	}
	if probe.err != nil {
		return zero, probe.err
	}
	liveHere := probe.live // the route read the row: no second read
	liveHere, isArchive = ts.relLivesRoute(rid, liveHere, isArchive)
	if liveHere && !isArchive {
		if shard == ts.refShard {
			return historyWalkWithArchive(ts, shard, mode, opens, acc, ask, merge)
		}
		return acc, nil
	}
	if isArchive {
		return historyWalkWithReference(ts, shard, acc, ask, merge)
	}
	return historyWalkAnywhere(ts, shard, mode, opens, relHistoryKeep(rid), acc, ask, merge)
}

// historyWalkWithArchive mirrors nodeHistoryWithArchive /
// relHistoryWithArchive: the owner's answer merged with the archive's.
func historyWalkWithArchive[T any](ts *Store, skip *BadgerStore, mode routeMode, opens *storecontract.ReadTally, acc T, ask func(*BadgerStore) (T, error), merge func(T, T) T) (T, error) {
	var zero T
	ts.refArchiveGapHook()
	archive, archiveCheckin, err := ts.checkoutArchiveFor(mode, opens)
	if err != nil {
		return zero, err
	}
	if archive == nil {
		return acc, nil
	}
	defer archiveCheckin()
	if archive == skip {
		return acc, nil
	}
	other, err := ask(archive)
	if err != nil {
		return zero, err
	}
	return merge(acc, other), nil
}

// historyWalkWithReference mirrors nodeHistoryWithReference /
// relHistoryWithReference: the archive owner's answer merged with the reference
// shard's.
func historyWalkWithReference[T any](ts *Store, skip *BadgerStore, acc T, ask func(*BadgerStore) (T, error), merge func(T, T) T) (T, error) {
	var zero T
	ref, refCheckin, err := ts.checkoutRefShard()
	if err != nil {
		return zero, err
	}
	defer refCheckin()
	if ref == skip {
		return acc, nil
	}
	other, err := ask(ref)
	if err != nil {
		return zero, err
	}
	return merge(acc, other), nil
}

// historyWalkAnywhere mirrors the deleted-entity fan-out of GetNodeHistory /
// GetRelHistory: every shard is asked, no early stop, so errors surface as in
// History.
func historyWalkAnywhere[T any](ts *Store, skip *BadgerStore, mode routeMode, opens *storecontract.ReadTally, keep func(*EventShard) bool, acc T, ask func(*BadgerStore) (T, error), merge func(T, T) T) (T, error) {
	var zero T
	err := ts.forEachHistoryShardMode(skip, nil, mode, opens, keep, func(candidate *BadgerStore) (bool, error) {
		other, err := ask(candidate)
		if err != nil {
			return false, err
		}
		acc = merge(acc, other)
		return false, nil
	})
	if err != nil {
		return zero, err
	}
	return acc, nil
}
