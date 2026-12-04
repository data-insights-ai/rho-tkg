package tiered

import (
	"errors"

	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

var (
	_ storecontract.ExAdjacencyCapability        = (*Store)(nil)
	_ storecontract.ExAdjacencyMeteredCapability = (*Store)(nil) // R2-SCANS
)

// Ex-adjacency on tiered (store.ExAdjacencyCapability). A node's
// adjacency lives on the shard that holds the node: the out-leg of a
// relationship on its start node's shard (with the entity), the in-leg on its
// end node's shard. The shard that drops a leg of a deleted relationship
// (deleteRelByInfo, DeleteRelEntityAndOut, DeleteRelIncoming) records its
// ex-adjacency there — a move between shards (archive, restore) or a create
// rollback deletes nothing and records none (Remove*Placement) — and
// a history row with other endpoints than the live row records each leg on its
// endpoint's shard (noteHistoryRowLegs). A node may have left the shard it was
// on (deleted, archived), so a read unions every shard the node can have
// lived on: the reference shard, the archive, and the event shard of its
// mint time — plus, for a reference-side node of a store with rels by mint,
// the event shards (ForEachExAdjacentRelIDByDepth).

// exAdjShardsCharged returns the shards nid's adjacency can have lived on,
// pinned; release checks them in. withEvent=false leaves out the event shard of
// nid's mint time (a reference-side node's rels by mint: the caller reads the
// event shards by depth). Under a read budget (RH list R2, R2-SCANS) the open of
// a closed archive or event shard is charged to opens before it (nil: none),
// and a refusal leaves the shard closed.
func (ts *Store) exAdjShardsCharged(nid types.NodeID, withEvent bool, opens *storecontract.ReadTally) (shards []*BadgerStore, release func(), err error) {
	var checkins []func()
	release = func() {
		for _, c := range checkins {
			c()
		}
	}
	ref, refCheckin, err := ts.checkoutRefShard()
	if err != nil {
		return nil, release, err
	}
	shards, checkins = append(shards, ref), append(checkins, refCheckin)
	archive, archiveCheckin, err := ts.checkoutArchiveCharged(opens)
	if err != nil {
		return nil, release, err
	}
	checkins = append(checkins, archiveCheckin)
	if archive != nil {
		shards = append(shards, archive)
	}
	if !withEvent {
		return shards, release, nil
	}
	es := ts.timestampToEventShardEntry(nid.SnowflakeID())
	if es.noRows.Load() {
		return shards, release, nil // closed and empty: it holds no leg, and is not opened
	}
	if err := opens.Exceeded(); err != nil { // a refused read opens no further shard
		return nil, release, err
	}
	// Enumeration only reads keys. A metered read must use the read-only
	// checkout, which refuses any unmeterable cold recovery or index repair.
	event, eventCheckin, err := es.checkoutForReadCharged(ts, opens != nil, opens)
	if err != nil {
		return nil, release, err
	}
	shards, checkins = append(shards, event), append(checkins, eventCheckin)
	return shards, release, nil
}

// ForEachExAdjacentRelID implements store.ExAdjacencyCapability: a
// reference-side node's mint shards of every tier included
// (ForEachExAdjacentRelIDByDepth).
func (ts *Store) ForEachExAdjacentRelID(nid types.NodeID, incoming bool, fn func(types.RelID) bool) error {
	if ts != nil && ts.streams != nil {
		return ts.foldLegIDs(nid, fn, func(st *Store, f func(types.RelID) bool) error { return st.ForEachExAdjacentRelID(nid, incoming, f) })
	}
	return ts.ForEachExAdjacentRelIDByDepth(nid, incoming, DepthAll, fn)
}

// exAdjRelIDsCharged collects nid's ex-adjacency from every shard it can have
// lived on (the shards are checked in before the caller's callback runs),
// charging each closed shard's open to opens before it (nil: none).
func (ts *Store) exAdjRelIDsCharged(nid types.NodeID, incoming, withEvent bool, opens *storecontract.ReadTally) ([]types.RelID, error) {
	shards, release, err := ts.exAdjShardsCharged(nid, withEvent, opens)
	defer release()
	if err != nil {
		return nil, err
	}
	var ids []types.RelID
	for _, s := range shards {
		if err := appendExAdjacentIDs(s, nid, incoming, opens, &ids); err != nil {
			return nil, err
		}
	}
	return ids, nil
}

// NoteExAdjacentRel implements store.ExAdjacencyCapability: each leg on its
// endpoint's shard.
func (ts *Store) NoteExAdjacentRel(id types.RelID, start, end types.NodeID) error {
	if ts != nil && ts.streams != nil {
		return ts.streamOfRel(id).NoteExAdjacentRel(id, start, end)
	}
	if err := ts.checkOpen(); err != nil {
		return err
	}
	if err := storecontract.ValidateRelationshipIndexEntry(start, end, 1, id); err != nil {
		return err
	}
	for _, leg := range []struct {
		node     types.NodeID
		incoming bool
	}{{start, false}, {end, true}} {
		shard, checkin, err := ts.shardForNodeIDChecked(leg.node)
		if err != nil {
			return err
		}
		err = shard.NoteExAdjacentLeg(leg.node, leg.incoming, id)
		checkin()
		if err != nil {
			return err
		}
	}
	return nil
}

// noteHistoryRowLegs records the legs of history row r of rid on its endpoints'
// shards unless the live row names the same endpoints (the rel's own shard has
// already recorded them locally when they differ; this covers an endpoint on
// another shard).
func (ts *Store) noteHistoryRowLegs(rid types.RelID, r *types.Relationship) error {
	cur, err := ts.GetRelationship(rid)
	switch {
	case err == nil && cur.StartNodeID() == r.StartNodeID() && cur.EndNodeID() == r.EndNodeID():
		return nil
	case err != nil && !errors.Is(err, storecontract.ErrRelNotFound):
		return err
	}
	return ts.NoteExAdjacentRel(rid, r.StartNodeID(), r.EndNodeID())
}

// appendExAdjacentIDs accounts for the fan-out's copy separately from the
// shard's native snapshot. Both spend the same read's buffer allowance.
func appendExAdjacentIDs(s *BadgerStore, nid types.NodeID, incoming bool, t *storecontract.ReadTally, ids *[]types.RelID) error {
	var refused error
	err := s.ForEachExAdjacentRelIDMetered(nid, incoming, t, func(id types.RelID) bool {
		if refused = t.Buffer(8); refused != nil {
			return false
		}
		*ids = append(*ids, id)
		return true
	})
	if err != nil {
		return err
	}
	return refused
}
