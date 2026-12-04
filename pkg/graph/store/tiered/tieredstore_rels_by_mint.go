package tiered

import (
	"cmp"
	"fmt"
	"slices"
	"sync/atomic"

	snowflake "github.com/bds421/rho-snowflake-2026"
	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

var _ storecontract.AdjacencyDepthCapability = (*Store)(nil)

// Rels by mint (Config.RelsByMint). A relationship whose endpoints
// both live on the reference shard is written, entity and both adjacency
// legs, to the event shard of its ID's mint instant
// (BadgerStore.PutRelationshipCoLocated: the same keys as a same-shard rel,
// one ChangeRelPut). routeRelShard already probes that shard, so every by-ID
// door is unchanged; a cold shard's close frees the legs with its Badger.
//
// Such a rel's row and legs never sit on its start node's shard, which is
// how the delete and repair doors tell it from a split-written one
// (relLegsColocated). Adjacency reads of a reference or archive node fan out
// over the event shards QueryOpts.Depth selects once the store is marked
// (relsByMintMarkerKey), and unite them with the node shard's legacy legs.

// relsByMintMarkerKey is the reference-shard meta entry set by the first open
// with Config.RelsByMint and never cleared: from then on reference and
// archive adjacency reads fan out, whatever later opens configure.
const relsByMintMarkerKey = "rels_by_mint"

type relsByMintState struct {
	enabled   bool          // Config.RelsByMint of this open: steers placement
	fanOut    atomic.Bool   // the store's marker is set: reference-side reads fan out
	fallbacks atomic.Uint64 // candidates placed on the reference shard because their mint shard was cold
}

// loadRelsByMint adopts the marker at open and sets it when this open places
// by mint, durably, before any rel can be placed.
func (ts *Store) loadRelsByMint(enabled bool) error {
	ts.relsByMint.enabled = enabled
	raw, err := ts.refShard.MetaGet(relsByMintMarkerKey)
	if err != nil {
		return fmt.Errorf("graph: read rels-by-mint marker: %w", err)
	}
	if raw == nil && enabled {
		if err := ts.refShard.MetaSetDurable(relsByMintMarkerKey, []byte{1}); err != nil {
			return fmt.Errorf("graph: write rels-by-mint marker: %w", err)
		}
	}
	ts.relsByMint.fanOut.Store(raw != nil || enabled)
	return nil
}

// resetRelsByMint follows a Clear of the reference shard, which wiped the
// marker: an empty store holds no mint rels, so only this open's option
// counts.
func (ts *Store) resetRelsByMint(ref *BadgerStore) error {
	if ts.relsByMint.enabled {
		if err := ref.MetaSetDurable(relsByMintMarkerKey, []byte{1}); err != nil {
			return fmt.Errorf("graph: write rels-by-mint marker: %w", err)
		}
	}
	ts.relsByMint.fanOut.Store(ts.relsByMint.enabled)
	return nil
}

// RelsByMintFallbacks returns how many relationships this open placed on the
// reference shard although Config.RelsByMint applied to them, because the
// event shard of their mint instant was cold. Process-local; 0 without the
// option.
func (ts *Store) RelsByMintFallbacks() uint64 {
	if ts != nil && ts.streams != nil {
		n, _ := foldSum(ts, func(st *Store) (uint64, error) { return st.RelsByMintFallbacks(), nil })
		return n
	}
	if ts == nil {
		return 0
	}
	return ts.relsByMint.fallbacks.Load()
}

// relsByMintCandidate reports whether a new rel r with endpoints on start and
// end goes by mint under this open's option. A Config.RefTypes type does not:
// it stays on the reference shard (Sigma RH-S7).
func (ts *Store) relsByMintCandidate(r *types.Relationship, start, end *BadgerStore) bool {
	return ts.relsByMint.enabled && start == ts.refShard && end == ts.refShard && !ts.refTyped(r)
}

// refTyped reports whether r's type is listed in Config.RefTypes. The type is
// named by the graph's registry; before one is installed no type is listed.
func (ts *Store) refTyped(r *types.Relationship) bool {
	if len(ts.refTypes) == 0 {
		return false
	}
	reg := ts.relTypeNames.Load()
	if reg == nil {
		return false
	}
	return ts.IsReferenceType(reg.Resolve(r.TypeToken().Value()))
}

// coldDayRefTyped reports whether r's type is listed in Config.ColdDayRefTypes.
func (ts *Store) coldDayRefTyped(r *types.Relationship) bool {
	if len(ts.coldDayRefTypes) == 0 {
		return false
	}
	reg := ts.relTypeNames.Load()
	if reg == nil {
		return false
	}
	_, ok := ts.coldDayRefTypes[reg.Resolve(r.TypeToken().Value())]
	return ok
}

// relMintPlacement returns the event shard a new rel r with endpoints on
// start and end is written to, or ok=false for the legacy placement. A cold
// mint shard is ok=false, counted when count is set (the write, not its
// preflight).
func (ts *Store) relMintPlacement(r *types.Relationship, start, end *BadgerStore, count bool) (es *EventShard, ok bool) {
	if !ts.relsByMintCandidate(r, start, end) {
		return nil, false
	}
	es = ts.timestampToEventShardEntry(r.ID().SnowflakeID())
	// Valid-time days take their late rels, the write reopens the shard; a Config.ColdDayRefTypes type does not.
	if es.currentTier() == TierCold && (!ts.calendar || ts.coldDayRefTyped(r)) {
		if count {
			ts.relsByMint.fallbacks.Add(1)
		}
		return nil, false
	}
	return es, true
}

// relCreateOwner is the shard a create of r writes its row to, for
// relCreateCheck (which compares the pointer only): the mint shard when r goes
// by mint, else start.
func (ts *Store) relCreateOwner(r *types.Relationship, start, end *BadgerStore) *BadgerStore {
	es, ok := ts.relMintPlacement(r, start, end, false)
	if !ok {
		return start
	}
	es.shardMu.Lock()
	defer es.shardMu.Unlock()
	if es.store == nil {
		return start
	}
	return es.store
}

// relLegsColocated reports whether the rel whose row is on entity keeps both
// legs there: a same-shard rel, or a mint-placed one (its row is never on its
// start node's shard, a split-written one's always is).
func relLegsColocated(entity, start, end *BadgerStore) bool {
	return start == end || entity != start
}

// mintFanOut reports whether adjacency reads of a node on shard also read the
// mint-placed rels: the store is marked and the node is on the reference side.
func (ts *Store) mintFanOut(shard *BadgerStore) bool {
	if !ts.relsByMint.fanOut.Load() || shard == nil {
		return false
	}
	return shard == ts.refShard || shard == ts.refArchive.Load()
}

// forEachMintShard calls fn with every event shard depth selects that may
// hold a rel of typeToken (0: any type), pinned. A cold one is opened for the
// read (Config.MaxOpenColdShards keeps it).
func (ts *Store) forEachMintShard(depth ShardDepth, typeToken uint16, fn func(*BadgerStore) error) error {
	return ts.forEachMintShardCharged(depth, relShardQuery{tok: typeToken}, nil, fn)
}

// forEachMintShardCharged is forEachMintShard under a read budget (RH list
// R2): each closed shard's open is charged to opens before it (nil: none), and
// once the read's meter refused no further shard is opened. A closed shard
// sealed without a current rel of q's type holds no mint-placed leg of it and
// is neither opened nor checked out (CUTCOST: a typed adjacency read of a
// reference node opened every cold shard), nor is one the shard predicate
// leaves out for q (eventShardsWithRelType; VALIDSTART: the valid-start
// filter).
func (ts *Store) forEachMintShardCharged(depth ShardDepth, q relShardQuery, opens *storecontract.ReadTally, fn func(*BadgerStore) error) error {
	ts.mu.RLock()
	shards := ts.eventShardsWithRelType(depth, q)
	ts.mu.RUnlock()
	for _, es := range shards {
		if ts.sealedBeforeCreated(es) {
			continue // a rollback's created node has no leg on a shard not written since
		}
		s, release, err := es.checkoutMintShard(ts, q, opens)
		if err != nil {
			return err
		}
		if s == nil {
			continue
		}
		err = fn(s)
		release()
		if err != nil {
			return err
		}
	}
	return nil
}

// checkoutMintShard pins es for a mint fan-out under q: the open store as it
// is; a closed shard only when its seal may hold a current rel of q's type
// (0: any) and the shard predicate keeps it for q (sealedWithoutRelFor),
// charged to opens before the open, else nil. A shard is sealed under its lock
// before it closes, so one that closed after the fan-out listed it is judged
// by that seal and not opened for rels it does not hold.
func (es *EventShard) checkoutMintShard(ts *Store, q relShardQuery, opens *storecontract.ReadTally) (*BadgerStore, func(), error) {
	if q.tok != 0 || q.bounded() {
		if err := opens.Exceeded(); err != nil {
			return nil, func() {}, err
		}
		s, release, open, err := es.checkoutOpenStoreForRead(ts)
		if err != nil || open {
			return s, release, err
		}
		if q.tok != 0 && es.sealedWithoutRelType(q.tok) || es.sealedWithoutRelFor(q) {
			return nil, func() {}, nil
		}
	}
	return es.checkoutBudgeted(ts, opens)
}

// mintLegIDs is nid's typed adjacency on an event shard: the legs of its
// mint-placed rels (a split write keys none of a reference node's legs there).
func mintLegIDs(s *BadgerStore, nid types.NodeID, typeToken uint16, incoming bool) []snowflake.ID {
	if incoming {
		return s.IncomingRelIDs(nid.SnowflakeID(), typeToken)
	}
	return s.OutgoingRelIDsOfType(nid.SnowflakeID(), typeToken)
}

// mintLegIDsTallied is mintLegIDs counting in t (nil: nothing) the entries it
// examines before it collects them, and returning the scan's error.
func mintLegIDsTallied(s *BadgerStore, nid types.NodeID, typeToken uint16, incoming bool, t *storecontract.ReadTally) ([]snowflake.ID, error) {
	if incoming {
		return s.IncomingRelIDsMetered(nid.SnowflakeID(), typeToken, t)
	}
	return s.OutgoingRelIDsOfTypeMetered(nid.SnowflakeID(), typeToken, t)
}

// mintRels returns the mint-placed rels of nids on the event shards depth
// selects, resolved on the shard holding their legs.
func (ts *Store) mintRels(nids []types.NodeID, typeToken uint16, incoming bool, depth ShardDepth) (map[types.NodeID][]*types.Relationship, error) {
	return ts.mintRelsTallied(nids, typeToken, incoming, depth, nil, nil)
}

// mintRelsTallied is mintRels under a read budget (RH list R2): each event
// shard's open is charged to t before it, each shard's legs count before they
// are collected, and the bytes of each row decoded before the decode (nil t:
// none), and the shards are bounded by the valid-start filter starts (nil:
// none; forEachMintShardCharged).
func (ts *Store) mintRelsTallied(nids []types.NodeID, typeToken uint16, incoming bool, depth ShardDepth, starts *storecontract.ValidStartRange, t *storecontract.ReadTally) (map[types.NodeID][]*types.Relationship, error) {
	out := make(map[types.NodeID][]*types.Relationship)
	via := directRelReads
	if t != nil {
		via = func(s *BadgerStore) shardRelReads { return meteredShard{s, t} }
	}
	err := ts.forEachMintShardCharged(depth, relShardQuery{tok: typeToken, starts: starts}, t, func(s *BadgerStore) error {
		for _, nid := range nids {
			legs, err := mintLegIDsTallied(s, nid, typeToken, incoming, t)
			if err != nil {
				return err
			}
			for _, id := range legs {
				r, ok, err := relationshipRowVia(s, types.RelID(id), via)
				if err != nil {
					return fmt.Errorf("graph: read relationship %d: %w", id, err)
				}
				if !ok {
					continue // orphan leg: the repair door's business
				}
				if incoming && !relationshipMatchesIncoming(r, nid, typeToken) || !incoming && !relationshipMatchesOutgoing(r, nid, typeToken) {
					continue
				}
				r.Freeze() // as the cross-shard resolver's rows
				out[nid] = append(out[nid], r)
			}
		}
		return nil
	})
	return out, err
}

func relationshipMatchesOutgoing(r *types.Relationship, nid types.NodeID, typeToken uint16) bool {
	if r == nil || r.StartNodeID() != nid {
		return false
	}
	return typeToken == 0 || r.HasTypeTokenRaw(typeToken)
}

// mintDegree counts nid's mint-placed legs on depth's event shards (index
// entries, as BadgerStore's degree).
func (ts *Store) mintDegree(nid types.NodeID, typeToken uint16, incoming bool, depth ShardDepth) (int, error) {
	n := 0
	err := ts.forEachMintShard(depth, typeToken, func(s *BadgerStore) error {
		n += len(mintLegIDs(s, nid, typeToken, incoming))
		return nil
	})
	return n, err
}

// unionRels merges a and b into one ID-sorted slice without duplicates; nil
// when both are empty, as the shard doors answer.
func unionRels(a, b []*types.Relationship) []*types.Relationship {
	if len(b) == 0 {
		return a
	}
	out := append(slices.Clip(a), b...)
	slices.SortFunc(out, func(x, y *types.Relationship) int { return cmp.Compare(x.ID(), y.ID()) })
	return slices.CompactFunc(out, func(x, y *types.Relationship) bool { return x.ID() == y.ID() })
}

// withMintRels adds nids' mint-placed rels (depth) to the per-node rows m of
// the nids that are on the reference side (fan).
func (ts *Store) withMintRels(m map[types.NodeID][]*types.Relationship, fan []types.NodeID, typeToken uint16, incoming bool, depth ShardDepth) (map[types.NodeID][]*types.Relationship, error) {
	if len(fan) == 0 {
		return m, nil
	}
	extra, err := ts.mintRels(fan, typeToken, incoming, depth)
	if err != nil {
		return nil, err
	}
	if len(extra) == 0 {
		return m, nil
	}
	if m == nil {
		m = make(map[types.NodeID][]*types.Relationship, len(extra))
	}
	for nid, rels := range extra {
		m[nid] = unionRels(m[nid], rels)
	}
	return m, nil
}

// connectedRelIDs is every rel ID adjacent to nid, which lives on shard: its
// legs there plus, for a reference-side node, its mint-placed legs on every
// tier (a node delete must see a cold shard's edges, not only the window's).
func (ts *Store) connectedRelIDs(shard *BadgerStore, nid types.NodeID) (out, in []snowflake.ID, err error) {
	raw := nid.SnowflakeID()
	out, in = shard.OutgoingRelIDs(raw), shard.IncomingRelIDs(raw, 0)
	if !ts.mintFanOut(shard) {
		return out, in, nil
	}
	err = ts.forEachMintShard(DepthAll, 0, func(s *BadgerStore) error {
		out = append(out, mintLegIDs(s, nid, 0, false)...)
		in = append(in, mintLegIDs(s, nid, 0, true)...)
		return nil
	})
	return out, in, err
}

// refSideNode reports whether nid lives or lived on the reference side (the
// reference shard or the archive): the nodes whose ex-adjacency a mint shard
// can hold. A closed archive's open is charged to opens before it (nil:
// none; R2-SCANS review finding 1).
func (ts *Store) refSideNode(nid types.NodeID, opens *storecontract.ReadTally) (bool, error) {
	ref, refCheckin, err := ts.checkoutRefShard()
	if err != nil {
		return false, err
	}
	defer refCheckin()
	archive, archiveCheckin, err := ts.checkoutArchiveCharged(opens)
	if err != nil {
		return false, err
	}
	defer archiveCheckin()
	for _, s := range []*BadgerStore{ref, archive} {
		if s == nil {
			continue
		}
		if s.HasNodeID(nid.SnowflakeID()) {
			return true, nil
		}
		if has, err := s.HasNodeHistory(nid); err != nil || has {
			return has, err
		}
	}
	return false, nil
}

// ForEachExAdjacentRelIDByDepth implements store.AdjacencyDepthCapability:
// ForEachExAdjacentRelID with a reference-side node's mint shards limited to
// the tiers depth selects. An ID may repeat.
func (ts *Store) ForEachExAdjacentRelIDByDepth(nid types.NodeID, incoming bool, depth ShardDepth, fn func(types.RelID) bool) error {
	if ts != nil && ts.streams != nil {
		return ts.foldLegIDs(nid, fn, func(st *Store, f func(types.RelID) bool) error {
			return st.ForEachExAdjacentRelIDByDepth(nid, incoming, depth, f)
		})
	}
	return ts.forEachExAdjacentRelIDCharged(nid, incoming, depth, nil, nil, fn)
}

// ForEachExAdjacentRelIDMetered implements store.ExAdjacencyMeteredCapability:
// ForEachExAdjacentRelID charging each closed shard it opens (the archive, the
// event shard of the node's mint time, and for a reference-side node the mint
// shards) to t before the open.
func (ts *Store) ForEachExAdjacentRelIDMetered(nid types.NodeID, incoming bool, t *storecontract.ReadTally, fn func(types.RelID) bool) error {
	if ts != nil && ts.streams != nil {
		return ts.foldLegIDs(nid, fn, func(st *Store, f func(types.RelID) bool) error {
			return st.ForEachExAdjacentRelIDMetered(nid, incoming, t, f)
		})
	}
	return ts.forEachExAdjacentRelIDCharged(nid, incoming, DepthAll, nil, t, fn)
}

// forEachExAdjacentRelIDCharged is ForEachExAdjacentRelIDByDepth under a read
// budget (RH list R2, R2-SCANS): each closed shard's open is charged to opens
// before it (nil: none), and a reference-side node's mint shards are
// bounded by the valid-start filter starts (nil: none; forEachMintShardCharged).
func (ts *Store) forEachExAdjacentRelIDCharged(nid types.NodeID, incoming bool, depth ShardDepth, starts *storecontract.ValidStartRange, opens *storecontract.ReadTally, fn func(types.RelID) bool) error {
	if err := ts.checkOpen(); err != nil {
		return err
	}
	if fn == nil {
		return errNilIterationCallback()
	}
	if err := storecontract.ValidateNodeID(nid); err != nil {
		return err
	}
	if err := validateDepth(depth); err != nil {
		return err
	}
	refSide := false
	if ts.relsByMint.fanOut.Load() {
		var err error
		if refSide, err = ts.refSideNode(nid, opens); err != nil {
			return err
		}
	}
	// A reference-side node's legs on an event shard are rels by mint, its
	// own mint shard's included: those shards are read by depth.
	ids, err := ts.exAdjRelIDsCharged(nid, incoming, !refSide, opens)
	if err != nil {
		return err
	}
	if refSide {
		if err := ts.forEachMintShardCharged(depth, relShardQuery{starts: starts}, opens, func(s *BadgerStore) error {
			return appendExAdjacentIDs(s, nid, incoming, opens, &ids)
		}); err != nil {
			return err
		}
	}
	for _, id := range ids {
		if !fn(id) {
			return nil
		}
	}
	return nil
}

var _ storecontract.AdjacencyValidStartCapability = (*Store)(nil)

// OutgoingRelationshipsValidStart implements
// store.AdjacencyValidStartCapability: OutgoingRelationshipsMetered with a
// reference-side node's mint fan-out leaving out each closed shard whose
// sealed range of relationship starts misses starts (VALIDSTART). The node's
// own shard, the hot shard, every open shard and a shard sealed without a
// range are read.
func (ts *Store) OutgoingRelationshipsValidStart(nid types.NodeID, typeToken uint16, starts storecontract.ValidStartRange, t *storecontract.ReadTally) ([]*types.Relationship, error) {
	if ts != nil && ts.streams != nil {
		return ts.foldLegs(nid, func(st *Store) ([]*types.Relationship, error) {
			return st.OutgoingRelationshipsValidStart(nid, typeToken, starts, t)
		})
	}
	return ts.outgoingRelationshipsTallied(nid, typeToken, DepthAll, &starts, t)
}

// IncomingRelationshipsValidStart is OutgoingRelationshipsValidStart for the
// incoming adjacency.
func (ts *Store) IncomingRelationshipsValidStart(nid types.NodeID, typeToken uint16, starts storecontract.ValidStartRange, t *storecontract.ReadTally) ([]*types.Relationship, error) {
	if ts != nil && ts.streams != nil {
		return ts.foldLegs(nid, func(st *Store) ([]*types.Relationship, error) {
			return st.IncomingRelationshipsValidStart(nid, typeToken, starts, t)
		})
	}
	return ts.incomingRelationshipsTallied(nid, typeToken, DepthAll, &starts, t)
}

// ForEachExAdjacentRelIDValidStart implements
// store.AdjacencyValidStartCapability: ForEachExAdjacentRelIDMetered with a
// reference-side node's mint shards bounded as OutgoingRelationshipsValidStart
// bounds them. A mint shard's ex-adjacency names the rels whose rows it holds
// (the shard that drops a leg records it; a history row's other endpoints are
// recorded on their own shards), so a shard whose starts miss the filter
// holds no version the filter keeps.
func (ts *Store) ForEachExAdjacentRelIDValidStart(nid types.NodeID, incoming bool, starts storecontract.ValidStartRange, t *storecontract.ReadTally, fn func(types.RelID) bool) error {
	if ts != nil && ts.streams != nil {
		return ts.foldLegIDs(nid, fn, func(st *Store, f func(types.RelID) bool) error {
			return st.ForEachExAdjacentRelIDValidStart(nid, incoming, starts, t, f)
		})
	}
	return ts.forEachExAdjacentRelIDCharged(nid, incoming, DepthAll, &starts, t, fn)
}
