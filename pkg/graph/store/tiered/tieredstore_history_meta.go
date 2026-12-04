package tiered

import (
	"cmp"
	"slices"

	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// History temporal metadata (store.TemporalMetaHistoryCapability) across the
// shards, so the graph's historical-pin resolution decodes only the winning
// rows on tiered too. The row set is exactly GetNodeHistory's /
// GetRelHistory's: the same routing (owner shard, archive or reference shard,
// the other shards holding earlier lives), merged by version.

var _ storecontract.TemporalMetaHistoryCapability = (*Store)(nil)

// NodeHistoryTemporalMeta returns the temporal skeleton of every history
// version of nid, ascending by version.
func (ts *Store) NodeHistoryTemporalMeta(nid types.NodeID) ([]storecontract.VersionTemporalMeta, error) {
	if ts != nil && ts.streams != nil {
		return ts.streamOfNode(nid).NodeHistoryTemporalMeta(nid)
	}
	return ts.nodeHistoryTemporalMetaVia(nid, directReads, nil)
}

// nodeHistoryTemporalMetaVia reads through via, charging each closed shard's
// open to opens before it (nil: none; READBUDGET step 6).
func (ts *Store) nodeHistoryTemporalMetaVia(nid types.NodeID, via shardVia, opens *storecontract.ReadTally) ([]storecontract.VersionTemporalMeta, error) {
	if err := ts.checkOpen(); err != nil {
		return nil, err
	}
	if err := storecontract.ValidateNodeID(nid); err != nil {
		return nil, err
	}
	store, checkin, isArchive, err := ts.shardForNodeIDReadCharged(nid, opens)
	if err != nil {
		return nil, err
	}
	defer checkin()
	liveHere, err := nodeRowLiveCharged(store, nid, opens)
	if err != nil {
		return nil, err
	}
	liveHere, isArchive = ts.nodeLivesRoute(nid, liveHere, isArchive)
	return historyAcrossShards(ts, store, liveHere, isArchive, opens, nil, func(s *BadgerStore) ([]storecontract.VersionTemporalMeta, error) {
		return via(s).NodeHistoryTemporalMeta(nid)
	}, mergeHistoryMeta)
}

// RelHistoryTemporalMeta mirrors NodeHistoryTemporalMeta for relationships.
func (ts *Store) RelHistoryTemporalMeta(rid types.RelID) ([]storecontract.VersionTemporalMeta, error) {
	if ts != nil && ts.streams != nil {
		return ts.streamOfRel(rid).RelHistoryTemporalMeta(rid)
	}
	return ts.relHistoryTemporalMetaVia(rid, directRelReads, nil)
}

// relHistoryTemporalMetaVia is nodeHistoryTemporalMetaVia for relationships.
func (ts *Store) relHistoryTemporalMetaVia(rid types.RelID, via relVia, opens *storecontract.ReadTally) ([]storecontract.VersionTemporalMeta, error) {
	if err := ts.checkOpen(); err != nil {
		return nil, err
	}
	if err := storecontract.ValidateRelID(rid); err != nil {
		return nil, err
	}
	shard, checkin, isArchive, err := ts.shardForRelIDReadCharged(rid, opens)
	if err != nil {
		return nil, err
	}
	defer checkin()
	liveHere, err := relRowLiveCharged(shard, rid, opens)
	if err != nil {
		return nil, err
	}
	liveHere, isArchive = ts.relLivesRoute(rid, liveHere, isArchive)
	return historyAcrossShards(ts, shard, liveHere, isArchive, opens, relHistoryKeep(rid), func(s *BadgerStore) ([]storecontract.VersionTemporalMeta, error) {
		return via(s).RelHistoryTemporalMeta(rid)
	}, mergeHistoryMeta)
}

// historyAcrossShards follows GetNodeHistory's routing: a row live on an
// event shard answers alone; live on the reference shard adds the archive;
// archived adds the reference shard; otherwise every history shard is asked.
// merge folds the per-shard answers, the owner's first. The shared tally
// admits shard opens and retained slice headers; merge owns its output buffer.
func historyAcrossShards[T any](ts *Store, owner *BadgerStore, liveHere, isArchive bool, opens *storecontract.ReadTally, keep func(*EventShard) bool,
	fetch func(*BadgerStore) ([]T, error), merge func([][]T, *storecontract.ReadTally) ([]T, error)) ([]T, error) {
	own, err := fetch(owner)
	if err != nil {
		return nil, err
	}
	var parts [][]T
	retain := func(part []T) error {
		if err := opens.Buffer(24); err != nil {
			return err
		}
		parts = append(parts, part)
		if c := historyMetaCopies.Load(); c != nil {
			c.parts.Add(1)
		}
		return nil
	}
	if err := retain(own); err != nil {
		return nil, err
	}
	add := func(s *BadgerStore, release func()) error {
		defer release()
		got, err := fetch(s)
		if err != nil {
			return err
		}
		return retain(got)
	}
	switch {
	case liveHere && !isArchive:
		if owner != ts.refShard {
			return own, nil
		}
		ts.refArchiveGapHook()
		archive, release, err := ts.checkoutArchiveCharged(opens)
		if err != nil {
			return nil, err
		}
		if archive == nil || archive == owner {
			if archive != nil {
				release()
			}
			return own, nil
		}
		if err := add(archive, release); err != nil {
			return nil, err
		}
	case isArchive:
		ref, release, err := ts.checkoutRefShard()
		if err != nil {
			return nil, err
		}
		if ref == owner {
			release()
			return own, nil
		}
		if err := add(ref, release); err != nil {
			return nil, err
		}
	default:
		if err := ts.forEachHistoryShardKeep(owner, nil, opens, keep, func(candidate *BadgerStore) (bool, error) {
			got, err := fetch(candidate)
			if err != nil {
				return false, err
			}
			return false, retain(got)
		}); err != nil {
			return nil, err
		}
	}
	return merge(parts, opens)
}

// mergeHistoryMeta merges per-shard skeletons ascending by version, keeping the
// first source's entry for a version (mergeNodeHistorySources' rule).
func mergeHistoryMeta(parts [][]storecontract.VersionTemporalMeta, tally *storecontract.ReadTally) ([]storecontract.VersionTemporalMeta, error) {
	total := 0
	for _, p := range parts {
		total += len(p)
	}
	if total == 0 {
		return nil, nil
	}
	// The native shards own their temporal blocks. This merge copies only
	// version/pointer pairs, including duplicate versions before deduplication.
	if err := tally.Buffer(16 * total); err != nil {
		return nil, err
	}
	out := make([]storecontract.VersionTemporalMeta, 0, total)
	for _, p := range parts {
		out = append(out, p...)
		if c := historyMetaCopies.Load(); c != nil {
			c.rows.Add(int64(len(p)))
		}
	}
	slices.SortStableFunc(out, func(a, b storecontract.VersionTemporalMeta) int { return cmp.Compare(a.Version, b.Version) })
	deduped := out[:0]
	for i, m := range out {
		if i > 0 && m.Version == deduped[len(deduped)-1].Version {
			continue
		}
		deduped = append(deduped, m)
	}
	return deduped, nil
}
