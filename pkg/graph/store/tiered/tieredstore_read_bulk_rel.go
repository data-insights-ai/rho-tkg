package tiered

import (
	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// Relationship-side bulk queries.
// Mirror layout of the node-side methods in tieredstore_read_bulk.go.

// AllRelationships shares AllNodes's memory caveat: every shard's
// result is materialized before opts.Limit/opts.After apply. ForEachRelID is
// the O(one-shard) streaming alternative (IDs only, no depth filtering).
func (ts *Store) AllRelationships(opts QueryOpts) ([]*types.Relationship, error) {
	if ts != nil && ts.streams != nil {
		return foldQuery(ts, opts, relKey, func(st *Store) ([]*types.Relationship, error) { return st.AllRelationships(opts) })
	}
	if err := ts.checkOpen(); err != nil {
		return nil, err
	}
	if err := validateQueryOpts(opts); err != nil {
		return nil, err
	}
	ts.mu.RLock()
	eventShards := ts.relShardsToRead(opts.Depth, relQueryOf(0, opts))
	ts.mu.RUnlock()

	move := ts.lockMoveRead() // a node moved mid-read would show twice or not at all
	defer move.unlock()
	ref, refCheckin, err := ts.checkoutRefShard()
	if err != nil {
		return nil, err
	}
	refRels, err := ref.AllRelationships(stripDepth(opts))
	refCheckin()
	if err != nil {
		return nil, err
	}

	// refArchive parity: see AllNodes; DepthAll only.
	var archiveRels []*types.Relationship
	if opts.Depth == DepthAll {
		ts.refArchiveGapHook()
		archive, archiveCheckin, archiveErr := ts.checkoutArchive()
		if archiveErr != nil {
			return nil, archiveErr
		}
		if archive != nil {
			archiveRels, err = archive.AllRelationships(stripDepth(opts))
			archiveCheckin()
			if err != nil {
				return nil, err
			}
		}
	}
	move.unlock()

	type result struct {
		rels []*types.Relationship
		err  error
	}
	results := make([]result, len(eventShards))
	queryEventShards(eventShards, func(i int, es *EventShard) {
		store, release, err := es.checkoutStoreReadOnly(ts)
		if err != nil {
			results[i].err = err
			return
		}
		defer release()
		results[i].rels, results[i].err = store.AllRelationships(stripDepth(opts))
	})

	var slices [][]*types.Relationship
	if len(refRels) > 0 {
		slices = append(slices, refRels)
	}
	if len(archiveRels) > 0 {
		slices = append(slices, archiveRels)
	}
	for _, r := range results {
		if r.err != nil {
			return nil, r.err
		}
		if len(r.rels) > 0 {
			slices = append(slices, r.rels)
		}
	}

	merged := mergeRelSlices(slices)
	return applyRelPagination(merged, opts), nil
}

func (ts *Store) RelationshipCount() (int, error) {
	if ts != nil && ts.streams != nil {
		return foldSum(ts, func(st *Store) (int, error) { return st.RelationshipCount() })
	}
	if err := ts.checkOpen(); err != nil {
		return 0, err
	}
	ts.mu.RLock()
	eventShards := ts.eventShardsToRead(DepthAll)
	ts.mu.RUnlock()

	total := 0
	move := ts.lockMoveRead() // a node moved mid-read would show twice or not at all
	defer move.unlock()
	ref, refCheckin, err := ts.checkoutRefShard()
	if err != nil {
		return 0, err
	}
	n, err := ref.RelationshipCount()
	refCheckin()
	if err != nil {
		return 0, err
	}
	total += n

	// refArchive parity: archived rels count toward the public total.
	ts.refArchiveGapHook()
	archive, archiveCheckin, archiveErr := ts.checkoutArchive()
	if archiveErr != nil {
		return 0, archiveErr
	}
	if archive != nil {
		ar, err := archive.RelationshipCount()
		archiveCheckin()
		if err != nil {
			return 0, err
		}
		total += ar
	}
	move.unlock()

	type result struct {
		count int
		err   error
	}
	results := make([]result, len(eventShards))
	queryEventShards(eventShards, func(i int, es *EventShard) {
		// A closed shard answers from the counts it recorded on its way out,
		// rather than being reopened to add up numbers it already knew.
		if n, ok := es.countFromCache(func(c *shardCounts) int { return c.rels }); ok {
			results[i].count = n
			return
		}
		store, release, err := es.checkoutStoreReadOnly(ts)
		if err != nil {
			results[i].err = err
			return
		}
		defer release()
		results[i].count, results[i].err = store.RelationshipCount()
	})
	for _, r := range results {
		if r.err != nil {
			return 0, r.err
		}
		total += r.count
	}
	return total, nil
}

func (ts *Store) RelCountByType(token uint16) (int, error) {
	if ts != nil && ts.streams != nil {
		return foldSum(ts, func(st *Store) (int, error) { return st.RelCountByType(token) })
	}
	return ts.RelCountByTypeMetered(token, nil)
}

// RelCountByTypeMetered is RelCountByType under a read budget
// (storecontract.MemberCountMeteredCapability), charged as
// NodeCountByLabelMetered. A nil t is RelCountByType.
func (ts *Store) RelCountByTypeMetered(token uint16, t *storecontract.ReadTally) (int, error) {
	if ts != nil && ts.streams != nil {
		return foldSum(ts, func(st *Store) (int, error) { return st.RelCountByTypeMetered(token, t) })
	}
	if err := ts.checkOpen(); err != nil {
		return 0, err
	}
	if err := storecontract.ValidateRelTypeToken(token); err != nil {
		return 0, err
	}
	ts.mu.RLock()
	eventShards := ts.eventShardsToRead(DepthAll)
	ts.mu.RUnlock()

	total := 0
	move := ts.lockMoveRead() // a node moved mid-read would show twice or not at all
	defer move.unlock()
	ref, refCheckin, err := ts.checkoutRefShard()
	if err != nil {
		return 0, err
	}
	n, err := ref.RelCountByType(token)
	refCheckin()
	if err != nil {
		return 0, err
	}
	total += n

	// refArchive parity: archived rels of this type count toward total.
	ts.refArchiveGapHook()
	archive, archiveCheckin, archiveErr := ts.checkoutArchiveCharged(t)
	if archiveErr != nil {
		return 0, archiveErr
	}
	if archive != nil {
		an, err := archive.RelCountByType(token)
		archiveCheckin()
		if err != nil {
			return 0, err
		}
		total += an
	}
	move.unlock()

	type result struct {
		count int
		err   error
	}
	results := make([]result, len(eventShards))
	queryEventShards(eventShards, func(i int, es *EventShard) {
		// A closed shard answers from the counts it recorded on its way out,
		// rather than being reopened to add up numbers it already knew.
		if n, ok := es.countFromCache(func(c *shardCounts) int { return c.byRelType[token] }); ok {
			results[i].count = n
			return
		}
		store, release, err := es.checkoutBudgeted(ts, t)
		if err != nil {
			results[i].err = err
			return
		}
		defer release()
		results[i].count, results[i].err = store.RelCountByType(token)
	})
	for _, r := range results {
		if r.err != nil {
			return 0, r.err
		}
		total += r.count
	}
	return total, nil
}

// AllRelIDs mirrors AllRelationships's memory caveat — see
// AllNodes's doc comment (tieredstore_read_bulk.go) for the full writeup.
func (ts *Store) AllRelIDs(opts QueryOpts) ([]types.RelID, error) {
	if ts != nil && ts.streams != nil {
		return foldQuery(ts, opts, relIDKey, func(st *Store) ([]types.RelID, error) { return st.AllRelIDs(opts) })
	}
	if err := ts.checkOpen(); err != nil {
		return nil, err
	}
	if err := validateQueryOpts(opts); err != nil {
		return nil, err
	}
	ts.mu.RLock()
	eventShards := ts.relShardsToRead(opts.Depth, relQueryOf(0, opts))
	ts.mu.RUnlock()

	move := ts.lockMoveRead() // a node moved mid-read would show twice or not at all
	defer move.unlock()
	ref, refCheckin, err := ts.checkoutRefShard()
	if err != nil {
		return nil, err
	}
	refTyped, err := ref.AllRelIDs(stripDepth(opts))
	refCheckin()
	if err != nil {
		return nil, err
	}
	refIDs := refTyped

	// refArchive parity: see AllNodeIDs above. Depth-gated to DepthAll.
	var archiveIDs []types.RelID
	if opts.Depth == DepthAll {
		ts.refArchiveGapHook()
		archive, archiveCheckin, archiveErr := ts.checkoutArchive()
		if archiveErr != nil {
			return nil, archiveErr
		}
		if archive != nil {
			typed, err := archive.AllRelIDs(stripDepth(opts))
			archiveCheckin()
			if err != nil {
				return nil, err
			}
			archiveIDs = typed
		}
	}
	move.unlock()

	type result struct {
		ids []types.RelID
		err error
	}
	results := make([]result, len(eventShards))
	queryEventShards(eventShards, func(i int, es *EventShard) {
		store, release, err := es.checkoutStoreReadOnly(ts)
		if err != nil {
			results[i].err = err
			return
		}
		defer release()
		typed, err := store.AllRelIDs(stripDepth(opts))
		results[i].ids = typed
		results[i].err = err
	})

	var slices [][]types.RelID
	if len(refIDs) > 0 {
		slices = append(slices, refIDs)
	}
	if len(archiveIDs) > 0 {
		slices = append(slices, archiveIDs)
	}
	for _, r := range results {
		if r.err != nil {
			return nil, r.err
		}
		if len(r.ids) > 0 {
			slices = append(slices, r.ids)
		}
	}

	merged := mergeRelIDSlices(slices)
	return applyRelIDPagination(merged, opts), nil
}

func (ts *Store) ForEachRelID(fn func(types.RelID) bool) error {
	if ts != nil && ts.streams != nil {
		return foldEach(ts, fn, func(st *Store, f func(types.RelID) bool) error { return st.ForEachRelID(f) })
	}
	ts.noteTypeScan("ForEachRelID")
	if err := ts.checkOpen(); err != nil {
		return err
	}
	if fn == nil {
		return errNilIterationCallback()
	}
	// Reference and archive IDs are collected under one moveMu read hold and
	// emitted after it (fn may call back), so a moved entity is emitted once.
	ids := make([]types.RelID, 0)
	collect := func(id types.RelID) bool {
		ids = append(ids, id)
		return true
	}
	move := ts.lockMoveRead()
	defer move.unlock()
	ref, refCheckin, err := ts.checkoutRefShard()
	if err != nil {
		return err
	}
	err = ref.ForEachRelID(collect)
	refCheckin()
	if err != nil {
		return err
	}

	// Archive shard (cold-start safe + Close race-free via checkoutArchive).
	ts.refArchiveGapHook()
	archive, archiveCheckin, archiveErr := ts.checkoutArchive()
	if archiveErr != nil {
		return archiveErr
	}
	if archive != nil {
		err := archive.ForEachRelID(collect)
		archiveCheckin()
		if err != nil {
			return err
		}
	}
	move.unlock()
	for _, id := range ids {
		if !fn(id) {
			return nil
		}
	}

	ts.mu.RLock()
	shards := ts.eventShardsToRead(DepthAll)
	ts.mu.RUnlock()

	for _, es := range shards {
		store, release, err := es.checkoutStoreReadOnly(ts)
		if err != nil {
			return err
		}
		ids = ids[:0]
		err = store.ForEachRelID(func(id types.RelID) bool {
			ids = append(ids, id)
			return true
		})
		release()
		if err != nil {
			return err
		}
		for _, id := range ids {
			if !fn(id) {
				return nil
			}
		}
	}
	return nil
}
