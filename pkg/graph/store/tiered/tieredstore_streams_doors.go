package tiered

// The router's doors that fold over the streams or split a call by stream.

import (
	"cmp"
	"errors"
	"fmt"
	"reflect"
	"slices"

	snowflake "github.com/bds421/rho-snowflake-2026"
	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/badger"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// --- Folds ---

// foldSlice joins every stream's answer, in stream order.
func foldSlice[T any](ts *Store, read func(*Store) ([]T, error)) ([]T, error) {
	var out []T
	for _, st := range ts.streams {
		rows, err := read(st)
		if err != nil {
			return nil, err
		}
		out = append(out, rows...)
	}
	return out, nil
}

// foldQuery is a query with opts over every stream, answered as one store
// answers it: each stream's rows, which come in the order of their IDs, merged
// in that order, the first opts.Limit of them kept.
func foldQuery[T any](ts *Store, opts QueryOpts, id func(T) uint64, read func(*Store) ([]T, error)) ([]T, error) {
	parts := make([][]T, 0, len(ts.streams))
	for _, st := range ts.streams {
		rows, err := read(st)
		if err != nil {
			return nil, err
		}
		if len(rows) > 0 {
			parts = append(parts, rows)
		}
	}
	out := mergeSortedSlices(parts, func(a, b T) bool { return id(a) < id(b) })
	if opts.Limit > 0 && len(out) > opts.Limit {
		out = out[:opts.Limit]
	}
	return out, nil
}

// lowestIDs puts rows in the order of their IDs and keeps the first limit; all when limit is 0.
func lowestIDs[T any](rows []T, limit int, id func(T) uint64) []T {
	slices.SortFunc(rows, func(a, b T) int { return cmp.Compare(id(a), id(b)) })
	if limit > 0 && len(rows) > limit {
		rows = rows[:limit]
	}
	return rows
}

// foldIDs joins every stream's answer in the order of the IDs, as one store lists them.
func foldIDs[T any](ts *Store, id func(T) uint64, read func(*Store) ([]T, error)) ([]T, error) {
	out, err := foldSlice(ts, read)
	return lowestIDs(out, 0, id), err
}

func nodeKey(n *types.Node) uint64                          { return uint64(n.ID()) }
func relKey(r *types.Relationship) uint64                   { return uint64(r.ID()) }
func nodeIDKey(id types.NodeID) uint64                      { return uint64(id) }
func relIDKey(id types.RelID) uint64                        { return uint64(id) }
func candidateKey(c storecontract.ValidEndCandidate) uint64 { return uint64(c.ID) }

// foldSum adds every stream's count.
func foldSum[N int | int64 | uint64](ts *Store, read func(*Store) (N, error)) (N, error) {
	var n N
	for _, st := range ts.streams {
		m, err := read(st)
		if err != nil {
			return 0, err
		}
		n += m
	}
	return n, nil
}

// foldEach runs walk on each stream in turn until fn stops.
func foldEach[T any](ts *Store, fn func(T) bool, walk func(*Store, func(T) bool) error) error {
	stop := false
	for _, st := range ts.streams {
		if err := walk(st, func(v T) bool { stop = !fn(v); return !stop }); err != nil || stop {
			return err
		}
	}
	return nil
}

// foldEach2 is foldEach for a walk that hands an ID and its first stamp.
func foldEach2[T any](ts *Store, fn func(T, types.Instant) bool, walk func(*Store, func(T, types.Instant) bool) error) error {
	stop := false
	for _, st := range ts.streams {
		if err := walk(st, func(v T, at types.Instant) bool { stop = !fn(v, at); return !stop }); err != nil || stop {
			return err
		}
	}
	return nil
}

// foldPage2 is a page of up to limit members after a cursor: every stream's
// page, the lowest IDs handed to fn in ID order.
func foldPage2[T ~uint64 | ~int64](ts *Store, limit int, fn func(T, types.Instant) bool, page func(*Store, func(T, types.Instant) bool) error) error {
	type member struct {
		id T
		at types.Instant
	}
	var all []member
	for _, st := range ts.streams {
		if err := page(st, func(id T, at types.Instant) bool { all = append(all, member{id, at}); return true }); err != nil {
			return err
		}
	}
	slices.SortFunc(all, func(a, b member) int { return cmp.Compare(a.id, b.id) })
	if limit > 0 && len(all) > limit {
		all = all[:limit]
	}
	for _, m := range all {
		if !fn(m.id, m.at) {
			return nil
		}
	}
	return nil
}

// sumStats adds parts field by field: numbers add, nested structs fold,
// slices join, any other field keeps the first part's value.
func sumStats[T any](parts []T) T {
	var out T
	if len(parts) == 0 {
		return out
	}
	o := reflect.ValueOf(&out).Elem()
	o.Set(reflect.ValueOf(parts[0]))
	for _, p := range parts[1:] {
		addValue(o, reflect.ValueOf(p))
	}
	return out
}

func addValue(dst, src reflect.Value) {
	switch dst.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		dst.SetInt(dst.Int() + src.Int())
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		dst.SetUint(dst.Uint() + src.Uint())
	case reflect.Float32, reflect.Float64:
		dst.SetFloat(dst.Float() + src.Float())
	case reflect.Struct:
		for i := 0; i < dst.NumField(); i++ {
			if dst.Field(i).CanSet() {
				addValue(dst.Field(i), src.Field(i))
			}
		}
	case reflect.Slice:
		dst.Set(reflect.AppendSlice(dst, src))
	}
}

// foldStats sums every stream's stats.
func foldStats[T any](ts *Store, read func(*Store) T) T {
	parts := make([]T, 0, len(ts.streams))
	for _, st := range ts.streams {
		parts = append(parts, read(st))
	}
	return sumStats(parts)
}

// foldStatsErr is foldStats for a read that can fail.
func foldStatsErr[T any](ts *Store, read func(*Store) (T, error)) (T, error) {
	parts := make([]T, 0, len(ts.streams))
	for _, st := range ts.streams {
		p, err := read(st)
		if err != nil {
			var zero T
			return zero, err
		}
		parts = append(parts, p)
	}
	return sumStats(parts), nil
}

// --- Reads by ID, split by stream ---

func (ts *Store) sGetNodesByIDsMetered(ids []types.NodeID, t *storecontract.ReadTally) ([]*types.Node, error) {
	if st, ok := oneStream(ts, ids, ts.streamOfNode); ok {
		return st.GetNodesByIDsMetered(ids, t)
	}
	var out []*types.Node
	for _, id := range ids {
		rows, err := ts.streamOfNode(id).GetNodesByIDsMetered([]types.NodeID{id}, t)
		if err != nil {
			return nil, err
		}
		out = append(out, rows...)
	}
	return out, nil
}

func (ts *Store) sGetRelationshipsByIDsMetered(ids []types.RelID, t *storecontract.ReadTally) ([]*types.Relationship, error) {
	if st, ok := oneStream(ts, ids, ts.streamOfRel); ok {
		return st.GetRelationshipsByIDsMetered(ids, t)
	}
	var out []*types.Relationship
	for _, id := range ids {
		rows, err := ts.streamOfRel(id).GetRelationshipsByIDsMetered([]types.RelID{id}, t)
		if err != nil {
			return nil, err
		}
		out = append(out, rows...)
	}
	return out, nil
}

// lendSplit fills out[i] for ids[i], each stream lending its own IDs in order.
func lendSplit[I any, R any](ts *Store, ids []I, out []R, of func(I) *Store, lend func(*Store, []I, []R) error) error {
	if len(out) < len(ids) {
		return fmt.Errorf("%w: out holds %d of %d", storecontract.ErrInvalidStoreMutation, len(out), len(ids))
	}
	if st, ok := oneStream(ts, ids, of); ok {
		return lend(st, ids, out)
	}
	for _, st := range ts.streams {
		var at []int
		var sub []I
		for i, id := range ids {
			if of(id) == st {
				at = append(at, i)
				sub = append(sub, id)
			}
		}
		if len(sub) == 0 {
			continue
		}
		got := make([]R, len(sub))
		if err := lend(st, sub, got); err != nil {
			return err
		}
		for j, i := range at {
			out[i] = got[j]
		}
	}
	return nil
}

// splitIDs hands each stream its share of ids, in their order.
func splitIDs[I any](ts *Store, ids []I, of func(I) *Store, fn func(*Store, []I) error) error {
	for _, st := range ts.streams {
		var sub []I
		for _, id := range ids {
			if of(id) == st {
				sub = append(sub, id)
			}
		}
		if len(sub) == 0 {
			continue
		}
		if err := fn(st, sub); err != nil {
			return err
		}
	}
	return nil
}

// --- Adjacency: the node's own stream and the streams its stub marks ---

func (ts *Store) foldLegs(nid types.NodeID, read func(*Store) ([]*types.Relationship, error)) ([]*types.Relationship, error) {
	sts, err := ts.streamsOf(nid)
	if err != nil {
		return nil, err
	}
	parts := make([][]*types.Relationship, 0, len(sts))
	for _, st := range sts {
		rows, err := read(st)
		if err != nil {
			return nil, err
		}
		if len(rows) > 0 {
			parts = append(parts, rows)
		}
	}
	// Each stream lists a node's relationships in the order of their IDs; so does the fold.
	return mergeRelSlices(parts), nil
}

func (ts *Store) foldLegCount(nid types.NodeID, read func(*Store) (int, error)) (int, error) {
	sts, err := ts.streamsOf(nid)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, st := range sts {
		m, err := read(st)
		if err != nil {
			return 0, err
		}
		n += m
	}
	return n, nil
}

func (ts *Store) foldLegIDs(nid types.NodeID, fn func(types.RelID) bool, walk func(*Store, func(types.RelID) bool) error) error {
	sts, err := ts.streamsOf(nid)
	if err != nil {
		return err
	}
	stop := false
	for _, st := range sts {
		if err := walk(st, func(id types.RelID) bool { stop = !fn(id); return !stop }); err != nil || stop {
			return err
		}
	}
	return nil
}

// foldLegsForNodes is a read of several nodes' relationships, node by node.
func (ts *Store) foldLegsForNodes(ids []types.NodeID, read func(*Store, types.NodeID) ([]*types.Relationship, error)) (map[types.NodeID][]*types.Relationship, error) {
	out := make(map[types.NodeID][]*types.Relationship, len(ids))
	for _, id := range ids {
		rows, err := ts.foldLegs(id, func(st *Store) ([]*types.Relationship, error) { return read(st, id) })
		if err != nil {
			return nil, err
		}
		if len(rows) > 0 {
			out[id] = rows
		}
	}
	return out, nil
}

// sEachByStart merges the reads of a node's relationships by (start, ID) of
// its own stream and the streams its stub marks, each read as the stream's own.
func (ts *Store) sEachByStart(nid types.NodeID, typeToken uint16, incoming bool, starts storecontract.ValidStartRange, descending bool, t *storecontract.ReadTally, named bool, fn func(*byStartRead, badger.AdjacentByStartRow) bool) error {
	if !ts.home().adjByStart {
		return storecontract.ErrAdjacencyByValidStartUnsupported
	}
	if typeToken == 0 {
		return fmt.Errorf("%w: a relationship type is required", storecontract.ErrAdjacencyByValidStartUnsupported)
	}
	if err := storecontract.ValidateNodeID(nid); err != nil {
		return err
	}
	if starts.From > starts.To {
		return nil
	}
	sts, err := ts.streamsOf(nid)
	if err != nil {
		return err
	}
	its := make([]*byStartIter, 0, len(sts))
	for _, st := range sts {
		if err := st.checkOpen(); err != nil {
			return err
		}
		rd := &byStartRead{ts: st, nid: nid, tok: typeToken, incoming: incoming, desc: descending, t: t}
		if named {
			rd.named = map[types.RelID]storecontract.AdjacentEnd{}
		}
		if it := rd.iter(starts); it != nil {
			its = append(its, it)
		}
	}
	for {
		var best *byStartIter
		var bestSrc *byStartSource
		for _, it := range its {
			src, err := it.head()
			if err != nil {
				return err
			}
			if src != nil && (bestSrc == nil || it.rd.before(src.row(), bestSrc.row())) {
				best, bestSrc = it, src
			}
		}
		if bestSrc == nil {
			return nil
		}
		if !fn(best.rd, bestSrc.pop()) {
			return nil
		}
	}
}

// --- Writes split or checked by stream ---

// sDeleteNode deletes nid in its own stream once no other stream holds a leg
// of it, as the store refuses a node with relationships.
func (ts *Store) sDeleteNode(nid types.NodeID, del func(*Store) error) error {
	sts, err := ts.streamsOf(nid)
	if err != nil {
		return err
	}
	for _, st := range sts[1:] {
		out, err := st.OutgoingRelationships(nid, 0)
		if err != nil {
			return err
		}
		in, err := st.IncomingRelationships(nid, 0)
		if err != nil {
			return err
		}
		if len(out) != 0 || len(in) != 0 {
			return fmt.Errorf("%w: node %d has connected relationships", ErrInvalidStoreMutation, nid)
		}
	}
	return del(sts[0])
}

// sDeleteNodeWith deletes nid and relationships of it in nid's own stream; a
// delete that would reach another stream is refused by name.
func (ts *Store) sDeleteNodeWith(door string, nid types.NodeID, rels []types.RelID, del func(*Store) error) error {
	sts, err := ts.streamsOf(nid)
	if err != nil {
		return err
	}
	for _, id := range rels {
		if ts.streamOfRel(id) != sts[0] {
			return refuseStreams(door + " (a relationship in another stream)")
		}
	}
	if len(sts) > 1 {
		return refuseStreams(door + " (legs in another stream)")
	}
	return del(sts[0])
}

// sPutRels writes a batch that lies in one stream; a batch over two or more
// is refused by name, as no write spans streams.
func (ts *Store) sPutRels(door string, rels []*types.Relationship, put func(*Store) error) error {
	st, ok := oneStream(ts, rels, func(r *types.Relationship) *Store {
		if r == nil {
			return ts.home()
		}
		return ts.streamOfRel(r.ID())
	})
	if !ok {
		return refuseStreams(door + " (a batch over several streams)")
	}
	for _, r := range rels {
		if r != nil {
			if err := ts.noteLegs(r); err != nil {
				return err
			}
		}
	}
	return put(st)
}

// sPutNodes writes a batch that lies in one stream.
func (ts *Store) sPutNodes(door string, nodes []*types.Node, put func(*Store) error) error {
	st, ok := oneStream(ts, nodes, func(n *types.Node) *Store {
		if n == nil {
			return ts.home()
		}
		return ts.streamOfNode(n.ID())
	})
	if !ok {
		return refuseStreams(door + " (a batch over several streams)")
	}
	return put(st)
}

// sBatchIDs runs a batch of IDs that lie in one stream.
func sBatchIDs[I any](ts *Store, door string, ids []I, of func(I) *Store, run func(*Store) error) error {
	st, ok := oneStream(ts, ids, of)
	if !ok {
		return refuseStreams(door + " (a batch over several streams)")
	}
	return run(st)
}

// sNodesValidEnd folds NodesByLabelAndPropertyKeysValidEnd, its probes kept
// beside their nodes.
func (ts *Store) sNodesValidEnd(labelToken uint16, key string, valueKeys []string, opts QueryOpts) ([]*types.Node, []storecontract.ValidEndProbe, error) {
	type pair struct {
		n *types.Node
		p storecontract.ValidEndProbe
	}
	pairs, err := foldQuery(ts, opts, func(p pair) uint64 { return uint64(p.n.ID()) }, func(st *Store) ([]pair, error) {
		nodes, probes, err := st.NodesByLabelAndPropertyKeysValidEnd(labelToken, key, valueKeys, opts)
		if err != nil {
			return nil, err
		}
		out := make([]pair, len(nodes))
		for i := range nodes {
			out[i].n = nodes[i]
			if i < len(probes) {
				out[i].p = probes[i]
			}
		}
		return out, nil
	})
	if err != nil {
		return nil, nil, err
	}
	nodes := make([]*types.Node, len(pairs))
	probes := make([]storecontract.ValidEndProbe, len(pairs))
	for i, p := range pairs {
		nodes[i], probes[i] = p.n, p.p
	}
	return nodes, probes, nil
}

// sNodeIDsByKeys folds NodeIDsByLabelAndPropertyKeys; complete when every
// stream's answer is.
func (ts *Store) sNodeIDsByKeys(labelToken uint16, key string, valueKeys []string, opts QueryOpts) ([]types.NodeID, bool, error) {
	all := true
	ids, err := foldQuery(ts, opts, nodeIDKey, func(st *Store) ([]types.NodeID, error) {
		ids, ok, err := st.NodeIDsByLabelAndPropertyKeys(labelToken, key, valueKeys, opts)
		all = all && ok
		return ids, err
	})
	return ids, all, err
}

// sNodeIDsPage folds NodeIDsByLabelAndPropertiesPage: the n lowest IDs after
// the cursor; more when a stream had more or the fold cut its rows.
func (ts *Store) sNodeIDsPage(labelToken uint16, values map[string]any, after types.NodeID, n int, depth storecontract.ShardDepth) ([]types.NodeID, bool, bool, error) {
	all, more := true, false
	ids, err := foldSlice(ts, func(st *Store) ([]types.NodeID, error) {
		ids, ok, m, err := st.NodeIDsByLabelAndPropertiesPage(labelToken, values, after, n, depth)
		all, more = all && ok, more || m
		return ids, err
	})
	if err != nil {
		return nil, false, false, err
	}
	more = more || n > 0 && len(ids) > n
	return lowestIDs(ids, n, nodeIDKey), all, more, nil
}

// sPrune folds PruneRelTypeTemporalCandidates over each stream's share.
func (ts *Store) sPrune(relType uint16, ids []types.RelID, opts QueryOpts) ([]types.RelID, bool) {
	var out []types.RelID
	pruned := false
	_ = splitIDs(ts, ids, ts.streamOfRel, func(st *Store, sub []types.RelID) error {
		kept, ok := st.PruneRelTypeTemporalCandidates(relType, sub, opts)
		if !ok {
			kept = sub
		}
		pruned = pruned || ok
		out = append(out, kept...)
		return nil
	})
	if !pruned {
		return ids, false
	}
	return out, true
}

// sRangeCardinality adds every stream's count; known when every stream's is.
func (ts *Store) sRangeCardinality(read func(*Store) (int64, bool, error)) (int64, bool, error) {
	var n int64
	for _, st := range ts.streams {
		m, ok, err := read(st)
		if err != nil || !ok {
			return 0, false, err
		}
		n += m
	}
	return n, true, nil
}

// sCommitFloor is the highest commit floor of the streams.
func (ts *Store) sCommitFloor() (types.Instant, error) {
	var floor types.Instant
	for _, st := range ts.streams {
		f, err := st.StoredCommitFloor()
		if err != nil {
			return 0, err
		}
		floor = max(floor, f)
	}
	return floor, nil
}

// sMemoryStats sums the streams' memory, the process-wide encoders once.
func (ts *Store) sMemoryStats() ShardMemoryStats {
	st := foldStats(ts, (*Store).MemoryStats)
	st.ZSTDEncoders = badger.ZSTDEncoderBytes()
	return st
}

// sRecover joins every stream's background error.
func (ts *Store) sRecover() error {
	var errs []error
	for _, st := range ts.streams {
		errs = append(errs, st.RecoverBackgroundError())
	}
	return errors.Join(errs...)
}

// sClear empties every stream and the stub cache.
func (ts *Store) sClear() error {
	err := ts.all((*Store).Clear)
	ts.dropLegCache()
	return err
}

// sClose closes every stream.
func (ts *Store) sClose() error {
	var errs []error
	for _, st := range ts.streams {
		errs = append(errs, st.Close())
	}
	return errors.Join(errs...)
}

// --- Read snapshot: each stream's own, opened on its first read ---

type streamsSnapshot struct {
	ts    *Store
	subs  []storecontract.ReadSnapshot
	tally *storecontract.ReadTally
}

func (r *streamsSnapshot) of(raw snowflake.ID) storecontract.ReadSnapshot {
	st := r.ts.streamOfRaw(raw)
	for i, s := range r.ts.streams {
		if s == st {
			if r.subs[i] == nil {
				r.subs[i] = s.NewReadSnapshot()
				if r.tally != nil {
					r.subs[i].(storecontract.ReadSnapshotMeterCapability).MeterReads(r.tally)
				}
			}
			return r.subs[i]
		}
	}
	return nil
}

func (r *streamsSnapshot) MeterReads(t *storecontract.ReadTally) {
	r.tally = t
	for _, s := range r.subs {
		if s != nil {
			s.(storecontract.ReadSnapshotMeterCapability).MeterReads(t)
		}
	}
}

func (r *streamsSnapshot) GetNode(id types.NodeID) (*types.Node, error) {
	return r.of(id.SnowflakeID()).GetNode(id)
}

func (r *streamsSnapshot) LendNode(id types.NodeID) (*types.Node, error) {
	return r.of(id.SnowflakeID()).(storecontract.ReadSnapshotLendCapability).LendNode(id)
}

func (r *streamsSnapshot) GetRelationship(id types.RelID) (*types.Relationship, error) {
	return r.of(id.SnowflakeID()).GetRelationship(id)
}

func (r *streamsSnapshot) LendRelationship(id types.RelID) (*types.Relationship, error) {
	return r.of(id.SnowflakeID()).(storecontract.ReadSnapshotLendCapability).LendRelationship(id)
}

func (r *streamsSnapshot) HasNodeHistory(id types.NodeID) (bool, error) {
	return r.of(id.SnowflakeID()).HasNodeHistory(id)
}

func (r *streamsSnapshot) HasRelHistory(id types.RelID) (bool, error) {
	return r.of(id.SnowflakeID()).HasRelHistory(id)
}

func (r *streamsSnapshot) NodeHistoryTemporalMeta(id types.NodeID) ([]storecontract.VersionTemporalMeta, error) {
	return r.of(id.SnowflakeID()).NodeHistoryTemporalMeta(id)
}

func (r *streamsSnapshot) RelHistoryTemporalMeta(id types.RelID) ([]storecontract.VersionTemporalMeta, error) {
	return r.of(id.SnowflakeID()).RelHistoryTemporalMeta(id)
}

func (r *streamsSnapshot) GetNodeVersion(id types.NodeID, version uint32) (*types.Node, error) {
	return r.of(id.SnowflakeID()).GetNodeVersion(id, version)
}

func (r *streamsSnapshot) GetRelVersion(id types.RelID, version uint32) (*types.Relationship, error) {
	return r.of(id.SnowflakeID()).GetRelVersion(id, version)
}

func (r *streamsSnapshot) GetNodeHistory(id types.NodeID) ([]*types.Node, error) {
	return r.of(id.SnowflakeID()).GetNodeHistory(id)
}

func (r *streamsSnapshot) GetRelHistory(id types.RelID) ([]*types.Relationship, error) {
	return r.of(id.SnowflakeID()).GetRelHistory(id)
}

func (r *streamsSnapshot) Release() {
	for _, s := range r.subs {
		if s != nil {
			s.Release()
		}
	}
}

func (r *streamsSnapshot) Close() {
	for i, s := range r.subs {
		if s != nil {
			s.Close()
			r.subs[i] = nil
		}
	}
}
