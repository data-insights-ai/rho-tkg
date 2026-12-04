package tiered

// Write streams (PROTOTYPE, not for release). With Config.Streams = N > 1 the
// store is one graph written through N streams: N tiered stores below one
// router, each with its own reference part, days and owner index. A create
// names its stream in its context (store.WithStream); the stream mints the ID
// on its own node field (31 - stream), so every later door finds the entity's
// stream from the ID alone. A relationship lives in the stream that wrote it,
// whatever streams its ends live in. Reads by ID go to one stream; reads by
// start, by label or by type fold the streams. The router covers the doors
// of the program's levels path only; history moves, compaction, archive,
// change log, close and reopen across streams are not built.

import (
	"fmt"
	"hash/fnv"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"sync"

	snowflake "github.com/bds421/rho-snowflake-2026"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/generatedcreate"
	registrypkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/registry"
	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/badger"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

var _ storecontract.StreamMintCapability = (*Store)(nil)

// streamSpec is a stream's node field and the lowest field of its router's
// streams; zero for a store that is no stream.
type streamSpec struct {
	field, base int64
	router      *Store
}

// maxStreams bounds the streams: their fields lie above the core's generators.
const maxStreams = 24

// idField is the node field of a raw ID.
func idField(raw snowflake.ID) int64 { return int64(raw) >> vtNodeShift & (1<<5 - 1) }

// isForeign reports whether raw was minted by another stream of this store's
// router: a node this stream only points at.
func (ts *Store) isForeign(raw snowflake.ID) bool {
	if ts.stream.base == 0 {
		return false
	}
	f := idField(raw)
	return f >= ts.stream.base && f != ts.stream.field
}

// newStreams opens the router at cfg.DataDir and its streams below it.
func newStreams(cfg Config) (*Store, error) {
	n := cfg.Streams
	if n > maxStreams {
		return nil, fmt.Errorf("graph: Config.Streams %d exceeds %d", n, maxStreams)
	}
	top := cfg
	top.Streams = 0
	top.MemTableSize, top.WarmMemTableSize = 8<<20, 8<<20 // the router holds meta only
	ts, err := New(top)
	if err != nil {
		return nil, err
	}
	ts.legs = new([legStripes]legSet)
	for s := 0; s < n; s++ {
		sub := cfg
		sub.Streams = 0
		if !cfg.InMemory {
			sub.DataDir = filepath.Join(cfg.DataDir, fmt.Sprintf("stream-%02d", s))
		}
		sub.stream = streamSpec{field: int64(31 - s), base: int64(32 - n), router: ts}
		st, err := New(sub)
		if err != nil {
			for _, o := range ts.streams {
				_ = o.Close()
			}
			_ = ts.Close()
			return nil, fmt.Errorf("graph: stream %d: %w", s, err)
		}
		ts.streams = append(ts.streams, st)
	}
	return ts, nil
}

// Streams is the number of write streams; 1 without them.
func (ts *Store) Streams() int {
	if ts.streams == nil {
		return 1
	}
	return len(ts.streams)
}

// StreamStores is the streams' stores, nil without streams.
func (ts *Store) StreamStores() []*Store { return ts.streams }

// streamOfRaw is the stream that minted raw.
func (ts *Store) streamOfRaw(raw snowflake.ID) *Store {
	f := idField(raw)
	if s := 31 - f; s >= 0 && int(s) < len(ts.streams) {
		return ts.streams[s]
	}
	return ts.streams[0]
}

func (ts *Store) streamOfNode(id types.NodeID) *Store { return ts.streamOfRaw(id.SnowflakeID()) }
func (ts *Store) streamOfRel(id types.RelID) *Store   { return ts.streamOfRaw(id.SnowflakeID()) }

func (ts *Store) streamAt(s int) *Store {
	if s < 0 {
		s = -s
	}
	return ts.streams[s%len(ts.streams)]
}

// all runs fn on every stream and then on the router, the first error kept.
func (ts *Store) all(fn func(*Store) error) error {
	var first error
	for _, st := range ts.streams {
		if err := fn(st); err != nil && first == nil {
			first = err
		}
	}
	if err := fn(ts); err != nil && first == nil {
		first = err
	}
	return first
}

// --- Mint ---

// MintNodeIDAtStream mints a node's ID in stream: a reference node at the
// clock, an event node at its valid time, on the stream's field.
func (ts *Store) MintNodeIDAtStream(stream int, primaryLabel uint16, at types.Instant, set bool) (types.NodeID, bool, error) {
	if ts.streams == nil {
		return ts.MintNodeIDAt(primaryLabel, at, set)
	}
	st := ts.streamAt(stream)
	if err := st.checkOpen(); err != nil {
		return 0, false, err
	}
	if st.ontology.ClassifyByToken(primaryLabel) == ClassReference {
		id, err := st.mintAt(st.clock().In(st.shardLoc), nil)
		return types.NodeID(id), err == nil, err
	}
	return st.MintNodeIDAt(primaryLabel, at, set)
}

// MintRelIDAtStream mints a relationship's ID in stream, placed as the
// stream would place it with its start node there.
func (ts *Store) MintRelIDAtStream(stream int, start types.NodeID, at types.Instant, set bool) (types.RelID, bool, error) {
	if ts.streams == nil {
		return ts.MintRelIDAt(start, at, set)
	}
	st := ts.streamAt(stream)
	if err := st.checkOpen(); err != nil {
		return 0, false, err
	}
	owner := ts.streamOfNode(start)
	raw := start.SnowflakeID()
	archive := owner.refArchive.Load()
	return st.mintRelID(start, owner.refShard.HasNodeID(raw) || (archive != nil && archive.HasNodeID(raw)), at, set)
}

// --- Writes, routed by the entity's ID ---

func (ts *Store) sReadRelEnds(start, end types.NodeID) (generatedcreate.RelEnds, error) {
	ends := generatedcreate.RelEnds{Start: start, End: end}
	a, err := ts.streamOfNode(start).ReadRelEnds(start, start)
	if err != nil {
		return ends, err
	}
	b, err := ts.streamOfNode(end).ReadRelEnds(end, end)
	if err != nil {
		return ends, err
	}
	ends.StartRef, ends.FromHash = a.StartRef, a.FromHash
	ends.EndRef, ends.ToHash = b.StartRef, b.FromHash
	return ends, nil
}

func (ts *Store) sEndpointIntegrityHashes(start, end types.NodeID) (string, string, error) {
	from, err := ts.streamOfNode(start).NodeIntegrityHash(start)
	if err != nil {
		return "", "", err
	}
	to, err := ts.streamOfNode(end).NodeIntegrityHash(end)
	if err != nil {
		return "", "", err
	}
	return from, to, nil
}

// foreignHash is a foreign node's integrity hash, read in its own stream.
func (ts *Store) foreignHash(id types.NodeID) (string, error) {
	return ts.stream.router.streamOfNode(id).NodeIntegrityHash(id)
}

// --- Where a node's legs lie ---

// legStripes guard legs: for each node, the streams other than its own that
// hold legs of it, as a bit set. A read of a node's relationships asks its
// own stream and these only. PROTOTYPE: in memory; a real stream keeps it at
// the node's own stream.
const legStripes = 256

type legSet struct {
	mu sync.Mutex
	m  map[types.NodeID]uint32
}

// noteLegs records, before r is written, that its stream holds legs of each
// end another stream owns.
func (ts *Store) noteLegs(r *types.Relationship) {
	w := ts.streamOfRel(r.ID()).stream.field
	for _, n := range [2]types.NodeID{r.StartNodeID(), r.EndNodeID()} {
		if ts.streamOfNode(n).stream.field == w {
			continue
		}
		bit := uint32(1) << uint(31-w)
		ls := &ts.legs[uint64(n)%legStripes]
		ls.mu.Lock()
		if ls.m == nil {
			ls.m = map[types.NodeID]uint32{}
		}
		ls.m[n] |= bit
		ls.mu.Unlock()
	}
}

// streamsOf is n's own stream and the streams that hold legs of it.
func (ts *Store) streamsOf(n types.NodeID) []*Store {
	own := ts.streamOfNode(n)
	ls := &ts.legs[uint64(n)%legStripes]
	ls.mu.Lock()
	bits := ls.m[n]
	ls.mu.Unlock()
	if bits == 0 {
		return []*Store{own}
	}
	out := []*Store{own}
	for s, st := range ts.streams {
		if bits&(1<<uint(s)) != 0 && st != own {
			out = append(out, st)
		}
	}
	return out
}

// LegNodes is the number of nodes some stream other than their own holds legs of.
func (ts *Store) LegNodes() int {
	n := 0
	for i := range ts.legs {
		ts.legs[i].mu.Lock()
		n += len(ts.legs[i].m)
		ts.legs[i].mu.Unlock()
	}
	return n
}

// --- Unique owners: a value's claim lives in one stream, by its hash ---

func (ts *Store) ownerStream(label uint16, key, valueKey string) *Store {
	h := fnv.New32a()
	_, _ = h.Write([]byte{byte(label), byte(label >> 8)})
	_, _ = h.Write([]byte(key))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(valueKey))
	return ts.streams[int(h.Sum32()%uint32(len(ts.streams)))]
}

// --- Reads folded over the streams ---

func (ts *Store) sGetNodesByIDsMetered(ids []types.NodeID, t *storecontract.ReadTally) ([]*types.Node, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	first := ts.streamOfNode(ids[0])
	one := true
	for _, id := range ids[1:] {
		if ts.streamOfNode(id) != first {
			one = false
			break
		}
	}
	if one {
		return first.GetNodesByIDsMetered(ids, t)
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
	if len(ids) == 0 {
		return nil, nil
	}
	first := ts.streamOfRel(ids[0])
	one := true
	for _, id := range ids[1:] {
		if ts.streamOfRel(id) != first {
			one = false
			break
		}
	}
	if one {
		return first.GetRelationshipsByIDsMetered(ids, t)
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

func limitNodes(rows []*types.Node, opts QueryOpts) []*types.Node {
	if opts.Limit > 0 && len(rows) > opts.Limit {
		return rows[:opts.Limit]
	}
	return rows
}

func (ts *Store) sNodesByLabel(token uint16, opts QueryOpts) ([]*types.Node, error) {
	if s := opts.LocalStream; s > 0 {
		return ts.streamAt(s-1).NodesByLabel(token, opts)
	}
	var out []*types.Node
	for _, st := range ts.streams {
		rows, err := st.NodesByLabel(token, opts)
		if err != nil {
			return nil, err
		}
		out = append(out, rows...)
	}
	return limitNodes(out, opts), nil
}

func (ts *Store) sNodesByLabelAndPropertyKeys(labelToken uint16, key string, valueKeys []string, opts QueryOpts) ([]*types.Node, error) {
	if s := opts.LocalStream; s > 0 {
		return ts.streamAt(s-1).NodesByLabelAndPropertyKeys(labelToken, key, valueKeys, opts)
	}
	var out []*types.Node
	for _, st := range ts.streams {
		rows, err := st.NodesByLabelAndPropertyKeys(labelToken, key, valueKeys, opts)
		if err != nil {
			return nil, err
		}
		out = append(out, rows...)
	}
	return limitNodes(out, opts), nil
}

func (ts *Store) sOutgoing(nid types.NodeID, typeToken uint16, depth ShardDepth) ([]*types.Relationship, error) {
	var out []*types.Relationship
	for _, st := range ts.streamsOf(nid) {
		rows, err := st.OutgoingRelationshipsByDepth(nid, typeToken, depth)
		if err != nil {
			return nil, err
		}
		out = append(out, rows...)
	}
	return out, nil
}

func (ts *Store) sIncomingDegree(nid types.NodeID, typeToken uint16) (int, error) {
	n := 0
	for _, st := range ts.streamsOf(nid) {
		m, err := st.IncomingDegree(nid, typeToken)
		if err != nil {
			return 0, err
		}
		n += m
	}
	return n, nil
}

// sEachByStart merges the streams' reads of a node's relationships by
// (start, ID), each stream's read as the store's own.
func (ts *Store) sEachByStart(nid types.NodeID, typeToken uint16, incoming bool, starts storecontract.ValidStartRange, descending bool, t *storecontract.ReadTally, named bool, fn func(*byStartRead, badger.AdjacentByStartRow) bool) error {
	if err := ts.checkOpen(); err != nil {
		return err
	}
	if !ts.adjByStart {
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
	its := make([]*byStartIter, 0, len(ts.streams))
	for _, st := range ts.streamsOf(nid) {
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

func (ts *Store) sForEachNodeID(fn func(types.NodeID) bool) error {
	stop := false
	for _, st := range ts.streams {
		if err := st.ForEachNodeID(func(id types.NodeID) bool { stop = !fn(id); return !stop }); err != nil || stop {
			return err
		}
	}
	return nil
}

func (ts *Store) sForEachRelID(fn func(types.RelID) bool) error {
	stop := false
	for _, st := range ts.streams {
		if err := st.ForEachRelID(func(id types.RelID) bool { stop = !fn(id); return !stop }); err != nil || stop {
			return err
		}
	}
	return nil
}

func (ts *Store) sForEachNodeHistoryIDByDepth(depth ShardDepth, fn func(types.NodeID) bool) error {
	stop := false
	for _, st := range ts.streams {
		if err := st.ForEachNodeHistoryIDByDepth(depth, func(id types.NodeID) bool { stop = !fn(id); return !stop }); err != nil || stop {
			return err
		}
	}
	return nil
}

func (ts *Store) sForEachRelHistoryIDByDepth(depth ShardDepth, fn func(types.RelID) bool) error {
	stop := false
	for _, st := range ts.streams {
		if err := st.ForEachRelHistoryIDByDepth(depth, func(id types.RelID) bool { stop = !fn(id); return !stop }); err != nil || stop {
			return err
		}
	}
	return nil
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

// --- Registries and declarations go to every stream ---

func (ts *Store) sSetNameRegistries(labels *registrypkg.LabelRegistry, relTypes *registrypkg.RelTypeRegistry) {
	for _, st := range ts.streams {
		st.SetNameRegistries(labels, relTypes)
	}
}

func (ts *Store) sSetLabelRegistry(reg *registrypkg.LabelRegistry) {
	for _, st := range ts.streams {
		st.SetLabelRegistry(reg)
	}
}

func (ts *Store) sSetPropertyKeyRegistry(reg *registrypkg.PropertyKeyRegistry) {
	for _, st := range ts.streams {
		st.SetPropertyKeyRegistry(reg)
	}
}

func (ts *Store) sSetValidAxis(a types.ValidAxis) {
	for _, st := range ts.streams {
		st.SetValidAxis(a)
	}
}

func (ts *Store) sRelationshipsByType(token uint16, opts QueryOpts) ([]*types.Relationship, error) {
	var out []*types.Relationship
	for _, st := range ts.streams {
		rows, err := st.RelationshipsByType(token, opts)
		if err != nil {
			return nil, err
		}
		out = append(out, rows...)
	}
	if opts.Limit > 0 && len(out) > opts.Limit {
		out = out[:opts.Limit]
	}
	return out, nil
}

func (ts *Store) sSum(fn func(*Store) (int, error)) (int, error) {
	n := 0
	for _, st := range ts.streams {
		m, err := fn(st)
		if err != nil {
			return 0, err
		}
		n += m
	}
	return n, nil
}

// streamsTrace (RHO_STREAMS_TRACE set) records each door that reaches the
// router's own shards: a door the prototype does not route.
var streamsTrace = os.Getenv("RHO_STREAMS_TRACE") != ""

var (
	unroutedMu sync.Mutex
	unrouted   = map[string]int{}
)

func traceUnrouted() {
	pc := make([]uintptr, 3)
	n := runtime.Callers(3, pc)
	frames := runtime.CallersFrames(pc[:n])
	f, _ := frames.Next()
	unroutedMu.Lock()
	unrouted[f.Function]++
	unroutedMu.Unlock()
}

// UnroutedDoors are the doors that reached the router's own shards, with their counts (RHO_STREAMS_TRACE).
func UnroutedDoors() map[string]int {
	unroutedMu.Lock()
	defer unroutedMu.Unlock()
	return maps.Clone(unrouted)
}
