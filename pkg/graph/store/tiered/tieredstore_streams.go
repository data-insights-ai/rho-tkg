package tiered

// Write streams. With Config.Streams = N > 1 the store is one graph written
// through N streams: N tiered stores below a router that holds no shard of its
// own. A create names its stream in its context (store.WithStream); the stream
// mints the ID on its own node field (31 - stream), so every later door finds
// the entity's stream from the ID alone. A relationship lives in the stream
// that wrote it, whatever streams its ends live in.
//
// Every door of the router is routed (by the entity's ID, a unique value's
// hash, or the home stream for the store's meta and declarations), folded
// over the streams, sent to every stream, or refused by name with
// store.ErrStreamsRefused. A door no guard routes reaches the router's
// checkOpen or checkWritable, which refuse it by name: the router has no
// shard to answer from.

import (
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"

	snowflake "github.com/bds421/rho-snowflake-2026"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/generatedcreate"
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

// minStreamCacheCapacity is the fewest entries a stream's shard caches.
const minStreamCacheCapacity = 256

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

// newStreams opens the streams below cfg.DataDir and a router over them.
// An open of a directory that holds data, a read-only open and the change log
// are refused: a store with streams keeps no stream count to reopen by.
func newStreams(cfg Config) (*Store, error) {
	n := cfg.Streams
	if n > maxStreams {
		return nil, fmt.Errorf("graph: Config.Streams %d exceeds %d", n, maxStreams)
	}
	switch {
	case cfg.ReadOnly:
		return nil, refuseStreams("New (read-only open)")
	case cfg.ChangeLog:
		return nil, refuseStreams("New (change log)")
	case !cfg.InMemory && dirHoldsData(cfg.DataDir):
		return nil, refuseStreams("New (reopen)")
	}
	ts := &Store{closeCh: make(chan struct{}), legs: new(legCache)}
	// The entity caches are the store's, not each stream's: a stream's shards
	// take the n-th part of the entries and of the bytes.
	cacheCap := cfg.CacheCapacity
	if cacheCap <= 0 {
		cacheCap = badger.DefaultCacheCapacity
	}
	for s := 0; s < n; s++ {
		sub := cfg
		sub.Streams = 0
		sub.CacheCapacity = max(cacheCap/n, minStreamCacheCapacity)
		sub.CacheBudgetBytes = cfg.CacheBudgetBytes / int64(n)
		if !cfg.InMemory {
			sub.DataDir = filepath.Join(cfg.DataDir, fmt.Sprintf("stream-%02d", s))
		}
		sub.stream = streamSpec{field: int64(31 - s), base: int64(32 - n), router: ts}
		st, err := New(sub)
		if err != nil {
			for _, o := range ts.streams {
				_ = o.Close()
			}
			return nil, fmt.Errorf("graph: stream %d: %w", s, err)
		}
		ts.streams = append(ts.streams, st)
	}
	return ts, nil
}

// dirHoldsData reports whether dir exists with an entry in it.
func dirHoldsData(dir string) bool {
	entries, err := os.ReadDir(dir)
	return err == nil && len(entries) > 0
}

// refuseStreams is the refusal of door on a store with streams.
func refuseStreams(door string) error {
	return fmt.Errorf("%w: %s", storecontract.ErrStreamsRefused, door)
}

// tieredStoreMethod is the prefix of this package's Store methods in a stack.
const tieredStoreMethod = "/pkg/graph/store/tiered.(*Store)."

// refusedDoor is the refusal of the outermost exported Store method on the
// stack: the door that reached the router's own state.
func refusedDoor() error {
	pc := make([]uintptr, 32)
	frames := runtime.CallersFrames(pc[:runtime.Callers(3, pc)])
	door := "a door the router does not route"
	for {
		f, more := frames.Next()
		i := strings.Index(f.Function, tieredStoreMethod)
		if i < 0 {
			if !strings.Contains(f.Function, "/pkg/graph/store/tiered.") {
				break
			}
		} else if name := f.Function[i+len(tieredStoreMethod):]; name != "" && name[0] >= 'A' && name[0] <= 'Z' {
			door = name
		}
		if !more {
			break
		}
	}
	return refuseStreams(door)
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

// streamOfRaw is the stream that minted raw; an ID minted outside the streams'
// fields lies in the home stream.
func (ts *Store) streamOfRaw(raw snowflake.ID) *Store {
	if s := 31 - idField(raw); s >= 0 && int(s) < len(ts.streams) {
		return ts.streams[s]
	}
	return ts.streams[0]
}

func (ts *Store) streamOfNode(id types.NodeID) *Store { return ts.streamOfRaw(id.SnowflakeID()) }
func (ts *Store) streamOfRel(id types.RelID) *Store   { return ts.streamOfRaw(id.SnowflakeID()) }

// home is the stream that holds the store's meta and answers for the
// declarations every stream holds.
func (ts *Store) home() *Store { return ts.streams[0] }

func (ts *Store) streamAt(s int) *Store {
	if s < 0 {
		s = -s
	}
	return ts.streams[s%len(ts.streams)]
}

// streamIndex is st's place among the router's streams.
func (ts *Store) streamIndex(st *Store) int { return int(31 - st.stream.field) }

// all runs fn on every stream, the first error kept.
func (ts *Store) all(fn func(*Store) error) error {
	var first error
	for _, st := range ts.streams {
		if err := fn(st); err != nil && first == nil {
			first = err
		}
	}
	return first
}

// oneStream is the stream every ID of a batch lies in; ok false when they lie
// in two or more, which no write spans.
func oneStream[T any](ts *Store, items []T, of func(T) *Store) (*Store, bool) {
	if len(items) == 0 {
		return ts.home(), true
	}
	st := of(items[0])
	for _, it := range items[1:] {
		if of(it) != st {
			return nil, false
		}
	}
	return st, true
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
		id, err := st.mintAt(st.clock().In(st.shardLoc), nil, 0)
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
	return st.mintRelID(start, owner.refShard.HasNodeID(raw) || (archive != nil && archive.HasNodeID(raw)), at, set, 0)
}

// --- Writes that read both ends, each in its own stream ---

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

// --- Unique owners: a value's claim lives in one stream, by its hash ---

func (ts *Store) ownerStream(label uint16, key, valueKey string) *Store {
	h := fnv.New32a()
	_, _ = h.Write([]byte{byte(label), byte(label >> 8)})
	_, _ = h.Write([]byte(key))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(valueKey))
	return ts.streams[int(h.Sum32()%uint32(len(ts.streams)))]
}

// --- Where a node's legs lie ---

// A stream that writes a relationship with an end another stream owns marks
// itself in the end's leg stub: a meta entry at the end's own stream, written
// before the relationship. A read of a node's relationships asks the node's
// own stream and the streams its stub marks. The stubs are read through a
// cache of at most legStripes * legStripeEntries nodes.
const (
	legStripes       = 256
	legStripeEntries = 256
	legStubPrefix    = "streams/legs/"
)

type legStripe struct {
	mu sync.Mutex
	m  map[types.NodeID]uint32
}

type legCache [legStripes]legStripe

// legStubKey is the meta key of n's leg stub.
func legStubKey(n types.NodeID) string {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], uint64(n))
	return legStubPrefix + string(b[:])
}

// legBitsLocked is n's stub, from the cache or read from n's own stream; the
// stripe's lock is held.
func (ts *Store) legBitsLocked(ls *legStripe, n types.NodeID) (uint32, error) {
	if bits, ok := ls.m[n]; ok {
		return bits, nil
	}
	raw, err := ts.streamOfNode(n).MetaGet(legStubKey(n))
	if err != nil {
		return 0, err
	}
	var bits uint32
	if len(raw) == 4 {
		bits = binary.BigEndian.Uint32(raw)
	}
	if ls.m == nil {
		ls.m = make(map[types.NodeID]uint32, legStripeEntries)
	}
	if len(ls.m) >= legStripeEntries {
		for k := range ls.m { // one entry leaves, in map order
			delete(ls.m, k)
			break
		}
	}
	ls.m[n] = bits
	return bits, nil
}

// noteLegs marks r's stream in the stub of each end another stream owns,
// before r is written.
func (ts *Store) noteLegs(r *types.Relationship) error {
	w := ts.streamOfRel(r.ID())
	bit := uint32(1) << uint(ts.streamIndex(w))
	for _, n := range [2]types.NodeID{r.StartNodeID(), r.EndNodeID()} {
		own := ts.streamOfNode(n)
		if own == w {
			continue
		}
		ls := &ts.legs[uint64(n)%legStripes]
		ls.mu.Lock()
		bits, err := ts.legBitsLocked(ls, n)
		if err == nil && bits&bit == 0 {
			var b [4]byte
			binary.BigEndian.PutUint32(b[:], bits|bit)
			if err = own.MetaSet(legStubKey(n), b[:]); err == nil {
				ls.m[n] = bits | bit
			}
		}
		ls.mu.Unlock()
		if err != nil {
			return err
		}
	}
	return nil
}

// streamsOf is n's own stream and the streams its stub marks.
func (ts *Store) streamsOf(n types.NodeID) ([]*Store, error) {
	own := ts.streamOfNode(n)
	ls := &ts.legs[uint64(n)%legStripes]
	ls.mu.Lock()
	bits, err := ts.legBitsLocked(ls, n)
	ls.mu.Unlock()
	if err != nil || bits == 0 {
		return []*Store{own}, err
	}
	out := []*Store{own}
	for s, st := range ts.streams {
		if bits&(1<<uint(s)) != 0 && st != own {
			out = append(out, st)
		}
	}
	return out, nil
}

// dropLegCache empties the stub cache (Clear).
func (ts *Store) dropLegCache() {
	for i := range ts.legs {
		ts.legs[i].mu.Lock()
		ts.legs[i].m = nil
		ts.legs[i].mu.Unlock()
	}
}
