package graph_test

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	graphpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/registry"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/tiered"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// A graph written through two streams reads as one: a node keyed in both
// streams exists once, a relationship written in the stream that does not own
// its end is read by ID and from the end's adjacency, and a label read folds
// both streams.
func TestStreams_OneGraphReadsAcrossStreams(t *testing.T) {
	ts, err := tiered.New(tiered.Config{DataDir: t.TempDir(), RefLabels: []string{"File", "Proc"},
		ShardWindow: 24 * time.Hour, ShardWindowLocation: time.UTC, ColdAfter: 48 * time.Hour,
		MintAtValidFrom: true, RelsByMint: true, AdjacencyByValidStart: true, MemTableSize: 8 << 20,
		Clock: func() time.Time { return byStartClock }, Streams: 2})
	if err != nil {
		t.Fatal(err)
	}
	g, err := graphpkg.New(graphpkg.Config{SnowflakeNodeID: 1, UntimedValidStart: graphpkg.UntimedUnbounded, Store: ts})
	if err != nil {
		t.Fatal(errors.Join(err, ts.Close()))
	}
	t.Cleanup(func() { _ = g.Close() })
	s0 := storepkg.WithStream(context.Background(), 0)
	s1 := storepkg.WithStream(context.Background(), 1)
	if err := g.Constraints().CreateUnique(s0, "Proc", "key"); err != nil {
		t.Fatal(err)
	}
	hub, _, err := g.Nodes().GetOrCreateByKey(s0, "Proc", "key", "hub", nil)
	if err != nil {
		t.Fatal(err)
	}
	again, created, err := g.Nodes().GetOrCreateByKey(s1, "Proc", "key", "hub", nil)
	if err != nil || created || again.ID() != hub.ID() {
		t.Fatalf("hub keyed again in stream 1: created %v, id %d, want %d (%v)", created, again.ID(), hub.ID(), err)
	}
	peer, _, err := g.Nodes().GetOrCreateByKey(s1, "Proc", "key", "peer", nil)
	if err != nil {
		t.Fatal(err)
	}
	var want []types.RelID
	for i, ctx := range []context.Context{s0, s1} {
		r, err := g.Rels().AddByID(ctx, "CHILD", peer.ID(), hub.ID(), map[string]any{"tkg_valid_from": int64(byStartDay(1, 3+i))})
		if err != nil {
			t.Fatal(err)
		}
		want = append(want, r.ID())
		if got, err := g.Rels().Get(context.Background(), r.ID()); err != nil || got.EndNodeID() != hub.ID() {
			t.Fatalf("relationship %d by ID: %v", r.ID(), err)
		}
	}
	for _, n := range []types.NodeID{hub.ID(), peer.ID()} {
		var got []types.RelID
		if err := g.Rels().ForEachAdjacentByValidStart(context.Background(), n, "CHILD", n == hub.ID(), storepkg.ValidStartRange{From: math.MinInt64, To: math.MaxInt64}, false, func(r *types.Relationship) bool {
			got = append(got, r.ID())
			return true
		}); err != nil {
			t.Fatal(err)
		}
		if len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
			t.Fatalf("node %d adjacency %v, want %v", n, got, want)
		}
	}
	procs, err := g.Nodes().ByLabel("Proc", storepkg.QueryOpts{})
	if err != nil || len(procs) != 2 {
		t.Fatalf("Proc nodes %d, want 2 (%v)", len(procs), err)
	}
}

// streamsWorld is a graph on two streams: hub owned by stream 0, peer by
// stream 1, and a CHILD relationship from peer to hub written in each stream.
type streamsWorld struct {
	g         *graphpkg.Graph
	ts        *tiered.Store
	hub, peer types.NodeID
	rels      [2]types.RelID
	labels    *registry.LabelRegistry
	relTypes  *registry.RelTypeRegistry
	keys      *registry.PropertyKeyRegistry
	token     uint16 // Proc's label token, CHILD's type token
}

// newStreamsWorld opens the world on dir, in memory when dir is empty.
func newStreamsWorld(t *testing.T, dir string) *streamsWorld {
	t.Helper()
	ts, err := tiered.New(tiered.Config{DataDir: dir, InMemory: dir == "", RefLabels: []string{"File", "Proc"},
		ShardWindow: 24 * time.Hour, ShardWindowLocation: time.UTC, ColdAfter: 48 * time.Hour,
		MintAtValidFrom: true, RelsByMint: true, AdjacencyByValidStart: true, MemTableSize: 8 << 20,
		Clock: func() time.Time { return byStartClock }, Streams: 2})
	if err != nil {
		t.Fatal(err)
	}
	g, err := graphpkg.New(graphpkg.Config{SnowflakeNodeID: 1, UntimedValidStart: graphpkg.UntimedUnbounded, Store: ts})
	if err != nil {
		t.Fatal(errors.Join(err, ts.Close()))
	}
	w := &streamsWorld{g: g, ts: ts}
	s := [2]context.Context{storepkg.WithStream(context.Background(), 0), storepkg.WithStream(context.Background(), 1)}
	if err := g.Constraints().CreateUnique(s[0], "Proc", "key"); err != nil {
		t.Fatal(err)
	}
	for i, key := range []string{"hub", "peer"} {
		n, _, err := g.Nodes().GetOrCreateByKey(s[i], "Proc", "key", key, nil)
		if err != nil {
			t.Fatal(err)
		}
		*[]*types.NodeID{&w.hub, &w.peer}[i] = n.ID()
	}
	for i, ctx := range s {
		r, err := g.Rels().AddByID(ctx, "CHILD", w.peer, w.hub, map[string]any{"tkg_valid_from": int64(byStartDay(1, 3+i))})
		if err != nil {
			t.Fatal(err)
		}
		w.rels[i] = r.ID()
	}
	w.labels, w.relTypes, w.keys = registry.NewLabelRegistry(), registry.NewRelTypeRegistry(), registry.NewPropertyKeyRegistry()
	n, errN := ts.GetNode(w.hub)
	r, errR := ts.GetRelationship(w.rels[0])
	if err := errors.Join(errN, errR); err != nil || n.LabelTokenRawAt(0) != uint16(r.TypeToken()) {
		t.Fatalf("Proc and CHILD tokens differ (%v)", err)
	}
	proc := n.LabelTokenRawAt(0)
	w.token = proc
	return w
}

// streamDoor is a door's column in the class table of a store with streams.
type streamDoor string

const (
	routed  streamDoor = "routed"  // by the entity's ID, a value's hash, or to the home stream
	folded  streamDoor = "folded"  // over the streams (all, or the node's own and its stub's)
	toAll   streamDoor = "to all"  // sent to every stream
	refused streamDoor = "refused" // store.ErrStreamsRefused, named by the door
	noop    streamDoor = "no-op"   // a marker that does nothing on any store
)

// streamDoors is the class table: every door of the tiered store, its column.
var streamDoors = map[string]streamDoor{}

func init() {
	add := func(col streamDoor, doors string) {
		for _, d := range strings.Fields(doors) {
			streamDoors[d] = col
		}
	}
	// Entities by ID, unique values by hash, mints by the named stream.
	add(routed, `AddNodeLabelToken AddNodeLabelTokenWithHistory RemoveNodeLabelToken RemoveNodeLabelTokenWithHistory
		EndpointIntegrityHashes GetNode GetNodeHistory GetNodeVersion GetNodeVersionSharing GetRelationship GetRelHistory
		GetRelVersion GetNodesByIDs GetNodesByIDsMetered GetRelationshipsByIDs GetRelationshipsByIDsMetered HasNodeHistory
		HasNodeHistoryMetered HasRelHistory HasRelHistoryMetered LendNode LendRelationship LendNodesSorted
		LendNodesSortedMetered LendRelationshipsSorted LendRelationshipsSortedMetered NodeAsOfWalk NodeCurrentStamps
		NodeCurrentStampsMetered RelCurrentStamps RelCurrentStampsMetered NodeHistoryEpoch RelHistoryEpoch
		NodeHistoryNewestFirst NodeHistoryStamps NodeHistoryStampsMetered RelHistoryStamps RelHistoryStampsMetered
		NodeHistoryTemporalMeta RelHistoryTemporalMeta NodeHistoryVersionsFrom RelHistoryVersionsFrom NodeIntegrityHash
		NodeStoredSizes MintNodeIDAt MintRelIDAt MintRelIDAtEnds MintNodeIDAtStream MintRelIDAtStream Streams StreamStores
		NoteExAdjacentRel PutNode PutNodeGeneratedID PutNodeVersion PutRelationship PutRelationshipGeneratedID
		PutRelationshipGeneratedIDWithEndpointHashes PutRelationshipGeneratedIDWithEnds PutRelVersion PutUniqueOwner
		SeedUniqueOwner UniqueOwner ReadRelEnds ReplaceNode ReplaceNodeWithHistory ReplaceRelationship
		ReplaceRelWithHistory TruncateNodeHistory TruncateRelHistory UndoRelationshipCreate DeleteRelationship
		DeleteRelWithHistory DeleteNode DeleteNodeCascade DeleteNodeWithHistory RefineNodePropertyValidEnd NewReadSnapshot
		LabelTxMembersOf RelTypeTxMembersOf PruneRelTypeTemporalCandidates`)
	// Batches: routed when every ID lies in one stream, refused over several.
	add(routed, `DeleteNodesBatch DeleteRelationshipsBatch PutNodesBatch PutNodesBatchGeneratedID PutRelationshipsBatch
		PutRelationshipsBatchGeneratedID`)
	// The store's meta, declarations and configuration, read at the home stream.
	add(routed, `MetaGet LoadLabelRegistry LoadPropertyKeyRegistry LoadRelTypeRegistry ChangeLogEnabled DurableFlushSupported
		FlushesEveryMutation KeepsAdjacencyByValidStart KeepsAdjacentEnds MintsAtValidTime ReadOnlyStore ValidAxis ReadCosts
		StatesPropertyBounds RelTemporalIndexTypes TemporalIndexLabels IsReferenceLabel IsReferenceType
		PropertyIndexCurrentOnly PropertyIndexValidEndListed UniqueOwnerIndexDeclared UniqueOwnerIndexReady
		HasPropertyIndex HasRelPropertyIndex HasTemporalIndex ListCompositePropertyIndexes PropertyIndexOptions
		RelPropertyIndexOptions VectorIndexInfo`)
	// A node's relationships: its own stream and the streams its leg stub marks.
	add(folded, `ForEachAdjacentRelByValidStart ForEachAdjacentEnd OutgoingRelationships OutgoingRelationshipsByDepth
		OutgoingRelationshipsMetered OutgoingRelationshipsValidStart IncomingRelationships IncomingRelationshipsByDepth
		IncomingRelationshipsMetered IncomingRelationshipsValidStart OutgoingDegree OutgoingDegreeByDepth IncomingDegree
		IncomingDegreeByDepth ForEachExAdjacentRelID ForEachExAdjacentRelIDByDepth ForEachExAdjacentRelIDMetered
		ForEachExAdjacentRelIDValidStart OutgoingRelationshipsForNodes OutgoingRelationshipsForNodesByDepth
		IncomingRelationshipsForNodes IncomingRelationshipsForNodesByDepth`)
	// Scans, counts, ID walks, member walks and statistics over every stream.
	add(folded, `AllNodeHistoryIDs AllRelHistoryIDs AllNodeHistoryIDsFrom AllRelHistoryIDsFrom AllNodeIDs AllNodes AllRelIDs
		AllRelationships NodesByLabel NodesByLabelMetered NodesByLabelAndProperties NodesByLabelAndProperty
		NodesByLabelAndPropertyKeys RelationshipsByType RelationshipsByTypeAndProperty RelationshipsByTypeAndPropertyKeys
		NodesByLabelAndPropertyKeysValidEnd NodeIDsByLabelAndPropertyKeys NodeIDsByLabelAndPropertiesPage NodeIDsByLabel
		NodeIDsByLabelMetered RelIDsByType RelIDsByTypeMetered NodeValidEndCandidates NodeValidEndCandidatesMetered
		RelValidEndCandidates RelValidEndCandidatesMetered EntityCacheStats ListShards PropertyIndexStats NodeCount
		NodeCountByLabel NodeCountByLabelMetered NodeCountByLabelAndPropertyKey RelationshipCount RelCountByType
		RelCountByTypeMetered NodeMutationEpoch RelMutationEpoch RelsByMintFallbacks ForEachNodeID ForEachRelID
		ForEachNodeHistoryID ForEachRelHistoryID ForEachNodeHistoryIDByDepth ForEachRelHistoryIDByDepth
		ForEachDeletedNodeID ForEachDeletedRelID ForEachDeletedNodeIDByDepth ForEachDeletedRelIDByDepth
		ForEachLabelTxMember ForEachLabelTxMemberMetered ForEachRelTypeTxMember ForEachRelTypeTxMemberMetered
		ForEachNodePropertyTxMember ForEachNodePropertyTxMemberDuring ForEachNodePropertyTxMemberKeys
		ForEachNodePropertyTxMemberKeysDuring ForEachNodePropertyTxMemberMetered ForEachRelPropertyTxMember
		ForEachRelPropertyTxMemberDuring ForEachRelPropertyTxMemberKeys ForEachRelPropertyTxMemberKeysDuring
		ForEachRelPropertyTxMemberMetered ForEachNodePropertyTxMemberAfter ForEachRelPropertyTxMemberAfter
		NodePropertyTypeClassCounts RelPropertyTypeClassCounts NodeRangeCardinality RelRangeCardinality
		StoredCommitFloor MemoryStats ShardAccessStats OpenStats PropertyIndexValidEndStats ValueDictionaryStats
		StorageStats`)
	// Declarations, registries, meta writes, flushes, rotations, holds, Clear and Close.
	add(toAll, `CreateCompositePropertyIndex CreateHighFrequencyIndex CreatePropertyIndex CreatePropertyIndexWithOptions
		CreatePropertyIndexCharged CreateRelPropertyIndex CreateRelPropertyIndexWithOptions CreateRelTemporalIndex
		CreateTemporalIndex CreateVectorIndex CreateVectorIndexWithOptions DeclareUniqueOwnerIndex
		MarkUniqueOwnerIndexReady DropCompositePropertyIndex DropHighFrequencyIndex DropPropertyIndex
		DropRelPropertyIndex DropRelTemporalIndex DropTemporalIndex DropUniqueOwnerIndex DropVectorIndex DurableFlush Flush
		ForceRotate RotateHotShard HoldShardsAt MetaSet MetaSetDurable MetaSetDurableRaising SaveLabelRegistry
		SavePropertyKeyRegistry SaveRelTypeRegistry SaveRegistries SetLabelRegistry SetNameRegistries
		SetPropertyKeyRegistry SetValidAxis HoldMutationFlushes ReleaseMutationFlushes RecoverBackgroundError Clear Close`)
	// Transactions: the graph's Tx and Batch refuse first; the store's stamps panic with the refusal.
	add(refused, `WriteStamp ScopeCreatedSince`)
	add(refused, `MintNodeIDForWriter MintRelIDForWriter`) // parts of a day and write streams do not mix
	add(noop, `Parts`)
	// The change log.
	add(refused, `ChangeFeed ChangeLogFloor DropChangesThrough ForEachChange LastCommittedLSN MintedLSN RecoverChangeLog
		BeginLogScope CommitLogScope DiscardLogScope`)
	// Archive, purge, shard move and maintenance, history compaction.
	add(refused, `ArchiveNode RestoreNode DropRelShardsBefore PurgeNodesByIDs PurgeNodesByLabelBefore
		PurgeNodesByLabelValidToBefore PurgeRelsByTypeBefore LogRangePurge LogRelRangePurge MoveShard RebuildCatalog
		RunRepair VerifyShard CompactNodeHistory CompactRelHistory`)
	// Walks ordered by value, column reads, vector search and planner sketches across streams.
	add(refused, `ForEachNodeByLabelPropertyPrefix ForEachNodeByLabelPropertyRangeOrdered ForEachRelByTypePropertyPrefix
		ForEachRelByTypePropertyRangeOrdered DocValuesSnapshot DocValuesSnapshotMulti ForEachDocValues
		ForEachDocValuesMulti SearchNearestFiltered SearchNearestNodes NodePropertyNDV NodePropertyStats
		NodePropertyBounds RelPropertyBounds`)
	add(noop, `CountsPropertyQueryCandidates CountsRelPropertyQueryCandidates LastCommittedLSNFlushes SetLogDivert
		RefineNodeValidEnd RefineRelValidEnd`)
}

// streamDoorWrites reports whether a door changes the store.
func streamDoorWrites(name string) bool {
	for _, p := range []string{"Put", "Delete", "Replace", "Add", "Remove", "Truncate", "Undo", "Create", "Drop", "Set",
		"Save", "Meta", "Mark", "Seed", "Declare", "Hold", "Release", "Rotate", "Force", "Flush", "Durable", "Note",
		"Refine", "Archive", "Restore", "Purge", "Log", "Move", "Rebuild", "Run", "Compact", "Mint", "Begin", "Commit",
		"Discard", "Recover", "Scope", "Verify"} {
		if strings.HasPrefix(name, p) {
			return true
		}
	}
	return false
}

// routedOrRefused are routed while the node's legs lie in its own stream, and
// refused by name once another stream holds one.
var routedOrRefused = map[string]bool{"DeleteNodeCascade": true, "DeleteNodeWithHistory": true}

// streamDoorArg is a value of type t for a door's call: the stream-1 node or
// relationship for an ID, an ID list in stream 1, a callback that goes on.
func (w *streamsWorld) streamDoorArg(t reflect.Type) reflect.Value {
	switch t {
	case reflect.TypeOf(types.NodeID(0)):
		return reflect.ValueOf(w.peer)
	case reflect.TypeOf(types.RelID(0)):
		return reflect.ValueOf(w.rels[1])
	case reflect.TypeOf([]types.NodeID{}):
		return reflect.ValueOf([]types.NodeID{w.peer})
	case reflect.TypeOf([]types.RelID{}):
		return reflect.ValueOf([]types.RelID{w.rels[1]})
	case reflect.TypeOf([]*types.Node{}):
		return reflect.ValueOf(make([]*types.Node, 1))
	case reflect.TypeOf([]*types.Relationship{}):
		return reflect.ValueOf(make([]*types.Relationship, 1))
	case reflect.TypeOf(uint16(0)):
		return reflect.ValueOf(w.token)
	case reflect.TypeOf([]uint16{}):
		return reflect.ValueOf([]uint16{w.token})
	case reflect.TypeOf(w.labels):
		return reflect.ValueOf(w.labels)
	case reflect.TypeOf(w.relTypes):
		return reflect.ValueOf(w.relTypes)
	case reflect.TypeOf(w.keys):
		return reflect.ValueOf(w.keys)
	case reflect.TypeOf(""):
		return reflect.ValueOf("key")
	case reflect.TypeOf([]string{}):
		return reflect.ValueOf([]string{"key"})
	case reflect.TypeOf(0):
		return reflect.ValueOf(10)
	case reflect.TypeOf(storepkg.ValidStartRange{}):
		return reflect.ValueOf(storepkg.ValidStartRange{From: math.MinInt64, To: math.MaxInt64})
	case reflect.TypeOf((*context.Context)(nil)).Elem():
		return reflect.ValueOf(context.Background())
	}
	switch t.Kind() {
	case reflect.Func:
		return reflect.MakeFunc(t, func([]reflect.Value) []reflect.Value {
			out := make([]reflect.Value, t.NumOut())
			for i := range out {
				out[i] = reflect.Zero(t.Out(i))
				if t.Out(i).Kind() == reflect.Bool {
					out[i] = reflect.ValueOf(true)
				}
			}
			return out
		})
	case reflect.Pointer:
		return reflect.New(t.Elem())
	}
	return reflect.Zero(t)
}

// Every door of a store with streams answers as the class table says: a
// refused door refuses by name before any effect, every other door answers
// without a refusal and without reaching the router's own state.
func TestStreams_EveryDoorAnswersAsItsColumn(t *testing.T) {
	w := newStreamsWorld(t, "")
	// One door of each column, with the answer of the one graph.
	nodes, errN := w.ts.NodeCount()
	rels, errR := w.ts.RelationshipCount()
	in, errI := w.ts.IncomingDegree(w.hub, w.token)
	out, errO := w.ts.OutgoingDegree(w.peer, w.token)
	_, errG := w.ts.GetNode(w.peer)
	_, errH := w.ts.GetRelationship(w.rels[0])
	if err := errors.Join(errN, errR, errI, errO, errG, errH); err != nil || nodes != 2 || rels != 2 || in != 2 || out != 2 {
		t.Fatalf("nodes %d, relationships %d, hub in %d, peer out %d, want 2 each (%v)", nodes, rels, in, out, err)
	}
	for i, st := range w.ts.StreamStores() {
		if ok := st.UniqueOwnerIndexDeclared(w.token, "key"); !ok {
			t.Fatalf("stream %d lacks the unique declaration sent to all", i)
		}
	}
	rt := reflect.TypeOf(w.ts)
	var doors []string
	for i := 0; i < rt.NumMethod(); i++ {
		name := rt.Method(i).Name
		if strings.HasSuffix(name, "ForTest") {
			continue
		}
		if _, ok := streamDoors[name]; !ok {
			t.Errorf("door %s is not in the class table", name)
		}
		if name != "Clear" && name != "Close" {
			doors = append(doors, name)
		}
	}
	// Reads first, so each sees the world as written.
	sort.SliceStable(doors, func(i, j int) bool { return !streamDoorWrites(doors[i]) && streamDoorWrites(doors[j]) })
	for name := range streamDoors {
		if _, ok := rt.MethodByName(name); !ok {
			t.Errorf("class table names %s, which the store lacks", name)
		}
	}
	for _, name := range append(doors, "Clear", "Close") {
		m, _ := rt.MethodByName(name)
		args := []reflect.Value{reflect.ValueOf(w.ts)}
		for i := 1; i < m.Type.NumIn(); i++ {
			args = append(args, w.streamDoorArg(m.Type.In(i)))
		}
		var err error
		func() {
			defer func() {
				if p := recover(); p != nil {
					if e, ok := p.(error); ok && errors.Is(e, storepkg.ErrStreamsRefused) {
						err = e
						return
					}
					t.Errorf("%s panicked: %v", name, p)
				}
			}()
			for _, out := range m.Func.Call(args) {
				if e, ok := out.Interface().(error); ok && e != nil {
					err = e
				}
			}
		}()
		refusedHere := errors.Is(err, storepkg.ErrStreamsRefused)
		switch col := streamDoors[name]; {
		case col == refused && (!refusedHere || !strings.Contains(err.Error(), name)):
			t.Errorf("%s answered %v, want a refusal naming it", name, err)
		case col != refused && refusedHere && !routedOrRefused[name]:
			t.Errorf("%s (%s) refused: %v", name, col, err)
		}
		if os.Getenv("STREAMS_DOORS_DEBUG") != "" && err != nil {
			t.Logf("%s: %v", name, err)
		}
	}
}

// The refusals that are no door of the store: a transaction and a batch on
// the graph, a batch whose IDs lie in two streams, and an open of a store
// with streams on a directory that holds one.
func TestStreams_RefusedBeyondTheDoors(t *testing.T) {
	dir := t.TempDir()
	w := newStreamsWorld(t, dir)
	_, errTx := w.g.Tx().Begin()
	_, errBatch := w.g.Batch().New()
	errSpan := w.ts.DeleteRelationshipsBatch(w.rels[:])
	if err := w.g.Close(); err != nil {
		t.Fatal(err)
	}
	_, errReopen := tiered.New(tiered.Config{DataDir: dir, RefLabels: []string{"File", "Proc"}, Streams: 2})
	for _, c := range []struct {
		door string
		err  error
	}{{"Tx", errTx}, {"Batch", errBatch}, {"DeleteRelationshipsBatch (a batch over several streams)", errSpan}, {"New (reopen)", errReopen}} {
		if !errors.Is(c.err, storepkg.ErrStreamsRefused) || !strings.HasSuffix(c.err.Error(), c.door) {
			t.Errorf("%s: %v, want the refusal naming it", c.door, c.err)
		}
	}
}

// A node's leg stub is kept at the node's own stream: after Close, stream 0
// opened as a store of its own still marks stream 1 as holding a leg of hub.
func TestStreams_LegStubSurvivesClose(t *testing.T) {
	dir := t.TempDir()
	w := newStreamsWorld(t, dir)
	if err := w.g.Close(); err != nil {
		t.Fatal(err)
	}
	st, err := tiered.New(tiered.Config{DataDir: filepath.Join(dir, "stream-00"), RefLabels: []string{"File", "Proc"},
		ShardWindow: 24 * time.Hour, ShardWindowLocation: time.UTC, MintAtValidFrom: true, RelsByMint: true,
		AdjacencyByValidStart: true, ReadOnly: true, Clock: func() time.Time { return byStartClock }})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	var key [8]byte
	binary.BigEndian.PutUint64(key[:], uint64(w.hub))
	stub, err := st.MetaGet("streams/legs/" + string(key[:]))
	if err != nil || len(stub) != 4 || binary.BigEndian.Uint32(stub) != 1<<1 {
		t.Fatalf("hub's stub %x (%v), want stream 1 marked", stub, err)
	}
}
