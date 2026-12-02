package store

import (
	"errors"
	"fmt"
	"time"

	snowflake "github.com/bds421/rho-snowflake-2026"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// Capability interfaces: narrowed views of the full Store contract, all
// embedded into Store (store.go). Optional capabilities are type-asserted by
// consumers before use; MandatoryStore lists the required ones.

// Lifecycle is the always-mandatory housekeeping subset every backend must
// implement. Close releases resources; Clear truncates without removing
// registries (a graph-layer concern). Nil concrete store receivers return
// ErrNilStore from lifecycle methods rather than panicking.
type Lifecycle interface {
	// Clear removes all entities, indexes, history, and counters.
	// Registries (label/reltype tokens) are a graph-layer concern and
	// untouched.
	Clear() error
	// Close releases any resources held by the store. Idempotent.
	Close() error
}

// ReadOnlyCapability reports a store opened read-only (badger and tiered
// Config.ReadOnly): it refuses every write, and the graph over it writes
// nothing, at Close neither (no registry, no commit-clock floor).
type ReadOnlyCapability interface {
	ReadOnlyStore() bool
}

// NodeCRUDCapability is the node-mutation surface (mandatory), including the
// label-mutation helpers; they validate that the supplied current row adds or
// removes exactly the requested token.
type NodeCRUDCapability interface {
	PutNode(n *types.Node) error
	GetNode(id types.NodeID) (*types.Node, error)
	ReplaceNode(n *types.Node) error
	// DeleteNode removes only an unconnected node row. Backends return
	// ErrInvalidStoreMutation instead of orphaning connected relationships.
	DeleteNode(id types.NodeID) error

	// DeleteNodeCascade removes the node and every relationship it
	// participates in. Used when the graph layer needs a single-call
	// delete that the store can implement atomically.
	DeleteNodeCascade(id types.NodeID) error

	RemoveNodeLabelToken(id types.NodeID, tok uint16, updatedNode *types.Node) error
	AddNodeLabelToken(id types.NodeID, tok uint16, updatedNode *types.Node) error
}

// NodeIntegrityHashCapability is OPTIONAL: a live node's integrity hash without
// the full node. It still validates that the node exists.
type NodeIntegrityHashCapability interface {
	NodeIntegrityHash(id types.NodeID) (string, error)
}

// EndpointIntegrityHashCapability is OPTIONAL: both endpoint hashes under one read window.
type EndpointIntegrityHashCapability interface {
	EndpointIntegrityHashes(startID, endID types.NodeID) (string, string, error)
}

// EntityLendCapability is OPTIONAL. LendNode / LendRelationship return the
// store's current row by ID WITHOUT the defensive copy: the shared, FROZEN
// pointer the plural reads hand out, a snapshot at the read that later writes
// do not refresh. Frozen mutators fail (ErrFrozenNode / ErrFrozenRelationship, or
// panic for the no-error ones); DeepCopy thaws. The store never mutates a lent row
// (a write replaces it). Errors: typed not-found, ErrInvalidStoreMutation for a
// malformed ID, ErrStoreClosed.
type EntityLendCapability interface {
	LendNode(id types.NodeID) (*types.Node, error)
	LendRelationship(id types.RelID) (*types.Relationship, error)
}

// EntityLendBatchCapability is OPTIONAL: EntityLendCapability for many IDs
// in one read. LendNodesSorted sets out[i] to the row LendNode(ids[i]) lends,
// or nil where the entity does not exist; ids are ascending (duplicates
// allowed), already validated, and len(out) == len(ids). Any other read
// error aborts the call, and out is then undefined (some slots set, others
// stale). Badger serves a call from one read snapshot (rows missing from its
// cache are read in key order and not cached); memory under one read lock;
// tiered under one move read lock, each shard pinned in turn and read with
// the shard's per-ID LendNode, so its cache promotes the hits and keeps the
// rows it reads (callers lend the same rows again). LendRelationshipsSorted
// is the relationship mirror.
type EntityLendBatchCapability interface {
	LendNodesSorted(ids []types.NodeID, out []*types.Node) error
	LendRelationshipsSorted(ids []types.RelID, out []*types.Relationship) error
}

// EntityLendBatchMeteredCapability is OPTIONAL (RH list R2): LendNodesSorted
// under a read budget (WithReadBudget). The store counts in meter the work it
// alone sees, such as the closed shards it opens (ReadWork.ShardOpens), and
// refuses with a *ReadBudgetError before the work that would pass a limit. A
// nil meter is LendNodesSorted. Tiered.
type EntityLendBatchMeteredCapability interface {
	LendNodesSortedMetered(ids []types.NodeID, out []*types.Node, meter *ReadMeter) error
}

// RelLendBatchMeteredCapability is EntityLendBatchMeteredCapability for
// LendRelationshipsSorted; its miss probe over the other shards counts their
// opens too. Tiered.
type RelLendBatchMeteredCapability interface {
	LendRelationshipsSortedMetered(ids []types.RelID, out []*types.Relationship, meter *ReadMeter) error
}

// PropertyQueryCandidatesMeteredCapability is OPTIONAL: the store's
// NodesByLabelAndProperty, NodesByLabelAndPropertyKeys and
// NodesByLabelAndProperties (the composite lookup) count, under the
// read meter in opts, each node they examine (an index's matches, or a label
// scan's every node) as a candidate before they filter or decode it, so the
// graph counts none after (READBUDGET step 8); so does the ID-only lookup
// NodeIDsByLabelAndPropertyKeys (R2, Sigma doors). Native badger, sharded,
// tiered.
type PropertyQueryCandidatesMeteredCapability interface {
	CountsPropertyQueryCandidates()
}

// RelPropertyQueryCandidatesMeteredCapability is the relationship twin (R2,
// Sigma doors): the store's RelationshipsByTypeAndProperty and
// RelationshipsByTypeAndPropertyKeys count, under the read meter in opts, each
// relationship they examine (an index's matches, or the type scan's every
// relationship) as a candidate before they filter or decode it, and count the
// bytes of each row they decode (ReadWork.DecodedBytes), so the graph counts
// none after. Native badger, sharded, tiered.
type RelPropertyQueryCandidatesMeteredCapability interface {
	CountsRelPropertyQueryCandidates()
}

// NodesByLabelMeteredCapability is OPTIONAL (RH list R2, Sigma doors group D):
// NodesByLabel's current-members read under the read meter in opts, counting
// each member of the label as a candidate where the store lists it, before its
// row is read: a label index in RAM counts its whole set before the list is
// built, one kept on disk (LabelIndexOnDisk) each entry as its walk produces it
// and each pending add, so a read past its Candidates limit stops at the entry
// that passes it. The stored bytes of each row decoded count in DecodedBytes
// and, on tiered, each closed shard opened in ShardOpens, before the open. The
// answer is NodesByLabel's. Only the current read is counted: a temporal filter
// in opts reads, and counts, as NodesByLabel (the graph refuses it under a
// budget). A nil meter in opts is NodesByLabel. Badger, sharded and tiered.
type NodesByLabelMeteredCapability interface {
	NodesByLabelMetered(token uint16, opts QueryOpts) ([]*types.Node, error)
}

// NodesByIDsMeteredCapability is OPTIONAL (RH list R2): GetNodesByIDs counting
// in t the stored bytes of each row the store decodes, before the decode
// (ReadWork.DecodedBytes), and returning the budget error instead of the rows
// past a limit. A row the entity cache serves decodes nothing and counts
// nothing. A nil t is GetNodesByIDs. Badger, sharded and tiered.
type NodesByIDsMeteredCapability interface {
	GetNodesByIDsMetered(ids []types.NodeID, t *ReadTally) ([]*types.Node, error)
}

// RelsByIDsMeteredCapability is OPTIONAL (RH list R2): GetRelationshipsByIDs
// counting in t the stored bytes of each row the store decodes, before the
// decode (ReadWork.DecodedBytes), each closed shard it is about to open
// (ShardOpens, tiered) and returning the budget error instead of the rows past
// a limit. A row the entity cache serves decodes nothing and counts nothing. A
// nil t is GetRelationshipsByIDs. Badger, sharded and tiered.
type RelsByIDsMeteredCapability interface {
	GetRelationshipsByIDsMetered(ids []types.RelID, t *ReadTally) ([]*types.Relationship, error)
}

// ScanOrderCapability is OPTIONAL: whether the streaming label and type scans
// (ForEachNodeByLabel, ForEachRelByType) walk members in ascending ID order from
// a list kept between scans (true: no per-scan collect or sort) or collect and
// sort per scan unless NoSort (false). A store without it is assumed to sort.
type ScanOrderCapability interface {
	LabelScanKeepsOrder(labelToken uint16) bool
	TypeScanKeepsOrder(relTypeToken uint16) bool
}

// AdjacentEndpointOrdinalCapability is OPTIONAL: ForEachAdjacentEndpoint with the
// dense ordinals (OrdinalCapability) of each relationship and its other endpoint;
// 0 where none is numbered or the other endpoint has no current row any more. Order and isolation as ForEachAdjacentEndpoint.
type AdjacentEndpointOrdinalCapability interface {
	ForEachAdjacentEndpointOrdinal(nid types.NodeID, typeToken uint16, incoming bool,
		fn func(rel types.RelID, relOrdinal uint32, other types.NodeID, otherOrdinal uint32) bool) error
}

// ReadCosts states what a store's read doors cost through the graph, in
// nanoseconds per row: nominal magnitudes for a planner to price access paths
// per backend, not a promise. "Held" rows stay decoded in RAM, "decoded" rows
// are read from the backing store. HeldRows: -1 every row, 0 a byte budget
// governs, n up to n rows per kind (per shard on tiered and sharded).
type ReadCosts struct {
	Backend  string // "memory", "badger", "tiered", "sharded"
	HeldRows int

	LendHeld, LendDecoded                 float64 // a by-ID read (Lend)
	ScanRowHeld, ScanRowDecoded           float64 // a streaming label or type scan, per row
	AdjacencyRelHeld, AdjacencyRelDecoded float64 // ForEachOutgoing / ForEachIncoming, per relationship
}

// HistoryCounts is how many nodes and relationships have history rows (the IDs
// ForEachNodeHistoryID / ForEachRelHistoryID visit, deleted entities included).
// A temporal read by property value resolves every node with history, so a
// planner prices it with Nodes.
type HistoryCounts struct {
	Nodes int
	Rels  int
}

// HistoryCountCapability is OPTIONAL: the store's HistoryCounts, exact, without
// a pass per call. Tiered states none (an archive or restore could be counted twice).
type HistoryCountCapability interface {
	NodeHistoryCount() (int, error)
	RelHistoryCount() (int, error)
}

// HistoryPresenceCapability is OPTIONAL: whether one entity has at least one
// history row, without reading the rows. Equals len(GetNodeHistory(id)) > 0
// (len(GetRelHistory(id)) > 0) at every moment, pending writes included; an
// invalid id returns the same error.
type HistoryPresenceCapability interface {
	HasNodeHistory(id types.NodeID) (bool, error)
	HasRelHistory(id types.RelID) (bool, error)
}

// ReadCostCapability is OPTIONAL: the store's ReadCosts. A store without it
// states none.
type ReadCostCapability interface {
	ReadCosts() ReadCosts
}

// RelationshipCRUDCapability is the relationship-mutation surface.
type RelationshipCRUDCapability interface {
	PutRelationship(r *types.Relationship) error
	GetRelationship(id types.RelID) (*types.Relationship, error)
	ReplaceRelationship(r *types.Relationship) error
	DeleteRelationship(id types.RelID) error
}

// AdjacencyCapability is the outgoing/incoming relationship lookup surface plus
// the batch ForNodes variants (mandatory). Explicit node IDs are all-or-error:
// a missing requested node returns ErrNodeNotFound; an existing node without
// matches yields an empty result.
type AdjacencyCapability interface {
	OutgoingRelationships(nodeID types.NodeID, typeToken uint16) ([]*types.Relationship, error)
	IncomingRelationships(nodeID types.NodeID, typeToken uint16) ([]*types.Relationship, error)

	OutgoingRelationshipsForNodes(nodeIDs []types.NodeID, typeToken uint16) (map[types.NodeID][]*types.Relationship, error)
	IncomingRelationshipsForNodes(nodeIDs []types.NodeID, typeToken uint16) (map[types.NodeID][]*types.Relationship, error)
}

// AdjacencyMeteredCapability is OPTIONAL (RH list R2): OutgoingRelationships
// and IncomingRelationships under a read budget. Each adjacency entry the read
// examines counts in t as a candidate before it is collected (RAM: the node's
// set, counted before the list is built; on disk: each entry as the iterator
// produces it), each row it decodes counts its stored bytes before the decode
// (ReadWork.DecodedBytes) and, on tiered, each closed shard it is about to open
// counts first (ShardOpens, the mint-placed rels of a reference node
// included); a read past the budget returns the *ReadBudgetError instead of
// the rows. A nil t is the plain door. Badger, sharded and tiered.
type AdjacencyMeteredCapability interface {
	OutgoingRelationshipsMetered(nodeID types.NodeID, typeToken uint16, t *ReadTally) ([]*types.Relationship, error)
	IncomingRelationshipsMetered(nodeID types.NodeID, typeToken uint16, t *ReadTally) ([]*types.Relationship, error)
}

// AdjacencyValidStartCapability is OPTIONAL (VALIDSTART): the reads of the
// version-aware adjacency doors under a valid-start filter
// (QueryOpts.ValidStartFrom..ValidStartTo), each bounded by it. The
// relationship doors are OutgoingRelationshipsMetered / Incoming... and the
// ex-adjacency door ForEachExAdjacentRelIDMetered (a nil t: the plain door),
// except that they may leave out a relationship no current or history row of
// which starts in starts: the graph applies the filter to every version it
// hands out, so the store only bounds the work. Tiered skips each closed shard
// whose sealed range of relationship starts misses starts; the hot shard, an
// open shard and a shard without a recorded range are read.
type AdjacencyValidStartCapability interface {
	OutgoingRelationshipsValidStart(nodeID types.NodeID, typeToken uint16, starts ValidStartRange, t *ReadTally) ([]*types.Relationship, error)
	IncomingRelationshipsValidStart(nodeID types.NodeID, typeToken uint16, starts ValidStartRange, t *ReadTally) ([]*types.Relationship, error)
	ForEachExAdjacentRelIDValidStart(nodeID types.NodeID, incoming bool, starts ValidStartRange, t *ReadTally, fn func(types.RelID) bool) error
}

// AdjacencyByValidStartCapability is OPTIONAL: a node's live relationships of
// one type (the rows Outgoing/IncomingRelationships return) whose start on the
// store's valid axis lies in starts, handed to fn in the order of (start, ID),
// descending when asked, after starts.After when it is set; fn returning false
// ends the read. The store seeks to the place, so its cost does not depend on
// where the place lies. The store reads them
// from an index ordered by start: it counts in t one candidate per entry it
// visits, and visits fewer than twice the rows it hands to fn plus two, plus
// on badger the buffered deletes and the entries whose row is gone. fn runs
// outside the store's lock and may read the store; rows are frozen. A node the
// store does not hold is ErrNodeNotFound. KeepsAdjacencyByValidStart reports
// whether the store keeps the order; the graph refuses the door
// (ErrAdjacencyByValidStartUnsupported) on a store without the capability or
// that does not keep it, before it looks at the type or the node. Memory
// (unless it has declared segment types); badger and tiered when the store
// was made with the option (badger.Config.AdjacencyByValidStart,
// tiered.Config.AdjacencyByValidStart).
type AdjacencyByValidStartCapability interface {
	KeepsAdjacencyByValidStart() bool
	ForEachAdjacentRelByValidStart(nodeID types.NodeID, typeToken uint16, incoming bool, starts ValidStartRange, descending bool, t *ReadTally, fn func(*types.Relationship) bool) error
}

// AdjacentEnd is one relationship at a node without its row: its ID, its
// start on the store's valid axis, the node at its other end, and whether its
// transaction time has ended or it is deleted.
type AdjacentEnd struct {
	Rel    types.RelID
	Start  types.Instant
	Other  types.NodeID
	Closed bool
}

// AdjacentEndOf is rel, which starts at start on the store's valid axis, as
// the read of a node's incoming or outgoing relationships hands it out.
func AdjacentEndOf(rel *types.Relationship, start types.Instant, incoming bool) AdjacentEnd {
	other := rel.EndNodeID()
	if incoming {
		other = rel.StartNodeID()
	}
	_, txTo, deleted := rel.TxStamps()
	return AdjacentEnd{Rel: rel.ID(), Start: start, Other: other, Closed: txTo != 0 || deleted != 0}
}

// AdjacentEndsCapability is OPTIONAL: the read of
// AdjacencyByValidStartCapability with each relationship handed to fn as its
// AdjacentEnd, in the same order and under the same count of candidates. A
// store that keeps the relationships of a past day apart from the node
// (tiered: a cold day shard) names them beside the node the first time the
// read reaches that day, and answers the next reads from those entries
// without opening the day, as long as nothing has written to it.
// KeepsAdjacentEnds reports whether the store has the door; on a store
// without it the graph reads the rows and hands out the same.
type AdjacentEndsCapability interface {
	KeepsAdjacentEnds() bool
	ForEachAdjacentEnd(nodeID types.NodeID, typeToken uint16, incoming bool, starts ValidStartRange, descending bool, t *ReadTally, fn func(AdjacentEnd) bool) error
}

// DegreeCapability is OPTIONAL: a node's type-filtered relationship count from
// the adjacency index, without materializing. Equals the length of the matching
// AdjacencyCapability result except for transient crash-induced orphan index
// entries, which repair/restart reconciles. Without it the graph layer uses
// len(Outgoing/IncomingRelationships).
type DegreeCapability interface {
	OutgoingDegree(nodeID types.NodeID, typeToken uint16) (int, error)
	IncomingDegree(nodeID types.NodeID, typeToken uint16) (int, error)
}

// AdjacencyDepthCapability is OPTIONAL: the adjacency reads scoped to the
// shard tiers QueryOpts.Depth names, for a store whose adjacency can lie on
// tiered shards (tiered.Config.RelsByMint). DepthAll is the plain door.
// The graph layer uses it for the doors that take QueryOpts
// (ForEachAdjacentRelAt / ForEachAdjacentEndpointAt) when opts.Depth is not
// DepthAll; without it Depth does not narrow adjacency.
type AdjacencyDepthCapability interface {
	OutgoingRelationshipsByDepth(nodeID types.NodeID, typeToken uint16, depth ShardDepth) ([]*types.Relationship, error)
	IncomingRelationshipsByDepth(nodeID types.NodeID, typeToken uint16, depth ShardDepth) ([]*types.Relationship, error)
	ForEachExAdjacentRelIDByDepth(nodeID types.NodeID, incoming bool, depth ShardDepth, fn func(types.RelID) bool) error
}

// BulkReadCapability is the unfiltered/label-filtered listing surface (export,
// snapshot, the ByLabel / ByType query shapes).
type BulkReadCapability interface {
	NodesByLabel(token uint16, opts QueryOpts) ([]*types.Node, error)
	RelationshipsByType(token uint16, opts QueryOpts) ([]*types.Relationship, error)

	AllNodes(opts QueryOpts) ([]*types.Node, error)
	AllRelationships(opts QueryOpts) ([]*types.Relationship, error)
	GetNodesByIDs(ids []types.NodeID) ([]*types.Node, error)
	GetRelationshipsByIDs(ids []types.RelID) ([]*types.Relationship, error)
}

// BatchCapability is the batched-mutation surface (BatchBuilder, import).
// All-or-nothing: empty/nil input returns nil. Delete batches treat duplicate IDs
// as one deletion. DeleteNodesBatch removes only unconnected node rows. Duplicate
// IDs are coalesced before validation and counter/index updates. Connected node
// deletes must use graph-level cascade or history-aware delete flows.
type BatchCapability interface {
	PutNodesBatch(nodes []*types.Node) error
	PutRelationshipsBatch(rels []*types.Relationship) error
	DeleteNodesBatch(ids []types.NodeID) error
	DeleteRelationshipsBatch(ids []types.RelID) error
}

// PreEncodedPutCapability is OPTIONAL: the ingest apply-side fast path (ADR-0006
// §4.5). PutNodesBatchPreEncoded behaves as PutNodesBatch for nodes whose v2
// entity-row wire was pre-encoded (transaction-time tail patched with the
// applier's TxFrom), skipping the second msgpack pass. wireBodies[i] nil means
// "re-encode node i"; a backend MUST then treat it exactly as PutNodesBatch, so
// persisted bytes are identical either way. Provenance is the typed in-process
// buffer, never sniffed from stored bytes. Only the native memory and badger
// stores implement it; the change-log put body stays the untokenized
// encode-at-flush form (feed parity).
type PreEncodedPutCapability interface {
	PutNodesBatchPreEncoded(nodes []*types.Node, wireBodies [][]byte) error
}

// PreEncodedPutLogCapability is OPTIONAL: the change-log extension of
// PreEncodedPutCapability. logBodies[i], when non-nil, is the pre-encoded
// ChangeNodePut payload for nodes[i] and MUST be used verbatim as the record
// body; nil means "build at the door" (byte-identical result). With the
// change-log off it behaves as PutNodesBatchPreEncoded.
type PreEncodedPutLogCapability interface {
	PutNodesBatchPreEncodedLog(nodes []*types.Node, wireBodies, logBodies [][]byte) error
}

// OwnedPreEncodedPutCapability is OPTIONAL: PutNodesBatchPreEncodedLog with
// ownership transfer. The caller never reads or mutates the nodes again, so the
// store MAY freeze them in place and cache them without a deep copy. Behaviour
// is undefined if the caller touches a node afterwards; use only for write-only
// creates whose results are not returned (the ingest bulk door, gated by the
// graph layer). A pure allocation optimization.
type OwnedPreEncodedPutCapability interface {
	PutNodesBatchOwnedPreEncoded(nodes []*types.Node, wireBodies, logBodies [][]byte) error
}

// HistoryCapability is the version-history surface (mandatory). The atomic
// ReplaceWith*History and Delete*WithHistory methods avoid a crash window between
// the history write and the data write. DeleteNodeWithHistory relTombstones must
// cover every live connected relationship exactly once.
type HistoryCapability interface {
	ReplaceNodeWithHistory(current *types.Node, prevVersion uint32, prevState *types.Node) error
	ReplaceRelWithHistory(current *types.Relationship, prevVersion uint32, prevState *types.Relationship) error

	PutNodeVersion(id types.NodeID, version uint32, n *types.Node) error
	GetNodeVersion(id types.NodeID, version uint32) (*types.Node, error)
	GetNodeHistory(id types.NodeID) ([]*types.Node, error)
	TruncateNodeHistory(id types.NodeID, keepVersions int) error

	PutRelVersion(id types.RelID, version uint32, r *types.Relationship) error
	GetRelVersion(id types.RelID, version uint32) (*types.Relationship, error)
	GetRelHistory(id types.RelID) ([]*types.Relationship, error)
	TruncateRelHistory(id types.RelID, keepVersions int) error

	RemoveNodeLabelTokenWithHistory(id types.NodeID, tok uint16, updatedNode *types.Node,
		prevVersion uint32, prevState *types.Node) error
	AddNodeLabelTokenWithHistory(id types.NodeID, tok uint16, updatedNode *types.Node,
		prevVersion uint32, prevState *types.Node) error

	DeleteNodeWithHistory(id types.NodeID, prevNodeVersion uint32, nodeTombstone *types.Node, relTombstones []RelTombstone) error
	DeleteRelWithHistory(id types.RelID, prevVersion uint32, tombstone *types.Relationship) error
}

// TransactionTimeQueryCapability is OPTIONAL: transaction-time reads under one
// read window without materializing every history slice. Single-entity misses
// return ErrVersionNotFound; bulk queries omit misses and return nil, nil when
// nothing existed at txTime.
type TransactionTimeQueryCapability interface {
	NodeAsOf(id types.NodeID, txTime types.Instant) (*types.Node, error)
	RelAsOf(id types.RelID, txTime types.Instant) (*types.Relationship, error)
	NodesAsOf(txTime types.Instant) ([]*types.Node, error)
	RelsAsOf(txTime types.Instant) ([]*types.Relationship, error)
}

// TransactionTimeQueryMeteredCapability is OPTIONAL (RH list R2): NodeAsOf
// and RelAsOf under a read budget. The answer is the plain door's at the same
// pin; every row the store decodes to reach it counts its stored bytes in t
// before the decode, and a read past the budget returns the *ReadBudgetError
// instead of the row. A nil t is the plain door. Badger and memory (which
// decodes nothing) offer it.
type TransactionTimeQueryMeteredCapability interface {
	NodeAsOfMetered(id types.NodeID, txTime types.Instant, t *ReadTally) (*types.Node, error)
	RelAsOfMetered(id types.RelID, txTime types.Instant, t *ReadTally) (*types.Relationship, error)
}

// NodeStampsMeteredCapability is OPTIONAL (RH list R2): the node presence and
// stamp reads behind HasHistoryCtx and LatestStampsCtx under a read budget.
// The answers are HasNodeHistory's, NodeCurrentStamps' and
// NodeHistoryStamps'; each closed shard the read is about to open counts in t
// first (ShardOpens) and a read past the budget returns the
// *ReadBudgetError. Tiered offers it (the other stores open no shard).
type NodeStampsMeteredCapability interface {
	HasNodeHistoryMetered(id types.NodeID, t *ReadTally) (bool, error)
	NodeCurrentStampsMetered(id types.NodeID, t *ReadTally) (RowStamps, error)
	NodeHistoryStampsMetered(id types.NodeID, t *ReadTally) (txFrom, txTo types.Instant, has bool, err error)
}

// RelStampsMeteredCapability is OPTIONAL (RH list R2): NodeStampsMeteredCapability
// for relationships, behind Rels().HasHistoryCtx and LatestStampsCtx. The
// answers are HasRelHistory's, RelCurrentStamps' and RelHistoryStamps'; each
// closed shard the read is about to open counts in t first (ShardOpens) and a
// read past the budget returns the *ReadBudgetError. Tiered offers it (the
// other stores open no shard).
type RelStampsMeteredCapability interface {
	HasRelHistoryMetered(id types.RelID, t *ReadTally) (bool, error)
	RelCurrentStampsMetered(id types.RelID, t *ReadTally) (RowStamps, error)
	RelHistoryStampsMetered(id types.RelID, t *ReadTally) (txFrom, txTo types.Instant, has bool, err error)
}

// NodeAsOfWalkCapability is OPTIONAL: one node's as-of read for a store that
// has no TransactionTimeQueryCapability, walking the node's versions newest
// first when it can. ok false says this node needs the whole chain (its rows may
// span parts of the store); with ok true, a miss returns ErrVersionNotFound.
type NodeAsOfWalkCapability interface {
	NodeAsOfWalk(id types.NodeID, txTime types.Instant) (n *types.Node, ok bool, err error)
}

// ReadSnapshotAsOfWalkCapability is OPTIONAL on a ReadSnapshot. It resolves
// an as-of read on one proven owner, using the snapshot's tally for routing,
// liveness, history and row reads. All probes and copies must be admitted
// before work. A refusal is returned immediately, never as a decline.
// ok false with no error requests the ordinary admitted whole-chain fallback
// when history may span owners. With ok true, absence is ErrVersionNotFound.
// Returned rows follow the snapshot's visibility contract; the caller copies
// them before normalizing temporal metadata.
type ReadSnapshotAsOfWalkCapability interface {
	NodeAsOfWalk(id types.NodeID, txTime types.Instant) (*types.Node, bool, error)
	RelAsOfWalk(id types.RelID, txTime types.Instant) (*types.Relationship, bool, error)
}

// ReadSnapshotHistoryBoundsCapability is OPTIONAL on a ReadSnapshot. It proves
// the maximum stored history version and newest history transaction stamp
// (TxFrom, TxTo or DeletedAt) without enumerating the history. The proof must
// cover every history row visible at the call, including other owners. All
// probes, copies and decodes use the snapshot's tally before work.
// The current-row read and proof require the caller's entity and placement
// locks; this lookup does not create an atomic snapshot across owners.
//
// known false requests the ordinary admitted metadata fallback: no proof is
// available for this state. A refusal or corruption is an error, never a
// successful proof or a silent decline. Implementations must not build a
// history-sized sidecar to answer this capability.
type ReadSnapshotHistoryBoundsCapability interface {
	NodeHistoryBounds(id types.NodeID) (version uint32, newest types.Instant, known bool, err error)
	RelHistoryBounds(id types.RelID) (version uint32, newest types.Instant, known bool, err error)
}

// LabelTxMembershipCapability is OPTIONAL: enumerates the node IDs that carried
// a label in a stored version and are not among its current members (the
// label index), each with firstTxFrom, a lower bound on the transaction time of
// its earliest acquisition, so a pinned label scan costs O(matches) instead of
// the whole history fold. A caller unites the label's current members: they
// may be streamed too (memory streams every node that ever carried the label),
// and badger streams none since TXMEMBERS (v4.90.1), so its RAM grows with
// label removals and deletes, not with every node ever labelled.
//
// Membership is append-only (removing the label or deleting the node keeps the
// member): the set is a sound superset, the chain resolver stays the authority
// and rejects over-included candidates. firstTxFrom 0 = unknown (never prune);
// pruning is sound only as `pin < firstTxFrom -> skip`.
type LabelTxMembershipCapability interface {
	// ForEachLabelTxMember streams (id, firstTxFrom) for every node that carried
	// token in a stored version and does not carry it in its current row, and
	// possibly for current members; fn returning false stops. Order unspecified.
	// The sidecar is built lazily on first use (after open or Clear).
	ForEachLabelTxMember(token uint16, fn func(id types.NodeID, firstTxFrom types.Instant) bool) error
}

// RelTypeTxMembershipCapability is the relationship mirror of
// LabelTxMembershipCapability; a rel's type is immutable, so its former members
// are the rels of the type without a current row (deleted) whose history rows
// remain. Same superset, union and prune contract.
type RelTypeTxMembershipCapability interface {
	ForEachRelTypeTxMember(token uint16, fn func(id types.RelID, firstTxFrom types.Instant) bool) error
}

// LabelTxMemberLookupCapability is OPTIONAL: the point form of
// LabelTxMembershipCapability: for each of ids that ever carried token (a
// current member or a former one), fn receives (id, firstTxFrom); others are
// skipped. A current member may come with firstTxFrom 0. Order unspecified; fn
// returning false stops.
type LabelTxMemberLookupCapability interface {
	LabelTxMembersOf(token uint16, ids []types.NodeID, fn func(id types.NodeID, firstTxFrom types.Instant) bool) error
}

// RelTypeTxMemberLookupCapability is the relationship mirror of
// LabelTxMemberLookupCapability.
type RelTypeTxMemberLookupCapability interface {
	RelTypeTxMembersOf(token uint16, ids []types.RelID, fn func(id types.RelID, firstTxFrom types.Instant) bool) error
}

// RelPropertyTxMembershipCapability is OPTIONAL: for a declared
// relationship property index (relType, key) and one canonical value key
// (types.IndexablePropertyValueKey), enumerates the relationships whose rows EVER
// carried that value (current or history, deleted included) with a lower bound
// on the earliest transaction time.
//
// Same contract as RelTypeTxMembershipCapability: append-only sound superset,
// firstTxFrom 0 = unknown. Returns store.ErrIndexNotFound, before calling fn,
// when no rel property index is declared (or it is still being created); the
// caller then folds the full history. The sidecar is built lazily per
// (relType, key) and maintained at every row write; fn runs outside store locks
// and may re-enter the store; returning false stops. Order unspecified.
type RelPropertyTxMembershipCapability interface {
	ForEachRelPropertyTxMember(relTypeToken uint16, propertyKey, valueKey string, fn func(id types.RelID, firstTxFrom types.Instant) bool) error
}

// NodePropertyTxMembershipCapability is the node twin of
// RelPropertyTxMembershipCapability, keyed (label, key): nodes whose rows EVER
// carried the label and the value in the same row. Same contract, including
// ErrIndexNotFound.
type NodePropertyTxMembershipCapability interface {
	ForEachNodePropertyTxMember(labelToken uint16, propertyKey, valueKey string, fn func(id types.NodeID, firstTxFrom types.Instant) bool) error
}

// RelPropertyTxMemberWindowCapability is OPTIONAL: the members
// RelPropertyTxMembershipCapability enumerates for one value, narrowed to those
// whose rows carrying the value may be valid somewhere in [validStart,
// validEnd) as read at transaction time txAt (a TxAt pin; 0 = no pin, every
// row) — a sound superset of the members a valid-time lookup at that pin can
// match — in about O(log n + k) instead of the whole value. validStart >=
// validEnd answers nothing. Same contract otherwise (append-only sound
// superset, firstTxFrom 0 = unknown, store.ErrIndexNotFound before fn when no
// index is declared, each member once, order unspecified); fn runs outside
// store locks. firstTxFrom is a lower bound on the earliest row that carries
// the value and may meet the window at txAt (a store that judges a member's
// rows one at a time, the badger store's definitions kept on disk, gives the
// lowest of the rows that meet, not of every row: the graph prunes by it only
// against the same txAt).
type RelPropertyTxMemberWindowCapability interface {
	ForEachRelPropertyTxMemberDuring(relTypeToken uint16, propertyKey, valueKey string, validStart, validEnd, txAt types.Instant, fn func(id types.RelID, firstTxFrom types.Instant) bool) error
}

// NodePropertyTxMemberWindowCapability is the node twin of
// RelPropertyTxMemberWindowCapability, keyed (label, key) like
// NodePropertyTxMembershipCapability.
type NodePropertyTxMemberWindowCapability interface {
	ForEachNodePropertyTxMemberDuring(labelToken uint16, propertyKey, valueKey string, validStart, validEnd, txAt types.Instant, fn func(id types.NodeID, firstTxFrom types.Instant) bool) error
}

// NodePropertyTxMemberKeysCapability is OPTIONAL, beside
// NodePropertyTxMembershipCapability and NodePropertyTxMemberWindowCapability
// (round 11): their enumerations over several value keys in one call. The
// members are the union over valueKeys of the one-key door's members (same
// arguments otherwise), each entity once with the lowest first transaction
// time of its keys (0, unknown, wins), in no particular order;
// ErrIndexNotFound where the one-key door declines. A store whose one-key
// call reads every shard (tiered, sharded) answers a number's equal keys
// (types.EqualIndexKeys) in one fan-out; without the capability the graph
// asks the one-key doors once per key (same candidates). valueKeys is not
// bounded by the store: tiered and sharded enumerate each distinct key on
// every shard in that one fan-out; the graph passes at most 12
// (types.EqualIndexKeys).
type NodePropertyTxMemberKeysCapability interface {
	ForEachNodePropertyTxMemberKeys(labelToken uint16, propertyKey string, valueKeys []string, fn func(id types.NodeID, firstTxFrom types.Instant) bool) error
	ForEachNodePropertyTxMemberKeysDuring(labelToken uint16, propertyKey string, valueKeys []string, validStart, validEnd, txAt types.Instant, fn func(id types.NodeID, firstTxFrom types.Instant) bool) error
}

// RelPropertyTxMemberKeysCapability is the relationship mirror of
// NodePropertyTxMemberKeysCapability.
type RelPropertyTxMemberKeysCapability interface {
	ForEachRelPropertyTxMemberKeys(relTypeToken uint16, propertyKey string, valueKeys []string, fn func(id types.RelID, firstTxFrom types.Instant) bool) error
	ForEachRelPropertyTxMemberKeysDuring(relTypeToken uint16, propertyKey string, valueKeys []string, validStart, validEnd, txAt types.Instant, fn func(id types.RelID, firstTxFrom types.Instant) bool) error
}

// PropertyTxMemberWindow is the valid-time window and pin of a windowed
// membership enumeration (the KeysDuring forms' validStart, validEnd, txAt).
type PropertyTxMemberWindow struct {
	ValidStart, ValidEnd, TxAt types.Instant
}

// PropertyTxMemberMeteredCapability is OPTIONAL (RH list R2, READBUDGET step
// 6): the KeysCapability enumerations (window nil: ForEach...TxMemberKeys;
// set: ...KeysDuring, same answer) under a read budget. A store that opens
// closed shards to answer (tiered) charges each open to t before it
// (store.ReadTally.ShardOpen) and returns the *ReadBudgetError, before fn,
// past the ShardOpens limit; workers reading shards in parallel stop at their
// next charge once one refused (ReadMeter.Exceeded), and their errors join
// (errors.Is ErrReadBudget). A nil t is the unmetered form. The graph uses it
// for a budgeted property door when the store offers it; a store that opens
// no shard and keeps no member list on disk (sharded, memory) need not.
//
// The store is the one owner of the cost of the read (R2): it charges, through
// t, what it examines and what it holds, each before the work, and no layer
// above counts them again (the graph counts only the members of a store without
// this capability). A member list kept on disk (badger's 0x0C member entries)
// is folded before the first member is handed on: every entry the walk examines
// is counted as a candidate once, when it is met and before its value is read
// (a live entry, a repeat of an entity already collected, an older version, a
// tombstone, an entry the write buffer overrides, an op of the write buffer),
// so the walk stops at the entry that passes the room the meter has left
// (ReadTally.CandidateRoom) without reading it and returns the
// *ReadBudgetError before fn; the buffers it grows (the write buffer's cloned
// values, the fold's entries, the list the fold becomes) are charged as
// BufferBytes before they are made. A list kept in RAM charges its snapshot and
// its window view's walk the same way, and refuses up front the one-time open
// of a value's window view when the value passes the room (the view is a
// persistent structure, not a buffer: the first budgeted reader of a value pays
// that refusal, later readers do not). The limit holds across the value keys of
// a call and, on tiered, across the shards of the fan-out, which charge the one
// meter live and stop at their next charge once one refused: an entity on two
// shards counts twice. Nothing is given back: a read that declines
// (store.ErrIndexNotFound) keeps what its shards walked and the caller's
// fallback counts on top; tiered asks every open shard before any walk, so a
// shard without the index that is open makes the decline cost nothing. The
// lists the fan-out keeps are charged as BufferBytes too.
type PropertyTxMemberMeteredCapability interface {
	ForEachNodePropertyTxMemberMetered(labelToken uint16, propertyKey string, valueKeys []string, window *PropertyTxMemberWindow, t *ReadTally, fn func(id types.NodeID, firstTxFrom types.Instant) bool) error
	ForEachRelPropertyTxMemberMetered(relTypeToken uint16, propertyKey string, valueKeys []string, window *PropertyTxMemberWindow, t *ReadTally, fn func(id types.RelID, firstTxFrom types.Instant) bool) error
}

// CurrentMemberIDsMeteredCapability is MemberIDsCapability under one read tally.
// Native snapshots charge every examined entry as a Candidate before walking
// or copying it, including rejected and repeated entries. They charge ID copies
// and unions as BufferBytes before allocation, and closed shard opens before
// opening. Counts are only preflight hints: admission uses the actual snapshot
// under its owning lock. A nil tally is the plain form.
// A refusal returns no partial ID slice.
type CurrentMemberIDsMeteredCapability interface {
	NodeIDsByLabelMetered(labelToken uint16, t *ReadTally) ([]types.NodeID, error)
	RelIDsByTypeMetered(typeToken uint16, t *ReadTally) ([]types.RelID, error)
}

// MemberGatherMeteredCapability combines the native current-ID snapshots and
// the ever-member enumerations used by effective label and type gathers.
type MemberGatherMeteredCapability interface {
	CurrentMemberIDsMeteredCapability
	TxMemberGatherMeteredCapability
}

// TxMemberGatherMeteredCapability enumerates ever-members under one read tally.
// Each native snapshot charges all entries it copies as Candidates and its
// bytes as BufferBytes before allocation. Badger copies former members; memory
// copies its full ever-member set, including current members listed earlier.
// A first sidecar construction separately charges its row walks, history and
// decodes before work. The consuming callback does not charge copies again.
// The same ownership applies to scans and pages; a nil tally is unmetered.
type TxMemberGatherMeteredCapability interface {
	ForEachLabelTxMemberMetered(token uint16, t *ReadTally, fn func(id types.NodeID, firstTxFrom types.Instant) bool) error
	ForEachRelTypeTxMemberMetered(token uint16, t *ReadTally, fn func(id types.RelID, firstTxFrom types.Instant) bool) error
}

// MemberCountMeteredCapability is OPTIONAL: NodeCountByLabel / RelCountByType
// under a read budget, same answers. A store that must open a closed shard to
// answer (tiered: a cold shard closed without sealed counts, an archive not yet
// opened) charges each open to t before it (ReadTally.ShardOpen) and returns the
// *ReadBudgetError and no count past the limit, the shard left closed. It counts
// no candidate and holds nothing. A nil t is the plain form.
type MemberCountMeteredCapability interface {
	NodeCountByLabelMetered(labelToken uint16, t *ReadTally) (int, error)
	RelCountByTypeMetered(typeToken uint16, t *ReadTally) (int, error)
}

// TxMemberCopyBytes is the logical size (BufferBytes) of one ever-member a
// store copies out of its sidecar for a gather: an ID and a transaction time.
const TxMemberCopyBytes = 16

// RelPropertyTxMemberPageCapability is OPTIONAL: the members
// RelPropertyTxMembershipCapability enumerates for one value, in ascending ID
// order and resumed above a cursor — at most limit members with ID > after —
// so a keyset-paged read costs about one page, not the whole value. Same
// contract otherwise (append-only sound superset, firstTxFrom 0 = unknown,
// store.ErrIndexNotFound before fn when no index is declared); fn runs
// outside store locks.
type RelPropertyTxMemberPageCapability interface {
	ForEachRelPropertyTxMemberAfter(relTypeToken uint16, propertyKey, valueKey string, after types.RelID, limit int, fn func(id types.RelID, firstTxFrom types.Instant) bool) error
}

// NodePropertyTxMemberPageCapability is the node twin of
// RelPropertyTxMemberPageCapability, keyed (label, key).
type NodePropertyTxMemberPageCapability interface {
	ForEachNodePropertyTxMemberAfter(labelToken uint16, propertyKey, valueKey string, after types.NodeID, limit int, fn func(id types.NodeID, firstTxFrom types.Instant) bool) error
}

// PropertyTxMembershipStats reports the property membership sidecars:
// sidecars built, postings held, completed lazy builds since open and their
// summed wall time. On badger (and per slot on sharded) one build is one store
// scan that builds every declared sidecar of its kind; sidecars restored from
// the open image count no build. Memory builds one per sidecar.
type PropertyTxMembershipStats struct {
	RelSidecars   int
	NodeSidecars  int
	RelPostings   int64
	NodePostings  int64
	Builds        int64
	BuildDuration time.Duration
}

// PropertyTxMembershipStatsCapability is OPTIONAL: sidecar sizes and build cost.
type PropertyTxMembershipStatsCapability interface {
	PropertyTxMembershipStats() (PropertyTxMembershipStats, error)
}

// EntityCacheUsage is one decoded-entity cache's resident entries and their
// estimated heap bytes (ApproxHeapBytes plus the cache's per-entry overhead),
// clean (evictable) and dirty (written or deleted, not yet flushed; never
// evicted) apart. CacheBudgetBytes bounds the clean part (CACHESTATS).
type EntityCacheUsage struct {
	CleanEntries, DirtyEntries int
	CleanBytes, DirtyBytes     int64
}

// PropertyIndexStat is what one declared property index holds in RAM
// (IDXSTATS): a node definition (LabelToken, Keys of one property, or of a
// composite's two to four) or a relationship definition (RelTypeToken). Values
// are its distinct values (a composite's distinct key tuples), Postings its
// (entity, value) pairs, MemberPostings those of its membership sidecar when
// built (the TxPin and TxAt reads' candidates, PropertyTxMembershipStats).
// RAMBytes estimates the bytes of both: map slots at average load, keys,
// posting chunks at capacity and the ordered views; a sidecar's windowed and
// numeric views are not counted. A definition OnDisk keeps its entries and
// member entries on disk and reports none of them. Label and RelType are
// filled by the graph door, which names the tokens; Shard names a tiered
// store's shard ("reference", "archive" or the event shard's name) or a sharded
// store's slot ("0", "1", ...).
type PropertyIndexStat struct {
	Shard          string
	LabelToken     uint16
	RelTypeToken   uint16
	Label          string
	RelType        string
	Keys           []string
	Composite      bool
	OnDisk         bool
	Values         int64
	Postings       int64
	MemberPostings int64
	RAMBytes       int64
}

// PropertyIndexStatsCapability is OPTIONAL: one PropertyIndexStat per declared
// property index (tiered: per open shard, a closed shard holding none in RAM;
// sharded: per slot, in slot order). It walks every value of every index under
// the store's index read lock, so a write waits for it: a diagnostic, not a
// per-request call.
type PropertyIndexStatsCapability interface {
	PropertyIndexStats() ([]PropertyIndexStat, error)
}

// PropertyIndexStatsByScope sums stats per label or relationship type: one
// row per scope (Keys nil, Shard empty), Composite and OnDisk set when any of
// its definitions is, in the order the scopes first appear.
func PropertyIndexStatsByScope(stats []PropertyIndexStat) []PropertyIndexStat {
	type scope struct {
		label, relType uint16
	}
	at := make(map[scope]int)
	var out []PropertyIndexStat
	for _, s := range stats {
		k := scope{s.LabelToken, s.RelTypeToken}
		i, ok := at[k]
		if !ok {
			i = len(out)
			at[k] = i
			out = append(out, PropertyIndexStat{LabelToken: s.LabelToken, RelTypeToken: s.RelTypeToken, Label: s.Label, RelType: s.RelType})
		}
		t := &out[i]
		t.Composite = t.Composite || s.Composite
		t.OnDisk = t.OnDisk || s.OnDisk
		t.Values += s.Values
		t.Postings += s.Postings
		t.MemberPostings += s.MemberPostings
		t.RAMBytes += s.RAMBytes
	}
	return out
}

// NodeBeliefWatermarkCapability is OPTIONAL: the maximum TxFrom ever
// recorded across a node's entire version chain (current row plus every history
// row). When the current row's TxFrom equals it, current is the newest belief in
// the chain, so a point-in-time query may skip the history fetch. A bounded
// bitemporal correction can append a history row newer than an untouched current
// row, which is why the check is explicit.
//
// (0, false) means unknown (sidecar not built, or entity not written since the
// last build): the caller MUST fall back to the full scan, never read it as 0.
// Lazy, RAM-only, rebuilt after reopen, maintained at every door that persists a
// row with a TxFrom (max is idempotent, so rollback restores are no-ops).
type NodeBeliefWatermarkCapability interface {
	NodeBeliefWatermark(id types.NodeID) (types.Instant, bool)
}

// RelBeliefWatermarkCapability mirrors NodeBeliefWatermarkCapability for relationships.
type RelBeliefWatermarkCapability interface {
	RelBeliefWatermark(id types.RelID) (types.Instant, bool)
}

// NodeVersionSharingCapability is OPTIONAL: GetNodeVersion decoded beside
// share, the node's current row as read: string values equal to share's are
// share's own (not allocated again), and a frozen share's whole property
// slice when every property equals (a write to the result copies it first).
// The result is the caller's own, as GetNodeVersion's (R37: the effective
// timelines read a version beside the current row).
type NodeVersionSharingCapability interface {
	GetNodeVersionSharing(id types.NodeID, version uint32, share *types.Node) (*types.Node, error)
}

// VersionLendCapability is OPTIONAL: GetNodeVersion / GetRelVersion WITHOUT
// the defensive copy, the stored history row itself, FROZEN (mutators fail as
// EntityLendCapability's; DeepCopy thaws). The store never mutates a lent row
// (a write replaces it). Errors as GetNodeVersion / GetRelVersion. HEADLEND:
// the effective timelines hand out their winning history rows frozen.
type VersionLendCapability interface {
	LendNodeVersion(id types.NodeID, version uint32) (*types.Node, error)
	LendRelVersion(id types.RelID, version uint32) (*types.Relationship, error)
}

// VersionTemporalMeta is one history version's selection-scope temporal skeleton
// (version plus numeric instants). Temporal is nil when the row had no temporal
// block. CreatedBy/UpdatedBy/BaseEntityID are absent: hydrate the full row
// (GetNodeVersion/GetRelVersion) before returning a version to a caller.
type VersionTemporalMeta struct {
	Version  uint32
	Temporal *types.TemporalMetadata
}

// TemporalMetaHistoryCapability is OPTIONAL: an entity's history temporal metadata
// without materializing full rows, so historical-pin resolution decodes only the
// winner. Ascending by version, every history row (tombstones included), exactly
// GetNodeHistory/GetRelHistory's row set. Without it the graph layer falls back
// to the full fetch with identical results.
type TemporalMetaHistoryCapability interface {
	NodeHistoryTemporalMeta(id types.NodeID) ([]VersionTemporalMeta, error)
	RelHistoryTemporalMeta(id types.RelID) ([]VersionTemporalMeta, error)
}

// HistorySuffixCapability is OPTIONAL (TAILCOLD): a node's history read from
// its newest version down, so a tail read stops where the rows it has seen
// decide the answer instead of listing the whole chain.
//
// NodeHistoryNewestFirst visits NodeHistoryTemporalMeta(id)'s skeletons by
// falling version until visit returns false, handing each row the walk's
// ordered flag, and returns it: true only when the store has proven over
// exactly GetNodeHistory(id)'s rows at that moment (pending writes
// included) that no row carries a DeletedAt and that TxFrom never falls as
// the version rises. False means "not proven", never "unordered" (badger: an
// ID awaiting its per-ID read, which a walk that visits every row resolves;
// a probe-only store), and the walk still visits every row while visit asks
// for more, so a caller that needs the whole list
// reads it once. Tiered history on two or more shards returns
// ErrHistorySpansShards before visiting or charging any row, so the caller
// folds the list and reads each row once. An ID without history visits
// nothing (and answers true but on a probe-only badger store). Each row
// visited is charged to t (nil: none) before it is decoded, as the metered
// skeleton list charges it (History 1, its stored bytes, a 16-byte buffer);
// rows not visited are not read.
// Badger's first call builds the history-stamps sidecar (one scan of the
// history values, not charged to t, as NodeHistoryStamps' first call).
type HistorySuffixCapability interface {
	NodeHistoryNewestFirst(id types.NodeID, t *ReadTally, visit func(m VersionTemporalMeta, ordered bool) bool) (ordered bool, err error)
}

// ErrHistorySpansShards reports that NodeHistoryNewestFirst met history on two or more
// shards (tiered) before it visited a row.
var ErrHistorySpansShards = errors.New("graph: node history spans shards: no newest-first walk")

// HistoryReadMeteredCapability admits history lists without a read snapshot.
// Every method preserves its plain counterpart's rows, order and ownership;
// the native helper charges history examinations and temporary list buffers
// before constructing them, under the lock that protects the chain's size.
// A nil tally preserves the plain read.
type HistoryReadMeteredCapability interface {
	GetNodeHistoryMetered(id types.NodeID, t *ReadTally) ([]*types.Node, error)
	GetRelHistoryMetered(id types.RelID, t *ReadTally) ([]*types.Relationship, error)
	NodeHistoryTemporalMetaMetered(id types.NodeID, t *ReadTally) ([]VersionTemporalMeta, error)
	RelHistoryTemporalMetaMetered(id types.RelID, t *ReadTally) ([]VersionTemporalMeta, error)
}

// HistoryEpochCapability is OPTIONAL: a token per entity that changes whenever
// that entity's history rows change, so a reader can keep a value derived from
// the rows (the graph's head-pin effective timeline) and tell in
// O(1) whether it still holds. NodeHistoryEpoch returns a nonzero token; two
// calls on one open store return the same token only if no history row of the
// ID was written, overwritten or removed between them. Tokens are never
// reused within a process (a reopened store or another shard hands out new
// ones). 0 means "no token now": the caller must not reuse a derived value
// while the token is zero. A store whose token read would have to open a shard (tiered:
// a closed cold shard or an archive not yet opened on the entity's walk)
// answers 0 instead of opening it: a token is good only while the handle that
// issued it stays open (R2-5 HEADREAD). The current row is not covered.
type HistoryEpochCapability interface {
	NodeHistoryEpoch(id types.NodeID) (uint64, error)
	RelHistoryEpoch(id types.RelID) (uint64, error)
}

// HistoryRollbackTrimCapability is OPTIONAL: transaction rollback without deep
// copies of history chains. Superseded versions are appended at the previous
// Version(), so rollback restores the current row and trims history at or after it.
type HistoryRollbackTrimCapability interface {
	TrimNodeHistoryFrom(id types.NodeID, minVersion uint32) error
	TrimRelHistoryFrom(id types.RelID, minVersion uint32) error
}

// MetaKVCapability is OPTIONAL: persisted key/value metadata (schema versions,
// migration markers). The key namespace is shared with backend entries, so
// callers MUST use distinct keys. MetaGet on a missing key returns nil, nil.
type MetaKVCapability interface {
	MetaGet(key string) ([]byte, error)
	MetaSet(key string, value []byte) error
}

// MetaWrite is one key/value entry for HistoryCompactionCapability: Key is the
// graph-layer meta key (MetaKVCapability namespace); a nil Value deletes it.
type MetaWrite struct {
	Key   string
	Value []byte
}

// ExactErasureBounds makes closure discovery finite: every relationship row and
// version inspected counts against MaxRelationshipVersions (the global scan, not
// only matches), every distinct relationship touching a declared node against
// MaxRelationshipIdentities, every distinct endpoint against MaxEndpointNodeIdentities.
// All must be positive for node erasure.
type ExactErasureBounds struct {
	MaxRelationshipIdentities int
	MaxRelationshipVersions   int
	MaxEndpointNodeIdentities int
}

// ExactErasureClosureRequest asks for every relationship identity whose current
// row or any version references NodeIDs (canonical: ascending, duplicate-free).
type ExactErasureClosureRequest struct {
	NodeIDs []types.NodeID
	Bounds  ExactErasureBounds
}

// ExactErasureRelationshipBinding is one current or historical relationship
// version touching the requested nodes, with endpoints and type so the semantic
// owner can classify the boundary. Version is the persisted version, not an ordering.
type ExactErasureRelationshipBinding struct {
	RelationshipID types.RelID
	TypeToken      uint16
	StartNodeID    types.NodeID
	EndNodeID      types.NodeID
	Version        uint32
	IntegrityHash  string
}

// ExactErasureClosure is the bounded historical endpoint proof for NodeIDs.
// RelationshipIDs and EndpointNodeIDs are canonical; Bindings are canonical by
// relationship, version, type and endpoints. EndpointNodeIDs is evidence, not a
// deletion request. Bindings keep every distinct matching persisted shape;
// EndpointNodeIDs includes the requested nodes named by a matching binding.
type ExactErasureClosure struct {
	RelationshipIDs []types.RelID
	EndpointNodeIDs []types.NodeID
	Bindings        []ExactErasureRelationshipBinding
}

// ExactErasureRequest is the plan for one bounded, caller-scoped legal erasure.
// NodeIDs and RelIDs are canonical and positive. MetaWrites (UniqueForever
// ownership, compaction stubs) commit atomically with the removal.
type ExactErasureRequest struct {
	NodeIDs    []types.NodeID
	RelIDs     []types.RelID
	Bounds     ExactErasureBounds
	MetaWrites []MetaWrite
}

// ExactErasureResult counts live rows removed only; callers use the canonical
// request digest as the idempotency receipt.
type ExactErasureResult struct {
	NodesRemoved int
	RelsRemoved  int
}

// ExactErasureCapability is OPTIONAL. It hard-removes exactly the declared
// node/relationship IDs: current rows, every history row, index and membership
// residue, and the metadata writes, in one atomic commit without tombstones or
// change records.
//
// ExactErasureRelationshipClosure resolves the relationship set for planning;
// ExactErase recomputes it under the destructive write exclusion and fails
// closed with ErrExactErasureRelationshipEscape when a relationship touching a
// declared node is outside RelIDs. Either fails with ErrExactErasureClosureLimit
// before mutation when the bound is exhausted, and ExactErase with
// ErrExactErasureChangeLogRetained when any change-log material exists (even
// with recording off). Missing declared rows are success (idempotent retry).
type ExactErasureCapability interface {
	ExactErasureRelationshipClosure(ExactErasureClosureRequest) (ExactErasureClosure, error)
	ExactErase(ExactErasureRequest) (ExactErasureResult, error)
}

// HistoryCompactionCapability is OPTIONAL: trims an entity's oldest history
// (keepVersions as TruncateNodeHistory) AND persists the per-entity compaction
// stub (metaWrites). Memory and badger commit both in one atomic write. Tiered
// writes the stub BEFORE the trim (different shards), so a crash fails closed
// and an idempotent re-run repairs. The graph watermark is not part of
// metaWrites (core/compaction.go advanceCompactionWatermark). (Tiered: the chain
// is single-shard (B33) but the stub lives on the reference shard where MetaGet
// reads it; see tiered/tieredstore_compaction.go.)
type HistoryCompactionCapability interface {
	CompactNodeHistory(id types.NodeID, keepVersions int, metaWrites []MetaWrite) error
	CompactRelHistory(id types.RelID, keepVersions int, metaWrites []MetaWrite) error
}

// RetentionPurgeResult reports what one purge chunk removed. More is true when
// purgeable nodes may remain (the caller loops until false). PurgedNodeIDs lets a
// partitioned backend (sharded) sweep edges minted in another slot that point at
// a purged node; nil on single-machine backends. PurgedRels lists relationships
// touched, so tiered (split-write layout) can sweep residue on the other endpoint
// shard; nil on memory, unused by sharded.
type RetentionPurgeResult struct {
	NodesPurged   int
	RelsPurged    int
	More          bool
	PurgedNodeIDs []types.NodeID
	PurgedRels    []PurgedRel
}

// PurgedRel is the routing descriptor of a relationship a purge touched, enough
// to clean its residue on either endpoint's shard without re-reading the row.
type PurgedRel struct {
	ID        types.RelID
	TypeToken uint16
	StartID   types.NodeID
	EndID     types.NodeID
}

// RetentionPurgeCapability is OPTIONAL (ADR-0008 R2): hard-removes aged-out nodes
// of a label without tombstones.
//
// PurgeNodesByLabelBefore removes up to `chunk` nodes carrying labelToken whose
// immutable snowflake mint-time is < before, plus every connected relationship
// (both adjacency legs), all index entries and the entire version history. Each
// call is one atomic batch; the caller loops on More. It emits no per-entity
// change-log record: the graph layer emits one ChangeRangePurge and advances the
// retention watermark once the range is clean. Idempotent. The predicate is
// mint-time (clustered key range), not ValidFrom or a backfilled TxFrom.
type RetentionPurgeCapability interface {
	PurgeNodesByLabelBefore(labelToken uint16, before types.Instant, chunk int) (RetentionPurgeResult, error)
}

// PurgeByIDsChunk bounds the IDs one PurgeNodesByIDs call takes: the graph
// door purges ids[:PurgeByIDsChunk] and the caller continues with the rest.
const PurgeByIDsChunk = 256

// IDPurgeCapability is OPTIONAL (PURGEIDS): hard-removes the named nodes with
// the RetentionPurgeCapability cascade (connected relationships, index entries,
// the whole history) and the per-ID RAM state a delete leaves (the history
// presence and stamps sidecars). An ID with no node is skipped. At most
// PurgeByIDsChunk IDs per call; a backend with shards charges, to opens and
// before its first open, every closed shard the IDs route to (nil: uncharged),
// so a refusal opens and removes nothing. Recordless and watermark-free: the
// caller names dead entities, no reader is pinned below a boundary.
type IDPurgeCapability interface {
	PurgeNodesByIDs(ids []types.NodeID, opens *ReadTally) (RetentionPurgeResult, error)
}

// RetentionPurgeByValidToCapability is OPTIONAL (ADR-0008 R5): the ByValidTo
// sibling of RetentionPurgeCapability. Hard-removes nodes of a label whose
// current-version ValidTo != 0 && ValidTo < before, with the same cascade,
// history, atomic-batch and More contract. A closed entity is frozen against
// interactive mutation, so the predicate cannot change under a chunked
// selection; open nodes (ValidTo == 0) are never purged.
type RetentionPurgeByValidToCapability interface {
	PurgeNodesByLabelValidToBefore(labelToken uint16, before types.Instant, chunk int) (RetentionPurgeResult, error)
}

// RangePurgeLogCapability is OPTIONAL (ADR-0008 R3): appends one ChangeRangePurge
// record (the predicate a replica re-executes) to the change-log, co-committed;
// nil no-op when the log is off. Called once per purge.
type RangePurgeLogCapability interface {
	LogRangePurge(labelToken uint16, before types.Instant, mode uint8) error
}

// RelRetentionPurgeCapability is OPTIONAL, the relationship sibling
// of RetentionPurgeCapability. PurgeRelsByTypeBefore hard-removes up to `chunk`
// relationships of typeToken whose immutable snowflake mint-time is < before,
// live and ended alike: rows, both adjacency legs and ex-adjacency legs, index
// entries, counters, sidecars and the whole version history. Nodes are never
// touched. One atomic batch per call on a single-machine backend; reports
// RelsPurged, More and PurgedRels. It emits no change-log record (the graph layer
// owns ChangeRelRangePurge and the watermark). Idempotent. Candidates: the type's
// live rows plus IDs with history rows of the type and no live row; the removed
// history includes the tombstone.
type RelRetentionPurgeCapability interface {
	PurgeRelsByTypeBefore(typeToken uint16, before types.Instant, chunk int) (RetentionPurgeResult, error)
}

// RelShardDropCapability is OPTIONAL, for a partitioned store that keeps a
// relationship-only partition per mint window (tiered, Config.RelsByMint).
// DropRelShardsBefore removes whole the partitions whose window ends at or
// before `before` and that hold only relationships of typeTokens minted before
// it (no node row, node history or label entry), sweeping their legs elsewhere;
// every other partition is left to PurgeRelsByTypeBefore. Recordless, like the
// row purge: the caller set every type's watermark first. A store whose
// change-log is on drops nothing (a dropped partition takes its log segment).
// Reports RelsPurged (distinct relationships removed).
type RelShardDropCapability interface {
	DropRelShardsBefore(typeTokens []uint16, before types.Instant) (RetentionPurgeResult, error)
}

// RelRangePurgeLogCapability is OPTIONAL: appends one
// ChangeRelRangePurge record to the change-log; nil no-op when the log is off.
type RelRangePurgeLogCapability interface {
	LogRelRangePurge(typeToken uint16, before types.Instant, mode uint8) error
}

// HistoryVersionPageCapability is OPTIONAL: pages one entity's history chain for
// export and streaming readers. startVersion is inclusive, limit 0 returns all
// remaining; ascending by Version().
type HistoryVersionPageCapability interface {
	NodeHistoryVersionsFrom(id types.NodeID, startVersion uint32, limit int) ([]*types.Node, error)
	RelHistoryVersionsFrom(id types.RelID, startVersion uint32, limit int) ([]*types.Relationship, error)
}

// StatsCapability is the counter surface (g.Stats(), graph accounting).
type StatsCapability interface {
	NodeCount() (int, error)
	RelationshipCount() (int, error)
	NodeCountByLabel(token uint16) (int, error)
	RelCountByType(token uint16) (int, error)
}

// NodePropertyKeyStatsCapability is OPTIONAL: per-label property-key presence
// counts over current nodes with an indexable scalar value. Presence only, not
// value selectivity.
type NodePropertyKeyStatsCapability interface {
	NodeCountByLabelAndPropertyKey(labelToken uint16, propertyKey string) (int, error)
}

// IterationCapability is the ID iteration surface (ForEach + paginated AllIDs),
// no entity deserialisation. Nil ForEach callbacks return ErrInvalidStoreMutation;
// callbacks run outside backend locks, Badger transactions and Tiered shard
// checkouts, so they may call back into Store. History iterators must not let
// callback-created higher IDs extend the iteration; async-buffered stores make
// pending history deletes visible to ID scans before flush.
type IterationCapability interface {
	AllNodeIDs(opts QueryOpts) ([]types.NodeID, error)
	AllRelIDs(opts QueryOpts) ([]types.RelID, error)

	AllNodeHistoryIDs() ([]types.NodeID, error)
	AllRelHistoryIDs() ([]types.RelID, error)

	AllNodeHistoryIDsFrom(after types.NodeID, limit int) ([]types.NodeID, error)
	AllRelHistoryIDsFrom(after types.RelID, limit int) ([]types.RelID, error)

	ForEachNodeID(fn func(types.NodeID) bool) error
	ForEachRelID(fn func(types.RelID) bool) error
	ForEachNodeHistoryID(fn func(types.NodeID) bool) error
	ForEachRelHistoryID(fn func(types.RelID) bool) error
}

// DepthHistoryIterationCapability is OPTIONAL: tiered backends iterate history IDs
// filtered by shard depth. Single-shard backends omit it. Nil callbacks return
// ErrInvalidStoreMutation.
type DepthHistoryIterationCapability interface {
	ForEachNodeHistoryIDByDepth(depth ShardDepth, fn func(types.NodeID) bool) error
	ForEachRelHistoryIDByDepth(depth ShardDepth, fn func(types.RelID) bool) error
}

// DeletedIterationCapability is OPTIONAL: visits every ID with at least one
// history version and no current row (and no existing ID), so temporal queries
// fold only deleted IDs onto a narrow candidate list; without it the graph
// iterates all history. Nil callbacks return ErrInvalidStoreMutation; callbacks
// run outside backend locks.
type DeletedIterationCapability interface {
	ForEachDeletedNodeID(fn func(types.NodeID) bool) error
	ForEachDeletedRelID(fn func(types.RelID) bool) error
}

// ExAdjacencyCapability is OPTIONAL. A node's ex-adjacency holds every
// relationship ID that named it as start (incoming=false) or end (incoming=true)
// in a row the live adjacency does not tie to it (a deleted relationship, or an
// earlier life re-imported with other endpoints). The store maintains it in the
// same write as every relationship delete and every non-live-endpoint history
// row, so adjacency doors gather candidates in O(ever-degree), not O(history).
//
// A sound superset: entries may outlive their justification (compaction, history
// trim); retention purge and exact erasure remove them. NoteExAdjacentRel adds
// both legs of one row (one-time backfill). Nil callbacks return
// ErrInvalidStoreMutation; callbacks run outside locks; unordered; an ID may repeat.
type ExAdjacencyCapability interface {
	ForEachExAdjacentRelID(nodeID types.NodeID, incoming bool, fn func(types.RelID) bool) error
	NoteExAdjacentRel(id types.RelID, startID, endID types.NodeID) error
}

// ExAdjacencyMeteredCapability is ExAdjacencyCapability under a read tally.
// The native snapshot charges examined entries as Candidates, including pending
// deletes and duplicates, before collecting IDs; ID lists and pending overlays
// pay BufferBytes before allocation. Fan-outs pass the same tally down and
// charge their own copies and closed shard opens. The caller does not charge
// delivered IDs again. Callbacks run outside store locks. A nil t is plain.
type ExAdjacencyMeteredCapability interface {
	ForEachExAdjacentRelIDMetered(nodeID types.NodeID, incoming bool, t *ReadTally, fn func(types.RelID) bool) error
}

// RelCreateUndoCapability is OPTIONAL, beside ExAdjacencyCapability:
// UndoRelationshipCreate removes a relationship whose create is being undone
// (failed create, rollback, failed import). It is DeleteRelationship (same errors,
// same change-log record) without the ex-adjacency legs, since the relationship
// never committed. Without it DeleteRelationship is used (sound, one extra
// candidate per endpoint).
type RelCreateUndoCapability interface {
	UndoRelationshipCreate(id types.RelID) error
}

// DepthDeletedIterationCapability is the depth-aware DeletedIterationCapability
// (tiered). Nil callbacks return ErrInvalidStoreMutation.
type DepthDeletedIterationCapability interface {
	ForEachDeletedNodeIDByDepth(depth ShardDepth, fn func(types.NodeID) bool) error
	ForEachDeletedRelIDByDepth(depth ShardDepth, fn func(types.RelID) bool) error
}

// PropertyIndexCapability is OPTIONAL: property index management and equality
// lookup. Consumers type-assert and surface ErrCapabilityNotSupported when absent.
type PropertyIndexCapability interface {
	CreatePropertyIndex(labelToken uint16, propertyKey string) error
	DropPropertyIndex(labelToken uint16, propertyKey string) error
	NodesByLabelAndProperty(labelToken uint16, key string, value any, opts QueryOpts) ([]*types.Node, error)
}

// UniqueOwnerIndexCapability is OPTIONAL (tiered; SHARD step 10, UNIQIDX):
// an owner index for a unique (label, key) whose rows span shards: the ID
// that last claimed each value, so the graph's unique check, GetOrCreateByKey
// and an equality lookup read one key instead of every shard. The graph keeps
// it: it declares a (label, key), seeds the claims of the rows that exist then
// (SeedUniqueOwner never replaces a claim), marks it ready, and claims a value
// (PutUniqueOwner) under its value lock before the row holding it is written.
// A claim is a candidate: a reader checks the claimant's row and ignores a
// claim the row no longer backs. valueKey is the canonical index key
// (types.CanonicalIndexKey). Claims and lookups on an undeclared (label, key)
// fail.
type UniqueOwnerIndexCapability interface {
	DeclareUniqueOwnerIndex(labelToken uint16, key string) error
	DropUniqueOwnerIndex(labelToken uint16, key string) error
	UniqueOwnerIndexDeclared(labelToken uint16, key string) bool
	MarkUniqueOwnerIndexReady(labelToken uint16, key string) error
	UniqueOwnerIndexReady(labelToken uint16, key string) bool
	PutUniqueOwner(labelToken uint16, key, valueKey string, id types.NodeID) error
	SeedUniqueOwner(labelToken uint16, key, valueKey string, id types.NodeID) error
	UniqueOwner(labelToken uint16, key, valueKey string) (types.NodeID, bool, error)
}

// PropertyKeysLookupCapability is OPTIONAL, beside PropertyIndexCapability
// (round 11): one equality lookup over several index keys. valueKeys are
// index keys (types.IndexablePropertyValueKey, as the property tx-membership
// capabilities take them); the rows are those NodesByLabelAndProperty(
// labelToken, key, v, opts) returns for some v whose key is in valueKeys (an
// Elements index matching a list's elements, opts' time filter), each row
// once, in ID order, paged by opts.After / opts.Limit over the union. A key
// no value has (the empty key included) matches nothing; repeats count once;
// no keys, no rows. The graph's equality doors pass a value's equal keys
// (types.EqualIndexKeys), so a seek of a number reads the index once instead
// of once per numeric form; without the capability they ask
// NodesByLabelAndProperty per form and unite (same rows). valueKeys is not
// bounded by the store: the work grows with its distinct keys (one posting
// list each, the union held in RAM as one cursor per key); the graph passes
// at most 12 (types.EqualIndexKeys).
type PropertyKeysLookupCapability interface {
	NodesByLabelAndPropertyKeys(labelToken uint16, key string, valueKeys []string, opts QueryOpts) ([]*types.Node, error)
}

// NodePropertyKeysIDsCapability answers PropertyKeysLookupCapability's lookup
// with the matching node IDs alone, from the index without loading rows
// (ELEMPROBE): sorted, distinct, paged by opts.After / opts.Limit. ok=false
// means the store cannot answer this lookup exactly without the rows (a
// time coordinate, an index still building, a definition whose keys are
// not exact); the caller then loads them through NodesByLabelAndPropertyKeys.
type NodePropertyKeysIDsCapability interface {
	NodeIDsByLabelAndPropertyKeys(labelToken uint16, key string, valueKeys []string, opts QueryOpts) (ids []types.NodeID, ok bool, err error)
}

// RelPropertyKeysLookupCapability is the relationship mirror of
// PropertyKeysLookupCapability, beside RelPropertyIndexCapability.
type RelPropertyKeysLookupCapability interface {
	RelationshipsByTypeAndPropertyKeys(relTypeToken uint16, key string, valueKeys []string, opts QueryOpts) ([]*types.Relationship, error)
}

// PropertyIndexOptions configures a single-key property index (node or
// relationship) at creation; the zero value is the plain index. Options are fixed
// at creation and persisted with the definition (see docs/api.md "Property index
// options" and "Elements index").
type PropertyIndexOptions struct {
	// RangeCounts keeps per-value multiplicity and per-chunk prefix sums so
	// RangeCardinality is O(log chunks) independent of range width, at a small
	// write and memory cost. Not available with badger's PropertyIndexOnDisk
	// (ErrCapabilityNotSupported).
	RangeCounts bool
	// Elements indexes each scalar element of a list value, so an
	// equality lookup means "the list contains the value". A non-list value is a
	// one-element list; duplicates count once; empty lists, nil and non-scalar
	// elements add no key; []byte is a blob. No ordered view: range and prefix doors
	// decline. Refused with ErrElementsIndexUnsupported together with RangeCounts, a
	// unique constraint or GetOrCreateByKey on the key, and ByLabelAndProperties over
	// it; not available with PropertyIndexOnDisk (ErrCapabilityNotSupported).
	Elements bool
}

// ValidatePropertyIndexOptions refuses Elements with RangeCounts
// (ErrElementsIndexUnsupported).
func ValidatePropertyIndexOptions(opts PropertyIndexOptions) error {
	if opts.Elements && opts.RangeCounts {
		return fmt.Errorf("%w: Elements with RangeCounts", ErrElementsIndexUnsupported)
	}
	return nil
}

// PropertyIndexOptionsCapability is OPTIONAL: creates a node property index with
// PropertyIndexOptions and reads the options back. Without it the graph refuses
// non-zero options with ErrCapabilityNotSupported.
type PropertyIndexOptionsCapability interface {
	CreatePropertyIndexWithOptions(labelToken uint16, propertyKey string, opts PropertyIndexOptions) error
	// PropertyIndexOptions returns the options of the index on (labelToken,
	// propertyKey), or ok=false when there is none.
	PropertyIndexOptions(labelToken uint16, propertyKey string) (opts PropertyIndexOptions, ok bool, err error)
}

// RelPropertyIndexOptionsCapability is the relationship mirror of PropertyIndexOptionsCapability.
type RelPropertyIndexOptionsCapability interface {
	CreateRelPropertyIndexWithOptions(relTypeToken uint16, propertyKey string, opts PropertyIndexOptions) error
	RelPropertyIndexOptions(relTypeToken uint16, propertyKey string) (opts PropertyIndexOptions, ok bool, err error)
}

// RelPropertyIndexCapability is the relationship mirror of PropertyIndexCapability,
// keyed by rel-type token. OPTIONAL: without it the graph answers
// RelsByTypeAndProperty by type scan + filter. Every in-tree backend creates it
// (tiered and sharded on every shard since v4.58.0).
type RelPropertyIndexCapability interface {
	CreateRelPropertyIndex(relTypeToken uint16, propertyKey string) error
	DropRelPropertyIndex(relTypeToken uint16, propertyKey string) error
	RelationshipsByTypeAndProperty(relTypeToken uint16, key string, value any, opts QueryOpts) ([]*types.Relationship, error)
}

// CompositePropertyIndexCapability is OPTIONAL: O(matches) EQUALITY lookup across
// an ordered tuple of 2..4 property keys under one label (no prefix or range;
// every declared key needs a value). Planner guidance: docs/query-planners.md
// "Composite property indexes". Not embedded in Store: without it the graph
// answers NodesByLabelAndProperties by label scan + post-filter.
type CompositePropertyIndexCapability interface {
	// CreateCompositePropertyIndex creates a composite index over the ordered keys
	// (2..4) under labelToken. ErrIndexExists for the same ordered tuple; a different
	// order of the same key set is a distinct definition.
	CreateCompositePropertyIndex(labelToken uint16, keys []string) error
	// DropCompositePropertyIndex removes the index over the exact ordered keys;
	// ErrIndexNotFound if absent.
	DropCompositePropertyIndex(labelToken uint16, keys []string) error
	// NodesByLabelAndProperties returns nodes carrying labelToken whose current row
	// matches EVERY (key, value) pair (AND, equality). A matching index accelerates
	// the call only when values has all its keys; otherwise it falls back to label
	// scan + post-filter.
	NodesByLabelAndProperties(labelToken uint16, values map[string]any, opts QueryOpts) ([]*types.Node, error)
}

// CompositeIndexIDPageCapability is OPTIONAL: the candidate IDs of
// an equality lookup over a composite index, ascending above after, at most n,
// read from the index without reading a row. Every node whose current row
// carries labelToken and every (key, value) pair is listed; a listed node's
// row may no longer match (the caller checks the row it reads). more reports
// that IDs above the last one returned may follow. handled is false when no
// composite index answers values (or one is still being built): the caller
// falls back to NodesByLabelAndProperties. depth selects the shards as
// QueryOpts.Depth does.
type CompositeIndexIDPageCapability interface {
	NodeIDsByLabelAndPropertiesPage(labelToken uint16, values map[string]any, after types.NodeID, n int, depth ShardDepth) (ids []types.NodeID, more, handled bool, err error)
}

// CompositeIndexIntrospectionCapability is OPTIONAL: the planner existence door for
// composite definitions (without one, NodesByLabelAndProperties is a scan that can
// be worse than a single-key plan). Separate from CompositePropertyIndexCapability
// for source compatibility.
type CompositeIndexIntrospectionCapability interface {
	// ListCompositePropertyIndexes returns the declared ordered key tuple of every
	// composite index under labelToken (empty for unregistered labels, caller-owned
	// copies), O(definitions on the label). The graph's g.Index().InventoryEpoch is
	// the cache invalidation signal.
	ListCompositePropertyIndexes(labelToken uint16) ([][]string, error)
}

// PropertyIndexIntrospectionCapability is OPTIONAL: the planner
// existence door for single-key property index definitions.
type PropertyIndexIntrospectionCapability interface {
	// HasPropertyIndex reports whether a property index exists on (labelToken,
	// propertyKey), O(1); false for unregistered labels. Invalidation signal:
	// g.Index().InventoryEpoch.
	HasPropertyIndex(labelToken uint16, propertyKey string) (bool, error)
}

// TemporalIndexIntrospectionCapability is OPTIONAL: the planner
// existence door for temporal interval index definitions. Answers "interval kind"
// only; one temporal index kind (interval or high-frequency) exists per label.
type TemporalIndexIntrospectionCapability interface {
	// HasTemporalIndex reports whether a temporal interval index exists on labelToken;
	// false for unregistered labels.
	HasTemporalIndex(labelToken uint16) (bool, error)
}

// TemporalIndexListingCapability is OPTIONAL: the label and relationship-type
// tokens carrying a temporal interval index, ascending (SHOW INDEXES), instead of
// probing every label. A store without rel-type temporal indexes lists none.
type TemporalIndexListingCapability interface {
	TemporalIndexLabels() ([]uint16, error)
	RelTemporalIndexTypes() ([]uint16, error)
}

// VectorIndexInfo is the declared configuration of a vector index: Dims and
// Metric (fixed at creation) plus VectorIndexOptions.
type VectorIndexInfo struct {
	Dims    int
	Metric  DistanceMetric
	Options VectorIndexOptions
}

// VectorIndexIntrospectionCapability is OPTIONAL: the planner
// existence and configuration door for vector index definitions, so dimension
// mismatches and brute-force indexes are routing decisions.
type VectorIndexIntrospectionCapability interface {
	// VectorIndexInfo returns the declared configuration of the vector index on
	// (labelToken, propertyKey), or (zero, false). Definition only, no rebuild status
	// (docs/architecture.md "Vector indexes").
	VectorIndexInfo(labelToken uint16, propertyKey string) (VectorIndexInfo, bool, error)
}

// RelPropertyIndexIntrospectionCapability is OPTIONAL: the rel-side
// mirror of PropertyIndexIntrospectionCapability.
type RelPropertyIndexIntrospectionCapability interface {
	// HasRelPropertyIndex reports whether a relationship property index exists on
	// (relTypeToken, propertyKey); false for unregistered rel types.
	HasRelPropertyIndex(relTypeToken uint16, propertyKey string) (bool, error)
}

// PropertyTypeClassCounts is the exact per-(label, key) partition of a label's
// current nodes by the type class of the value (types.PropertyTypeClass). O(1)
// maintained counters, adjusted on the same mutation doors as the
// NodeCountByLabelAndPropertyKey presence counter, so they cannot drift. Each
// node counts in exactly one class per key it carries. Missing is computed by
// the graph layer (NodeCountByLabel minus the classes); stores return 0.
type PropertyTypeClassCounts struct {
	Numeric int64 // finite ints/uints/floats and ±Inf (orderable numbers)
	NaN     int64 // float NaN values (numeric kind, unorderable)
	String  int64
	Bool    int64
	Other   int64 // slices (incl. []float32/[]byte), maps, registered structs
	Missing int64 // graph-layer computed; always 0 at the store boundary
}

// Present returns the number of nodes carrying the key at all (any class).
func (c PropertyTypeClassCounts) Present() int64 {
	return c.Numeric + c.NaN + c.String + c.Bool + c.Other
}

// Add adds o's counts, class by class (Missing too), to c: the fold of a
// composite store's disjoint parts (sharded slots, tiered shards).
func (c *PropertyTypeClassCounts) Add(o PropertyTypeClassCounts) {
	c.Numeric += o.Numeric
	c.NaN += o.NaN
	c.String += o.String
	c.Bool += o.Bool
	c.Other += o.Other
	c.Missing += o.Missing
}

// DocValuesColumn is what a label's DocValues snapshot holds for one property
// key, as nodes.API.DocValuesColumn states it without building the column.
type DocValuesColumn uint8

const (
	// DocValuesNone means no column: the values mix numbers and strings or hold
	// a bool, list, map or struct, the label is empty or over the column cap,
	// or the store has no column path. The DocValues doors decline (ok=false).
	DocValuesNone DocValuesColumn = iota
	// DocValuesNumeric is a numeric column (int64 and float64 kept apart; NaN
	// and ±Inf included). Also a key no member carries: every row absent.
	DocValuesNumeric
	// DocValuesString is a dictionary-encoded string column.
	DocValuesString
)

// DocValuesColumnOf is the DocValues build rule over a key's value-class counts on
// a label of labelCount members (TestDocValuesColumnAgreesWithTheBuild pins it to
// ForEachDocValues). maxRows is the column cap (index.MaxDocValuesNodes).
func DocValuesColumnOf(counts PropertyTypeClassCounts, labelCount, maxRows int) DocValuesColumn {
	switch {
	case labelCount <= 0 || labelCount > maxRows:
		return DocValuesNone
	case counts.Bool > 0 || counts.Other > 0:
		return DocValuesNone
	case counts.String > 0 && counts.Numeric+counts.NaN > 0:
		return DocValuesNone
	case counts.String > 0:
		return DocValuesString
	default:
		return DocValuesNumeric
	}
}

// PropertyBoundsStatedCapability is OPTIONAL: a store whose configuration can
// switch its stated bounds off (badger and the stores of badger shards:
// DisablePlannerStats, PropertyIndexOnDisk for nodes) reports whether it states
// them, so CapabilityReport's PropertyBounds / RelPropertyBounds equal the call.
type PropertyBoundsStatedCapability interface {
	StatesPropertyBounds() (nodes, rels bool)
}

// NodeOrderedRangeScanCapability is OPTIONAL: the label's nodes whose numeric
// property value lies in [min, max] in the property index's order (the
// ordered numeric view's float64 sort key, descending when desc, ties by node
// ID ascending), candidates the caller re-checks exactly; fn false stops.
// ErrIndexNotFound without a usable index on the pair (none, an Elements
// index, one being built). Behind Nodes().ForEachByLabelPropertyRangeOrdered;
// memory and badger read one index, sharded and tiered merge their parts'
// walks in the same order (index.MergeNumericOrdered).
type NodeOrderedRangeScanCapability interface {
	ForEachNodeByLabelPropertyRangeOrdered(token uint16, propKey string, min, max float64, inclMin, inclMax, desc bool, fn func(*types.Node) bool) error
}

// NodePrefixScanCapability is OPTIONAL: the label's nodes whose string
// property value starts with prefix in the string view's order (the value,
// descending when desc, ties by node ID ascending), as
// NodeOrderedRangeScanCapability. Behind Nodes().ForEachByLabelPropertyPrefix.
type NodePrefixScanCapability interface {
	ForEachNodeByLabelPropertyPrefix(token uint16, propKey, prefix string, desc bool, fn func(*types.Node) bool) error
}

// RelOrderedRangeScanCapability is NodeOrderedRangeScanCapability over a
// relationship type's property index (Rels().ForEachByTypePropertyRangeOrdered).
type RelOrderedRangeScanCapability interface {
	ForEachRelByTypePropertyRangeOrdered(typeToken uint16, propKey string, min, max float64, inclMin, inclMax, desc bool, fn func(*types.Relationship) bool) error
}

// RelPrefixScanCapability is NodePrefixScanCapability over a relationship
// type's property index (Rels().ForEachByTypePropertyPrefix).
type RelPrefixScanCapability interface {
	ForEachRelByTypePropertyPrefix(typeToken uint16, propKey, prefix string, desc bool, fn func(*types.Relationship) bool) error
}

// NodePropertyTypeClassCountsCapability is OPTIONAL: exact O(1) type-class
// cardinalities for planners (the HLL NDV statistics are not exact enough for
// ordering-soundness gates). See PropertyTypeClassCounts.
type NodePropertyTypeClassCountsCapability interface {
	NodePropertyTypeClassCounts(labelToken uint16, propertyKey string) (PropertyTypeClassCounts, error)
}

// RelPropertyTypeClassCountsCapability is OPTIONAL: the relationship mirror, the
// gate for the rel ORDER BY r.prop LIMIT k push-down. Memory, badger, sharded
// (slot counters summed) and tiered (shard counters summed, sigma round 10) implement
// it.
type RelPropertyTypeClassCountsCapability interface {
	RelPropertyTypeClassCounts(relTypeToken uint16, propertyKey string) (PropertyTypeClassCounts, error)
}

// TemporalIndexCapability is OPTIONAL, like PropertyIndexCapability.
type TemporalIndexCapability interface {
	CreateTemporalIndex(labelToken uint16) error
	DropTemporalIndex(labelToken uint16) error
}

// TemporalCandidateCapability is OPTIONAL (B4): prunes a temporal query's candidate
// node IDs against the per-label valid-time envelope index (docs/architecture.md
// "Temporal envelope indexes"). Sound for any store: an id the index does not
// cover is kept, so an incomplete index costs recall, never correctness.
type TemporalCandidateCapability interface {
	// PruneTemporalCandidates returns the ids that may still satisfy the valid-time
	// filter in opts (ValidAt or ValidStart/ValidEnd); an id with a present envelope
	// that provably cannot overlap is dropped. ok is false when no temporal index
	// covers labelToken or opts has no valid-time filter; the caller keeps ids unchanged.
	PruneTemporalCandidates(labelToken uint16, ids []types.NodeID, opts QueryOpts) (kept []types.NodeID, ok bool)
}

// RelTypeTemporalIndexCapability is OPTIONAL: the relationship-type mirror of
// TemporalIndexCapability, in its own index namespace.
type RelTypeTemporalIndexCapability interface {
	CreateRelTemporalIndex(relType uint16) error
	DropRelTemporalIndex(relType uint16) error
}

// RelTypeTemporalCandidateCapability is OPTIONAL: the rel-type mirror
// of TemporalCandidateCapability, same sound-superset contract.
type RelTypeTemporalCandidateCapability interface {
	// PruneRelTypeTemporalCandidates returns the ids that may still satisfy the
	// valid-time filter in opts; ok is false when no temporal index covers relType
	// or opts has no valid-time filter.
	PruneRelTypeTemporalCandidates(relType uint16, ids []types.RelID, opts QueryOpts) (kept []types.RelID, ok bool)
}

// VectorIndexCapability is OPTIONAL: vector index management and k-NN search.
// Implementations must reject indexed vectors and queries containing NaN or
// infinity with ErrInvalidVectorValue.
type VectorIndexCapability interface {
	CreateVectorIndex(labelToken uint16, propertyKey string, dims int, metric DistanceMetric) error
	DropVectorIndex(labelToken uint16, propertyKey string) error
	SearchNearestNodes(labelToken uint16, propertyKey string, query []float32, k int, opts QueryOpts) ([]*types.Node, error)
}

// VectorIndexOptions configures the engine and tuning at creation. Zero values
// select the defaults: approximate HNSW with M=16, EfConstruction=200,
// EfSearch=64 (docs/architecture.md "Vector indexes"). A backend without
// VectorIndexOptionsCapability keeps its own default engine.
type VectorIndexOptions struct {
	// UseBruteForce selects the exact linear-scan engine instead of HNSW (exact
	// recall, small indexes, oracles).
	UseBruteForce bool

	// HNSW tuning; ignored with UseBruteForce, zero = default.
	M              int // Max bidirectional links per node above layer 0. Default 16.
	EfConstruction int // Candidate list size while building. Default 200.
	EfSearch       int // Candidate list size while searching. Default 64.
}

// VectorIndexOptionsCapability is OPTIONAL: accepts VectorIndexOptions at creation
// (CreateVectorIndex keeps working with defaults). Every in-tree backend
// implements it.
type VectorIndexOptionsCapability interface {
	CreateVectorIndexWithOptions(labelToken uint16, propertyKey string, dims int, metric DistanceMetric, opts VectorIndexOptions) error
}

// FilteredVectorSearchCapability is OPTIONAL but recommended: the graph pushes its
// eligibility filter (temporal filters etc.) into the search BEFORE the k-cut.
// Without it the graph over-fetches iteratively (k, 2k, 4k ... up to the internal
// overfetchCeiling = 65536), so larger k needs this capability. snowflake.ID keeps
// the hook independent of NodeID/RelID wrappers.
type FilteredVectorSearchCapability interface {
	SearchNearestFiltered(labelToken uint16, propertyKey string, query []float32, k int, filter func(rawID snowflake.ID) bool) ([]snowflake.ID, error)
}

// HighFrequencyIndexCapability is OPTIONAL, like PropertyIndexCapability: the
// time-bucketed insertion path. Bucket sizes that are not positive whole
// milliseconds are rejected with ErrInvalidTemporalIndexConfig.
type HighFrequencyIndexCapability interface {
	CreateHighFrequencyIndex(labelToken uint16, bucketSize time.Duration) error
	DropHighFrequencyIndex(labelToken uint16) error
}

// MandatoryStore is the composition every implementation MUST satisfy. The graph
// Core narrows its store to it and type-asserts optional capabilities, returning
// ErrCapabilityNotSupported (naming the capability) on a miss.
type MandatoryStore interface {
	Lifecycle
	NodeCRUDCapability
	RelationshipCRUDCapability
	AdjacencyCapability
	BulkReadCapability
	BatchCapability
	HistoryCapability
	StatsCapability
	IterationCapability
}

// ColumnKind names the concrete Go type a scanned column carries.
type ColumnKind uint8

// The column kinds a ColumnBatch can carry. Exactly one is live per column.
const (
	ColInt64 ColumnKind = iota
	ColFloat64
	ColString
	ColBool
)

// ColumnBatch is a block of node rows delivered as typed columns, converted in
// the store where the stored type is known, so consumers read slices without
// boxing each value through GetProperty.
//
// Exactly one of Ints/Flts/Strs/Bools is populated per column (selected by
// Kinds), one slot per row. Null marks a row without a value (zero typed slot).
// Other (on ColumnData) tells a row holding the property in a shape the column
// cannot carry from one that does not hold it.
type ColumnBatch struct {
	IDs []types.NodeID
	// Ordinals is parallel to IDs: each node's dense ordinal (types.Node.Ordinal),
	// 0 where the store numbers none (tiered, badger with DisableOrdinals).
	Ordinals []uint32
	// ValidFrom/ValidTo are parallel to IDs, on the store's valid axis
	// (types.ValidAxis, round 11). On the legacy axis zero means no temporal
	// metadata and ValidTo zero also means open-ended; on the literal axis
	// every value is an instant (the open end is types.InfiniteValidTo).
	ValidFrom []int64
	ValidTo   []int64
	ColumnData
}

// ColumnData is the typed column payload shared by ColumnBatch and RelColumnBatch,
// so kind resolution and refusal rules have one implementation across entity
// kinds. Embedded, so batch.Ints / batch.Kinds read unchanged.
type ColumnData struct {
	Kinds []ColumnKind
	Ints  [][]int64
	Flts  [][]float64
	Strs  [][]string
	Bools [][]bool
	Null  [][]bool
	// Other mirrors SegmentColumnValues.Other: Other[c][k] means row k HOLDS property
	// c, but not as a Kinds[c] value (list, map, struct, a scalar of another kind);
	// read it from the row. Such a cell is also Null[c][k] == true with a zero typed
	// slot. Not the PropertyTypeClassCounts.Other partition. nil when no cell is
	// Other; otherwise len(Other) == len(Kinds), parallel to Null.
	Other [][]bool
}

// RelColumnBatch is the relationship sibling of ColumnBatch, with StartIDs/EndIDs
// as structure (traversal aggregation needs (start, end, weight) together).
// Same contract: ID order, fn MUST NOT retain the batch (slices are reused),
// returning false stops.
type RelColumnBatch struct {
	// RelType names the relationship type of the batch's rows. Set by the graph's
	// ScanRelColumns door (all types for an empty name); empty at the store boundary.
	RelType string
	IDs     []types.RelID
	// Ordinals is parallel to IDs: each relationship's dense ordinal
	// (types.Relationship.Ordinal, store.OrdinalCapability); 0 where the store
	// numbers none (tiered, badger with DisableOrdinals, a declared segment type).
	Ordinals []uint32
	StartIDs []types.NodeID
	EndIDs   []types.NodeID
	// StartOrdinals/EndOrdinals are parallel to IDs: the endpoints' dense ordinals;
	// 0 where the store numbers none.
	StartOrdinals []uint32
	EndOrdinals   []uint32
	// ValidFrom/ValidTo are parallel to IDs as on ColumnBatch (the store's
	// valid axis: ValidAxis.Open is the open end).
	ValidFrom []int64
	ValidTo   []int64
	ColumnData
}

// ErrMixedNumericColumn reports that a requested column holds both integral and
// floating values, so it has no single type. The scan refuses rather than
// widening: a consumer deciding from a mixed column (a planner widening literals)
// would otherwise see a uniform one and decide the opposite.
var ErrMixedNumericColumn = errors.New("graph: column holds both integral and floating values")

// NodeColumnScanCapability is OPTIONAL: delivers node rows as typed columns, in ID
// order; fn MUST NOT retain the batch and returning false stops. Consumers
// type-assert and fall back to NodesByLabel. Refuses with ErrMixedNumericColumn.
type NodeColumnScanCapability interface {
	ScanNodeColumns(token uint16, props []string, opts QueryOpts,
		fn func(*ColumnBatch) bool) error
}

// RelColumnScanCapability is OPTIONAL: the relationship sibling of
// NodeColumnScanCapability; fallback RelationshipsByType, same refusal.
type RelColumnScanCapability interface {
	ScanRelColumns(token uint16, props []string, opts QueryOpts,
		fn func(*RelColumnBatch) bool) error
}

// RelColumnsHeldCapability is OPTIONAL: whether a current-state ScanRelColumns
// of a relationship type without properties is served from what the store
// holds in RAM (its rows on memory, the type's endpoint columns built for its
// current state on badger), so it decodes no relationship record. False is an
// upper bound: the next such scan decodes at most every relationship of the
// type (ReadCosts.ScanRowDecoded each): only those appended since after pure
// inserts, none where a current persisted column loads, every one on every
// scan of a type over the column cap. A store without it states false.
// Memory and badger. Experimental, as the column readers.
type RelColumnsHeldCapability interface {
	RelColumnsHeld(relTypeToken uint16) bool
}

// GroupCommitCapability coalesces the strong ingest applier's per-mutation flushes.
// The caller serializes the Begin/End window with graph readers and writers and
// bounds its memory. EndGroupCommit flushes before acknowledgement; a failed End
// must be reported to every submitter. Not a rollback transaction, and crash
// atomicity is not promised (backend batch limits can need several writes). After a
// failed End the buffered ops stay pending for the next flush. Stores without this
// capability keep per-mutation flushing.
type GroupCommitCapability interface {
	BeginGroupCommit()
	EndGroupCommit() error
}

// MutationFlushHoldCapability lets Config.DurableCommit commit a group on a store
// that flushes every mutation (Badger SyncWrites) with one synced write (backlog
// 52). Between HoldMutationFlushes and ReleaseMutationFlushes the store skips the
// per-mutation flush (still flushing at its pending-write bound); the caller holds
// the graph's exclusive write lock for the whole hold and calls DurableFlush
// before reporting durable. FlushesEveryMutation says whether a hold is worth it.
type MutationFlushHoldCapability interface {
	FlushesEveryMutation() bool
	HoldMutationFlushes()
	ReleaseMutationFlushes()
}

// DurableFlushCapability makes every accepted write durable on demand:
// Config.DurableCommit calls DurableFlush once per commit group before returning
// success. It writes the whole pending buffer and fsyncs the WAL on every open
// shard (a clean or closed shard is skipped). On error the operations stay pending
// and the group is not durable. A buffer over the transaction size limit is split,
// so crash atomicity of a group is not promised.
//
// Power-loss limit (Badger v4): Sync fsyncs only the active memtable's WAL and
// current value-log file, so part of a group can be unsynced after return: it
// survives a process crash, not necessarily power loss (SyncWrites is the strict
// setting). DurableFlushSupported is false for in-memory instances; a store
// without the capability or reporting false makes New with DurableCommit fail closed.
type DurableFlushCapability interface {
	DurableFlushSupported() bool
	DurableFlush() error
}

// MetaFormatMarkerCapability is OPTIONAL: a store with a store-level format
// marker writes a meta entry durably together with a raise of that marker
// (never a lowering), so a release that cannot honour the entry refuses the
// store at open (the untimed valid-start mode raises marker 7).
// badger writes both in one transaction on the store; tiered and sharded on
// the shard that holds the meta keyspace (reference / anchor shard), whose
// refusal fails the whole store's open. A marker above the store's readable
// cap is ErrInvalidStoreMutation.
type MetaFormatMarkerCapability interface {
	MetaSetDurableRaising(key string, value []byte, marker uint16) error
}

// CreatedRollbackCapability is OPTIONAL (CUTCOST H1): a store that places
// rows on shards it may have closed scopes a transaction's rollback of the
// entities it created to the shards written since the transaction began, so
// the rollback opens no shard the transaction never wrote. WriteStamp is taken
// before the transaction's first write; ScopeCreatedSince(stamp) holds from
// the call until end, during which the caller keeps every other read and
// mutation of the store out (the graph's exclusive lock) and removes only
// entities created after the stamp.
// Tiered.
type CreatedRollbackCapability interface {
	WriteStamp() uint64
	ScopeCreatedSince(stamp uint64) (end func())
}
