// Package rels is a sub-API accessor exposing the relationship-management
// surface of a Graph. The package declares a local Ops interface listing the
// methods it forwards to; *core.RelOps satisfies it implicitly.
//
// Each method takes a context (Add, AddByID, AddByIDIfAbsent, Get, Update,
// UpdateInPlace, Delete, CompareAndSetProperty); pass context.Background()
// when there is none.
package rels

import (
	"context"
	"iter"

	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/apiutil"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/grapherr"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// Ops is the subset of *core.RelOps the rels sub-API forwards to.
type Ops interface {
	Add(ctx context.Context, typeName string, startNode, endNode *types.Node, props map[string]any) (*types.Relationship, error)
	AddWithTx(ctx context.Context, typeName string, startNode, endNode *types.Node, props map[string]any, txFrom types.Instant) (*types.Relationship, error)
	AddByID(ctx context.Context, typeName string, startID, endID types.NodeID, props map[string]any) (*types.Relationship, error)
	AddByIDIfAbsent(ctx context.Context, typeName string, startID, endID types.NodeID, props map[string]any) (*types.Relationship, bool, error)
	AddByIDForeignEnd(ctx context.Context, typeName string, startID types.NodeID, foreignEnd storepkg.ForeignEndpoint, props map[string]any) (*types.Relationship, error)
	RecordForeignIncoming(ctx context.Context, edge storepkg.ForeignIncomingEdge) error
	Get(ctx context.Context, id types.RelID) (*types.Relationship, error)
	Lend(ctx context.Context, id types.RelID) (*types.Relationship, error)
	LendByIDs(ctx context.Context, ids []types.RelID, fn func(i int, row *types.Relationship) bool) error
	MaxOrdinal() (uint32, bool, error)
	ScanKeepsOrder(typeName string) (bool, error)
	ColumnsHeld(typeName string) (bool, error)
	GetByIDs(ids []types.RelID) ([]*types.Relationship, error)
	Update(ctx context.Context, id types.RelID, updates map[string]any) (*types.Relationship, error)
	UpdateWithTx(ctx context.Context, id types.RelID, updates map[string]any, txFrom types.Instant) (*types.Relationship, error)
	UpdateInPlace(ctx context.Context, id types.RelID, updates map[string]any) (*types.Relationship, error)
	Delete(ctx context.Context, id types.RelID) error
	DeleteWithTx(ctx context.Context, id types.RelID, txTo types.Instant) error
	Retract(ctx context.Context, id types.RelID) error
	EndValidity(ctx context.Context, id types.RelID) error
	RetractWithTx(ctx context.Context, id types.RelID, txTo types.Instant) error
	Import(ctx context.Context, id types.RelID, typeName string, startNode, endNode *types.Node, props map[string]any) (*types.Relationship, error)

	All(opts storepkg.QueryOpts) ([]*types.Relationship, error)
	ForEach(opts storepkg.QueryOpts, fn func(*types.Relationship) bool) error
	ByType(typeName string, opts storepkg.QueryOpts) ([]*types.Relationship, error)
	ForEachByType(typeName string, opts storepkg.QueryOpts, fn func(*types.Relationship) bool) error
	ByTypeAndProperty(typeName, key string, value any, opts storepkg.QueryOpts) ([]*types.Relationship, error)
	ForEachByTypePropertyRange(typeName, propKey string, min, max float64, inclMin, inclMax bool, opts storepkg.QueryOpts, fn func(*types.Relationship) bool) error
	ForEachByTypePropertyRangeOrdered(typeName, propKey string, min, max float64, inclMin, inclMax, desc bool, opts storepkg.QueryOpts, fn func(*types.Relationship) bool) error
	RangeCardinality(typeName, propKey string, min, max float64, inclMin, inclMax bool, opts storepkg.QueryOpts) (int64, bool, error)
	RangeCardinalityAt(typeName, propKey string, min, max float64, inclMin, inclMax bool, opts storepkg.QueryOpts) (int64, bool, error)
	ForEachByTypePropertyRangeAnyVersion(typeName, key string, min, max float64, inclMin, inclMax bool, pin types.Instant, fn func(*types.Relationship) bool) error
	RangeCardinalityAnyVersion(typeName, key string, min, max float64, inclMin, inclMax bool, pin types.Instant) (storepkg.RangeAnyVersionCount, bool, error)
	CountTimelineByType(typeName string, pin types.Instant, opts storepkg.CountTimelineOpts) ([]storepkg.CountSegment, bool, error)
	ValidHullByType(typeName string, pin types.Instant, opts storepkg.CountTimelineOpts) (storepkg.ValidHull, bool, error)
	ForEachByIDsAnyVersion(ids []types.RelID, pin types.Instant, fn func(*types.Relationship) bool) error
	ForEachByTypeOrdinals(typeName string, set []uint64, opts storepkg.QueryOpts, fn func(*types.Relationship) bool) error
	ForEachIDByTypePropertyRangeOrdered(ctx context.Context, typeName, propKey string, min, max float64, inclMin, inclMax, desc bool, opts storepkg.QueryOpts, fn func(types.RelID, any) bool) error
	ForEachIDByTypePropertyPrefix(ctx context.Context, typeName, propKey, prefix string, desc bool, opts storepkg.QueryOpts, fn func(types.RelID, any) bool) error
	CountByTypePropertyValue(typeName, propKey string, value any, opts storepkg.QueryOpts) (int64, bool, error)
	ForEachByTypePropertyPrefix(typeName, propKey, prefix string, desc bool, opts storepkg.QueryOpts, fn func(*types.Relationship) bool) error
	Count() (int, error)
	CountByType(typeName string) (int, error)
	CountByTypeAt(typeName string, opts storepkg.QueryOpts) (int, error)

	Outgoing(nodeID types.NodeID, typeName string) ([]*types.Relationship, error)
	Incoming(nodeID types.NodeID, typeName string) ([]*types.Relationship, error)
	ForEachOutgoing(nodeID types.NodeID, typeName string, fn func(*types.Relationship) bool) error
	ForEachIncoming(nodeID types.NodeID, typeName string, fn func(*types.Relationship) bool) error
	ForEachAdjacentEndpoint(nodeID types.NodeID, typeName string, incoming bool, fn func(rel types.RelID, other types.NodeID) bool) error
	ForEachAdjacentEndpointOrdinal(nodeID types.NodeID, typeName string, incoming bool, fn func(rel types.RelID, relOrdinal uint32, other types.NodeID, otherOrdinal uint32) bool) error
	ForEachAdjacentEndpointAt(nodeID types.NodeID, typeName string, incoming bool, opts storepkg.QueryOpts, fn func(rel types.RelID, other types.NodeID) bool) error
	ForEachAdjacentRelAt(nodeID types.NodeID, typeName string, incoming bool, opts storepkg.QueryOpts, fn func(*types.Relationship) bool) error
	OutgoingForNodes(nodeIDs []types.NodeID, typeName string) (map[types.NodeID][]*types.Relationship, error)
	IncomingForNodes(nodeIDs []types.NodeID, typeName string) (map[types.NodeID][]*types.Relationship, error)
	OutgoingForNodesAtTx(nodeIDs []types.NodeID, typeName string, txAt types.Instant) (map[types.NodeID][]*types.Relationship, error)
	IncomingForNodesAtTx(nodeIDs []types.NodeID, typeName string, txAt types.Instant) (map[types.NodeID][]*types.Relationship, error)
	OutgoingForNodesAtPin(nodeIDs []types.NodeID, typeName string, pin types.Instant) (map[types.NodeID][]*types.Relationship, error)
	IncomingForNodesAtPin(nodeIDs []types.NodeID, typeName string, pin types.Instant) (map[types.NodeID][]*types.Relationship, error)
	OutgoingDegree(nodeID types.NodeID, typeName string) (int, error)
	IncomingDegree(nodeID types.NodeID, typeName string) (int, error)
	RelMutationEpoch() uint64

	SetProperty(ctx context.Context, id types.RelID, key string, value any) error
	DeleteProperty(ctx context.Context, id types.RelID, key string) error
	CompareAndSetProperty(ctx context.Context, id types.RelID, key string, expected, newVal any) (bool, error)

	HasType(r *types.Relationship, typ string) bool
	Type(r *types.Relationship) string

	CloseVersion(ctx context.Context, id types.RelID, t types.Instant) error
	History(id types.RelID) ([]*types.Relationship, error)
	HasHistory(id types.RelID) (bool, error)
	LatestStamps(id types.RelID) (txFrom, txTo types.Instant, deleted bool, err error)
	VersionAfter(id types.RelID, version uint32) (*types.Relationship, error)
	VersionBefore(id types.RelID, version uint32) (*types.Relationship, error)

	NextID() types.RelID
}

// API is the rels sub-API accessor.
type API struct {
	ops Ops
	ok  bool
}

// New constructs a rels sub-API.
func New(ops Ops) *API { return &API{ops: ops, ok: !grapherr.IsNil(ops)} }

func (a *API) ready() (Ops, error) {
	if a == nil || !a.ok {
		return nil, grapherr.ErrNilGraph
	}
	return a.ops, nil
}

// Add creates a relationship honoring ctx.
func (a *API) Add(ctx context.Context, typeName string, startNode, endNode *types.Node, props map[string]any) (*types.Relationship, error) {
	ops, err := a.ready()
	if err != nil {
		return nil, err
	}
	return ops.Add(ctx, typeName, startNode, endNode, props)
}

// AddWithTx creates a relationship like Add but stamps the caller-supplied
// txFrom as its transaction time (backfill). Requires the graph to be opened
// with Config.AllowTxBackfill; see RelOps.AddWithTx.
func (a *API) AddWithTx(ctx context.Context, typeName string, startNode, endNode *types.Node, props map[string]any, txFrom types.Instant) (*types.Relationship, error) {
	ops, err := a.ready()
	if err != nil {
		return nil, err
	}
	return ops.AddWithTx(ctx, typeName, startNode, endNode, props, txFrom)
}

// AddByID creates a relationship by node IDs honoring ctx.
// It verifies live endpoints, captures endpoint hashes, and enforces graph
// constraints like Add; the difference is only the endpoint input form.
func (a *API) AddByID(ctx context.Context, typeName string, startID, endID types.NodeID, props map[string]any) (*types.Relationship, error) {
	ops, err := a.ready()
	if err != nil {
		return nil, err
	}
	return ops.AddByID(ctx, typeName, startID, endID, props)
}

// AddByIDIfAbsent creates a relationship if the (start,end,type) triple does
// not already exist, honoring ctx. Same constraint behaviour as AddByID.
func (a *API) AddByIDIfAbsent(ctx context.Context, typeName string, startID, endID types.NodeID, props map[string]any) (*types.Relationship, bool, error) {
	ops, err := a.ready()
	if err != nil {
		return nil, false, err
	}
	return ops.AddByIDIfAbsent(ctx, typeName, startID, endID, props)
}

// AddByIDForeignEnd creates a relationship whose END node lives on a FOREIGN
// partition — a slot owned by another machine, not present in the local store
// (ADR-0010, cross-machine edges). The caller resolves the foreign endpoint
// out-of-band (an RPC to the owning machine) and supplies it as a
// store.ForeignEndpoint carrying the attested tkg_to_hash and its provenance;
// the local start endpoint is locked and hashed normally, and the rel is minted
// in the start's slot and persisted entirely on this machine. Requires a
// partitioned (sharded) store — returns ErrForeignEndpointUnsupported otherwise.
// A foreign START is not supported by this door: execute it on the start's own
// machine as an ordinary local-start create.
func (a *API) AddByIDForeignEnd(ctx context.Context, typeName string, startID types.NodeID, foreignEnd storepkg.ForeignEndpoint, props map[string]any) (*types.Relationship, error) {
	ops, err := a.ready()
	if err != nil {
		return nil, err
	}
	return ops.AddByIDForeignEnd(ctx, typeName, startID, foreignEnd, props)
}

// RecordForeignIncoming records a cross-machine edge as an incoming half-edge STUB
// on the END node's machine (ADR-0010 Model A) so IncomingRelationships(END) is
// locally complete. Called on the END node's machine after the authoritative edge
// was created (via AddByIDForeignEnd) on the START node's machine; the caller
// The caller supplies the edge fields via a store.ForeignIncomingEdge. Requires a
// partitioned (sharded) store — returns ErrForeignEndpointUnsupported otherwise.
func (a *API) RecordForeignIncoming(ctx context.Context, edge storepkg.ForeignIncomingEdge) error {
	ops, err := a.ready()
	if err != nil {
		return err
	}
	return ops.RecordForeignIncoming(ctx, edge)
}

// Get returns the relationship with the given ID honoring ctx.
func (a *API) Get(ctx context.Context, id types.RelID) (*types.Relationship, error) {
	ops, err := a.ready()
	if err != nil {
		return nil, err
	}
	return ops.Get(ctx, id)
}

// budgetedGetOps is the read-budget form of the point read; the graph's own
// Ops implement it.
type budgetedGetOps interface {
	GetCtx(ctx context.Context, id types.RelID) (*types.Relationship, error)
}

// GetCtx is Get under ctx's read budget (store.WithReadBudget): the same row
// or error as Get, or *store.ReadBudgetError and no row. It counts one
// candidate (the ID) and, each before it is done, the stored bytes of the row it
// decodes (DecodedBytes: a row served from the entity cache decodes nothing and
// counts 0) and, on tiered, each closed shard it is about to open (ShardOpens).
// Without a budget in ctx it is Get. An Ops without the budgeted doors answers
// unmetered.
func (a *API) GetCtx(ctx context.Context, id types.RelID) (*types.Relationship, error) {
	ops, err := a.ready()
	if err != nil {
		return nil, err
	}
	if b, ok := ops.(budgetedGetOps); ok {
		return b.GetCtx(ctx, id)
	}
	return ops.Get(ctx, id)
}

// Lend returns the relationship's current row like Get, without Get's copy:
// the store's own frozen row. Same lifetime and mutation rules as
// nodes.API.Lend (types.ErrFrozenRelationship; re-check RelMutationEpoch to
// know whether a held row is still current). Errors as Get.
func (a *API) Lend(ctx context.Context, id types.RelID) (*types.Relationship, error) {
	ops, err := a.ready()
	if err != nil {
		return nil, err
	}
	return ops.Lend(ctx, id)
}

// LendByIDs lends the current row of each relationship in ids as Lend does (frozen,
// no copy where Lend makes none) and calls fn(i, row) for each ID that names
// a relationship, i its position in ids; an ID naming none is skipped (fn is not
// called for it). Calls come in ascending ID order (equal IDs in ids'
// order); fn returning false stops; fn runs with no lock held. The IDs are
// read in chunks of 4,096, each under one read: badger reads a chunk's rows
// missing from its cache through one snapshot in key order (not cached),
// memory under one lock, other stores per ID. The context is checked before
// each chunk. Safe for concurrent calls. Errors: an error for a nil fn,
// ErrInvalidStoreMutation for a non-positive ID (before any read),
// ErrGraphClosed, the context's error, a store read error.
func (a *API) LendByIDs(ctx context.Context, ids []types.RelID, fn func(i int, row *types.Relationship) bool) error {
	ops, err := a.ready()
	if err != nil {
		return err
	}
	return ops.LendByIDs(ctx, ids, fn)
}

// MaxOrdinal is nodes.API.MaxOrdinal for relationships
// (types.Relationship.Ordinal); on a memory store a relationship of a declared
// segment type carries 0.
func (a *API) MaxOrdinal() (uint32, bool, error) {
	ops, err := a.ready()
	if err != nil {
		return 0, false, err
	}
	return ops.MaxOrdinal()
}

// ScanKeepsOrder reports whether a current-state ForEachByType scan of the
// type walks a member list the store keeps in ascending ID order, so the scan
// neither collects nor sorts the type's IDs (memory but for a declared segment
// type; badger). False on tiered, sharded and external stores and for a scan
// with a temporal filter. See store.ScanOrderCapability.
func (a *API) ScanKeepsOrder(typeName string) (bool, error) {
	ops, err := a.ready()
	if err != nil {
		return false, err
	}
	return ops.ScanKeepsOrder(typeName)
}

// ColumnsHeld reports whether a current-state ScanRelColumns of the type
// without properties is served from what the store holds, decoding no
// relationship record: true on memory and, on badger, once the type's
// endpoint columns are built for its current state; false before the first
// such scan, after a write to the type, and on tiered, sharded and external
// stores. False is an upper bound for a planner: the next scan decodes at most
// every relationship of the type (see store.RelColumnsHeldCapability).
// Experimental, as the column readers.
func (a *API) ColumnsHeld(typeName string) (bool, error) {
	ops, err := a.ready()
	if err != nil {
		return false, err
	}
	return ops.ColumnsHeld(typeName)
}

// GetByIDs returns relationships for the given IDs.
func (a *API) GetByIDs(ids []types.RelID) ([]*types.Relationship, error) {
	ops, err := a.ready()
	if err != nil {
		return nil, err
	}
	return ops.GetByIDs(ids)
}

// Update updates a relationship's properties honoring ctx.
//
// An update that sets tkg_valid_to without tkg_valid_from closes the current
// version as CloseVersion does: the version keeps its start and ends at
// tkg_valid_to; an end at or before that start returns ErrInvalidTimeRange and
// writes nothing.
func (a *API) Update(ctx context.Context, id types.RelID, updates map[string]any) (*types.Relationship, error) {
	ops, err := a.ready()
	if err != nil {
		return nil, err
	}
	return ops.Update(ctx, id, updates)
}

// UpdateWithTx updates the relationship like Update but stamps the
// caller-supplied txFrom as the transaction instant of the change: the
// superseded version's TxTo and the new version's TxFrom and UpdatedAt are
// txFrom instead of the system clock. Requires Config.AllowTxBackfill
// (ErrTxBackfillDisabled); txFrom must be a positive instant not in the future
// (ErrInvalidTxFrom) and must follow every stamp recorded for the relationship
// and the current version's start, and the update must change something
// (ErrTxOrder, which wraps ErrInvalidTxFrom). The commit clock is not moved.
func (a *API) UpdateWithTx(ctx context.Context, id types.RelID, updates map[string]any, txFrom types.Instant) (*types.Relationship, error) {
	ops, err := a.ready()
	if err != nil {
		return nil, err
	}
	return ops.UpdateWithTx(ctx, id, updates, txFrom)
}

// UpdateInPlace updates a relationship in place honoring ctx (no version branch).
//
// A tkg_valid_to at or before the row's effective start returns
// ErrInvalidTimeRange.
func (a *API) UpdateInPlace(ctx context.Context, id types.RelID, updates map[string]any) (*types.Relationship, error) {
	ops, err := a.ready()
	if err != nil {
		return nil, err
	}
	return ops.UpdateInPlace(ctx, id, updates)
}

// Delete deletes the relationship honoring ctx.
//
// Planned (writer parked; no release writes it yet): the delete is stamped at the commit
// clock also for a row whose start lies ahead, and a ValidTo it does not write
// (a recorded close at or after the delete, the open end of a row starting at
// or after it) is kept in a tombstone marked Temporal().DeleteKeptValidTo,
// whose validity ends at DeletedAt.
func (a *API) Delete(ctx context.Context, id types.RelID) error {
	ops, err := a.ready()
	if err != nil {
		return err
	}
	return ops.Delete(ctx, id)
}

// DeleteWithTx deletes the relationship like Delete but ends its belief at the
// caller-supplied transaction instant txTo: the tombstone carries
// TxTo = DeletedAt = txTo, so a read pinned before txTo still sees the
// relationship and a read pinned at or after it does not. Requires
// Config.AllowTxBackfill (ErrTxBackfillDisabled); txTo must be a positive
// instant not in the future (ErrInvalidTxFrom) and must follow every stamp
// recorded for the relationship and the current version's start; a recorded
// close (ValidTo) at or after txTo refuses (ErrTxOrder, which wraps
// ErrInvalidTxFrom). The commit clock is not moved.
//
// Planned (writer parked; no release writes it yet): a recorded close at or after txTo no longer
// refuses; the tombstone keeps it (Temporal().DeleteKeptValidTo) for reads
// pinned before txTo.
func (a *API) DeleteWithTx(ctx context.Context, id types.RelID, txTo types.Instant) error {
	ops, err := a.ready()
	if err != nil {
		return err
	}
	return ops.DeleteWithTx(ctx, id, txTo)
}

// Retract says "this relationship was never true": it removes the
// relationship like Delete but marks its tombstone as a retraction, so a read
// pinned at or after the retraction instant T finds it at NO valid time (after
// a Delete the past stays readable at later pins), while a read pinned before
// T answers exactly as before. Delete ends validity; Retract ends belief.
// History keeps the tombstone (Temporal().Retracted == true), HasHistory stays
// true, LatestStamps reports deleted with txTo >= T. Errors: ErrRelNotFound
// for an unknown ID; a relationship already deleted or retracted is refused
// with an error matching both ErrEntityDeleted and ErrRelNotFound.
func (a *API) Retract(ctx context.Context, id types.RelID) error {
	ops, err := a.ready()
	if err != nil {
		return err
	}
	return ops.Retract(ctx, id)
}

// EndValidity says "this relationship holds no more from now on; its past
// stays": it removes the relationship like Delete, with the tombstone the
// legacy valid axis's Delete writes on EVERY valid axis: DeletedAt = TxTo =
// the delete instant T, ValidTo = T where the row was open, Retracted false.
// Current-state reads lose it; a read at a valid instant before T stays
// answered at pins at or after T; a read pinned before T answers exactly as
// before. On a legacy-axis graph it writes exactly Delete's row; on an
// UntimedWholeAxis graph, where Delete is a retraction, it is the delete that
// keeps the past. Errors as Delete (ErrRelNotFound).
func (a *API) EndValidity(ctx context.Context, id types.RelID) error {
	ops, err := a.ready()
	if err != nil {
		return err
	}
	return ops.EndValidity(ctx, id)
}

// RetractWithTx is Retract at the caller-supplied transaction instant txTo,
// with DeleteWithTx's contract (ErrTxBackfillDisabled, ErrInvalidTxFrom,
// ErrTxOrder). A refusal changes nothing; the commit clock is not moved.
func (a *API) RetractWithTx(ctx context.Context, id types.RelID, txTo types.Instant) error {
	ops, err := a.ready()
	if err != nil {
		return err
	}
	return ops.RetractWithTx(ctx, id, txTo)
}

// Import imports a relationship with a caller-supplied ID honoring ctx.
func (a *API) Import(ctx context.Context, id types.RelID, typeName string, startNode, endNode *types.Node, props map[string]any) (*types.Relationship, error) {
	ops, err := a.ready()
	if err != nil {
		return nil, err
	}
	return ops.Import(ctx, id, typeName, startNode, endNode, props)
}

// All returns all relationships matching opts.
//
// DECLARED view under a temporal filter: each relationship's own asserted
// validity only, NOT masked by endpoint validity; use Temporal().Snapshot /
// NeighborsAt / OutgoingRelsAt for the effective graph view.
func (a *API) All(opts storepkg.QueryOpts) ([]*types.Relationship, error) {
	ops, err := a.ready()
	if err != nil {
		return nil, err
	}
	return ops.All(opts)
}

// ForEach streams all relationships matching opts to fn without materializing
// the full result slice when the backend can provide a current-state ID scan.
// fn returning false stops early. Mirror of nodes.API.ForEach for Node/Rel
// parity; see core.RelOps.ForEach for the exact fallback/isolation contract.
//
// DECLARED view under a temporal filter: each relationship's own asserted
// validity only, NOT masked by endpoint validity; use Temporal().Snapshot /
// NeighborsAt / OutgoingRelsAt for the effective graph view.
func (a *API) ForEach(opts storepkg.QueryOpts, fn func(*types.Relationship) bool) error {
	ops, err := a.ready()
	if err != nil {
		return err
	}
	return ops.ForEach(opts, fn)
}

// Iter returns a Go 1.23+ range-over-func iterator over relationships
// matching opts, built directly on top of ForEach (no new scan machinery) —
// same row set, same order, same temporal/paginated fallback to All that
// ForEach itself takes for the given opts (see ForEach's doc). Differences
// from ForEach:
//
//   - ctx is checked once per row (non-blocking, before each yield); on
//     cancellation the iterator yields (nil, ctx.Err()) exactly once and
//     stops the underlying scan.
//   - Any internal scan error yields (nil, err) exactly once and stops.
//   - Breaking out of the range loop stops the underlying ForEach scan
//     immediately; no further rows are fetched.
//
// Row ownership mirrors ForEach exactly, and it is NOT uniform across opts:
// a plain current-state, unpaginated scan (ForEach's fast path) hands each
// row to fn as an independent, already-mutable copy, while a temporal filter
// or Limit/After pagination (ForEach's fallback to All) hands back shared
// FROZEN rows on a trusted backend — DeepCopy before mutating in that case.
// When in doubt, treat every yielded row as read-only and DeepCopy before
// mutating.
//
// A nil/zero-value API yields a single (nil, grapherr.ErrNilGraph).
func (a *API) Iter(ctx context.Context, opts storepkg.QueryOpts) iter.Seq2[*types.Relationship, error] {
	return func(yield func(*types.Relationship, error) bool) {
		ops, err := a.ready()
		if err != nil {
			yield(nil, err)
			return
		}
		apiutil.IterateForEach(ctx, yield, func(fn func(*types.Relationship) bool) error {
			return ops.ForEach(opts, fn)
		})
	}
}

// ByType returns relationships of the given type.
//
// DECLARED view under a temporal filter: each relationship's own asserted
// validity only, NOT masked by endpoint validity; use Temporal().Snapshot /
// NeighborsAt / OutgoingRelsAt for the effective graph view.
func (a *API) ByType(typeName string, opts storepkg.QueryOpts) ([]*types.Relationship, error) {
	ops, err := a.ready()
	if err != nil {
		return nil, err
	}
	return ops.ByType(typeName, opts)
}

// ForEachByType streams relationships of the given type to fn in
// snowflake-ID order; fn returning false stops the scan early. The
// streaming sibling of ByType for scan consumers that must not materialize
// the full result slice. RELAXED isolation: rows are fetched and fn runs
// without graph locks held — concurrent writers are neither blocked nor
// observed atomically. Rows are shared frozen pointers; fn must not mutate
// them.
//
// DECLARED view under a temporal filter: each relationship's own asserted
// validity only, NOT masked by endpoint validity; use Temporal().Snapshot /
// NeighborsAt / OutgoingRelsAt for the effective graph view.
func (a *API) ForEachByType(typeName string, opts storepkg.QueryOpts, fn func(*types.Relationship) bool) error {
	ops, err := a.ready()
	if err != nil {
		return err
	}
	return ops.ForEachByType(typeName, opts, fn)
}

// ByTypeAndProperty returns relationships matching the rel type and property
// value (K3b) — the relationship mirror of nodes.API.ByLabelAndProperty, under
// the same property equality. Uses
// the store-level rel property index for O(matches) lookup when one exists;
// otherwise falls back to a type-scan + property filter, so it works on every
// backend (tiered folds its shards, each by its index or a scan). Temporal
// opts fold current + history.
//
// DECLARED view under a temporal filter: each relationship's own asserted
// validity only, NOT masked by endpoint validity; use Temporal().Snapshot /
// NeighborsAt / OutgoingRelsAt for the effective graph view.
func (a *API) ByTypeAndProperty(typeName, key string, value any, opts storepkg.QueryOpts) ([]*types.Relationship, error) {
	ops, err := a.ready()
	if err != nil {
		return nil, err
	}
	return ops.ByTypeAndProperty(typeName, key, value, opts)
}

// ForEachByTypePropertyRange streams relationships whose NUMERIC propKey value
// lies within [min, max] (per the inclusivity flags) to fn in snowflake-ID
// order (K3b) — the relationship mirror of
// nodes.API.ForEachByLabelPropertyRange. Candidates come from the rel property
// index's ordered numeric view, which OVER-SELECTS by design, so fn must
// re-check its predicate with exact comparison semantics. Returns
// store.ErrIndexNotFound when no usable rel property index exists for
// (type, propKey) — callers fall back to a type scan. A temporal opts is served
// without an index by a fold over ByType(typeName, opts): the relationships
// whose value in their version under opts is in range, in ID order.
func (a *API) ForEachByTypePropertyRange(typeName, propKey string, min, max float64, inclMin, inclMax bool, opts storepkg.QueryOpts, fn func(*types.Relationship) bool) error {
	ops, err := a.ready()
	if err != nil {
		return err
	}
	return ops.ForEachByTypePropertyRange(typeName, propKey, min, max, inclMin, inclMax, opts, fn)
}

// ForEachByTypePropertyRangeOrdered streams relationships whose NUMERIC propKey
// value lies within [min, max] to fn in CONTRACTUAL VALUE ORDER — ascending, or
// descending when desc, with ties broken by rel ID ascending — the relationship
// mirror of nodes.API.ForEachByLabelPropertyRangeOrdered (the ORDER BY prop
// [LIMIT k] / top-k access path). fn returning false stops the scan (LIMIT
// pushdown, O(k + log n) index work). Candidates come from the rel property
// index's ordered numeric view, which OVER-SELECTS by design, so fn must re-check
// its predicate with exact comparison semantics.
//
// Non-temporal opts use the index-backed fast path and return
// store.ErrIndexNotFound when no usable rel property index exists for (type,
// propKey). Sharded and tiered merge their parts' walks in the same order
// (nodes.API.ForEachByLabelPropertyRangeOrdered, since sigma round 10). A TEMPORAL QueryOpts combination is served by a sound full fold
// (values resolved at the pin, sorted by value) — correct over a past
// belief/valid state, needs no index. Same relaxed isolation and frozen-row
// contract as ForEachByType.
func (a *API) ForEachByTypePropertyRangeOrdered(typeName, propKey string, min, max float64, inclMin, inclMax, desc bool, opts storepkg.QueryOpts, fn func(*types.Relationship) bool) error {
	ops, err := a.ready()
	if err != nil {
		return err
	}
	return ops.ForEachByTypePropertyRangeOrdered(typeName, propKey, min, max, inclMin, inclMax, desc, opts, fn)
}

// RangeCardinality returns the count of the type's relationships whose numeric
// propKey value lies in [min,max] (inclusivity per flags) from the rel property
// index, NO rel scan: two prefix sums on an index created with
// PropertyIndexOptions.RangeCounts (O(log chunks) plus at most 512 counts
// each), else the walk over the range's distinct values (the default); sharded
// and tiered sum their parts' counts (since sigma round 10 on tiered). exact=false
// declines (the caller scans-and-counts) when the fast path is unusable: no
// store capability, no/poisoned index on a part, or a temporal filter in opts. The relationship mirror
// of nodes.API.RangeCardinality and the rel ordering-soundness primitive
// for the ORDER BY r.prop LIMIT k push-down.
func (a *API) RangeCardinality(typeName, propKey string, min, max float64, inclMin, inclMax bool, opts storepkg.QueryOpts) (int64, bool, error) {
	ops, err := a.ready()
	if err != nil {
		return 0, false, err
	}
	return ops.RangeCardinality(typeName, propKey, min, max, inclMin, inclMax, opts)
}

// RangeCardinalityAt is the relationship mirror of
// nodes.API.RangeCardinalityAt: the versions ForEachByTypePropertyRange
// returns under a temporal opts whose value is within the bounds, counted from
// the declared rel property index's membership sidecar; exact=false declines
// as there (store.RelPropertyTxMemberRangeCapability: memory and badger).
func (a *API) RangeCardinalityAt(typeName, propKey string, min, max float64, inclMin, inclMax bool, opts storepkg.QueryOpts) (int64, bool, error) {
	ops, err := a.ready()
	if err != nil {
		return 0, false, err
	}
	return ops.RangeCardinalityAt(typeName, propKey, min, max, inclMin, inclMax, opts)
}

// ForEachByTypeOrdinals is the relationship mirror of
// nodes.API.ForEachByLabelOrdinals over ForEachByType's rows (a relationship
// of a declared segment type on memory has no ordinal and is never selected).
func (a *API) ForEachByTypeOrdinals(typeName string, set []uint64, opts storepkg.QueryOpts, fn func(*types.Relationship) bool) error {
	ops, err := a.ready()
	if err != nil {
		return err
	}
	return ops.ForEachByTypeOrdinals(typeName, set, opts, fn)
}

// ForEachByTypePropertyRangeAnyVersion is the relationship mirror of
// nodes.API.ForEachByLabelPropertyRangeAnyVersion over a type (round 9
// R9-1): the relationships of which some row recorded at pin carries the
// type and a numeric value of key in range, once each in ascending ID
// order, fn given the newest such row. Same errors over the type's property
// index.
func (a *API) ForEachByTypePropertyRangeAnyVersion(typeName, key string, min, max float64, inclMin, inclMax bool, pin types.Instant, fn func(*types.Relationship) bool) error {
	ops, err := a.ready()
	if err != nil {
		return err
	}
	return ops.ForEachByTypePropertyRangeAnyVersion(typeName, key, min, max, inclMin, inclMax, pin, fn)
}

// RangeCardinalityAnyVersion is the relationship mirror of
// nodes.API.RangeCardinalityAnyVersion.
func (a *API) RangeCardinalityAnyVersion(typeName, key string, min, max float64, inclMin, inclMax bool, pin types.Instant) (storepkg.RangeAnyVersionCount, bool, error) {
	ops, err := a.ready()
	if err != nil {
		return storepkg.RangeAnyVersionCount{}, false, err
	}
	return ops.RangeCardinalityAnyVersion(typeName, key, min, max, inclMin, inclMax, pin)
}

// CountTimelineByType is the relationship mirror of
// nodes.API.CountTimelineByLabel (round 9 R9-2): the number of the type's
// relationships holding at each valid instant as recorded at pin, equal to
// CountByTypeAt(typeName, {ValidAt: t, TxAt: pin}) at every instant t.
func (a *API) CountTimelineByType(typeName string, pin types.Instant, opts storepkg.CountTimelineOpts) ([]storepkg.CountSegment, bool, error) {
	ops, err := a.ready()
	if err != nil {
		return nil, false, err
	}
	return ops.CountTimelineByType(typeName, pin, opts)
}

// ForEachByIDsAnyVersion is the relationship mirror of
// nodes.API.ForEachByIDsAnyVersion (round 10 request 6): every row recorded
// at pin of each relationship of ids, whatever its type; a relationship
// type's purge watermark fails the call as RelsEffectiveByIDs does.
func (a *API) ForEachByIDsAnyVersion(ids []types.RelID, pin types.Instant, fn func(*types.Relationship) bool) error {
	ops, err := a.ready()
	if err != nil {
		return err
	}
	return ops.ForEachByIDsAnyVersion(ids, pin, fn)
}

// ValidHullByType is the relationship mirror of nodes.API.ValidHullByLabel
// (round 10 request 2a): the hull of CountTimelineByType's segments.
func (a *API) ValidHullByType(typeName string, pin types.Instant, opts storepkg.CountTimelineOpts) (storepkg.ValidHull, bool, error) {
	ops, err := a.ready()
	if err != nil {
		return storepkg.ValidHull{}, false, err
	}
	return ops.ValidHullByType(typeName, pin, opts)
}

// ForEachIDByTypePropertyRangeOrdered is the relationship mirror of
// nodes.API.ForEachIDByLabelPropertyRangeOrdered over a type's property index.
func (a *API) ForEachIDByTypePropertyRangeOrdered(ctx context.Context, typeName, propKey string, min, max float64, inclMin, inclMax, desc bool, opts storepkg.QueryOpts, fn func(types.RelID, any) bool) error {
	ops, err := a.ready()
	if err != nil {
		return err
	}
	return ops.ForEachIDByTypePropertyRangeOrdered(ctx, typeName, propKey, min, max, inclMin, inclMax, desc, opts, fn)
}

// ForEachIDByTypePropertyPrefix is the relationship mirror of
// nodes.API.ForEachIDByLabelPropertyPrefix.
func (a *API) ForEachIDByTypePropertyPrefix(ctx context.Context, typeName, propKey, prefix string, desc bool, opts storepkg.QueryOpts, fn func(types.RelID, any) bool) error {
	ops, err := a.ready()
	if err != nil {
		return err
	}
	return ops.ForEachIDByTypePropertyPrefix(ctx, typeName, propKey, prefix, desc, opts, fn)
}

// CountByTypePropertyValue counts the type's relationships whose propKey value
// equals value under the property equality ByTypeAndProperty uses (so it is
// len(ByTypeAndProperty)), from the property index's value sets, no
// relationship read. exact=false with no error declines (count
// otherwise): no property index on (type, propKey), a store without the
// capability (tiered, external stores), badger with PropertyIndexOnDisk
// (nodes), an index being built, an Elements index, a temporal value, a list
// or map, an unknown type, or a
// temporal QueryOpts. exact tells a planner whether exact counts are
// available for (type, propKey).
func (a *API) CountByTypePropertyValue(typeName, propKey string, value any, opts storepkg.QueryOpts) (int64, bool, error) {
	ops, err := a.ready()
	if err != nil {
		return 0, false, err
	}
	return ops.CountByTypePropertyValue(typeName, propKey, value, opts)
}

// ForEachByTypePropertyPrefix streams relationships whose STRING propKey value
// begins with prefix to fn in CONTRACTUAL VALUE ORDER — lexicographic ascending,
// or descending when desc, with ties broken by rel ID ascending — the
// relationship mirror of nodes.API.ForEachByLabelPropertyPrefix. fn returning
// false stops the scan (ORDER BY ... LIMIT k pushdown); an empty prefix matches
// every string value. The rel ordered string view is EXACT.
//
// Non-temporal opts use the index-backed fast path and return
// store.ErrIndexNotFound when no usable rel property index exists for (type,
// propKey). Sharded and tiered merge their parts' walks in the same order
// (nodes.API.ForEachByLabelPropertyRangeOrdered, since sigma round 10). A TEMPORAL QueryOpts combination is served by a sound full fold
// (values resolved at the pin, sorted lexicographically) — correct over a past
// belief/valid state, needs no index. Same relaxed isolation and frozen-row
// contract as ForEachByType.
func (a *API) ForEachByTypePropertyPrefix(typeName, propKey, prefix string, desc bool, opts storepkg.QueryOpts, fn func(*types.Relationship) bool) error {
	ops, err := a.ready()
	if err != nil {
		return err
	}
	return ops.ForEachByTypePropertyPrefix(typeName, propKey, prefix, desc, opts, fn)
}

// Count returns the total relationship count.
func (a *API) Count() (int, error) {
	ops, err := a.ready()
	if err != nil {
		return 0, err
	}
	return ops.Count()
}

// CountByType returns the count of relationships of the given type.
func (a *API) CountByType(typeName string) (int, error) {
	ops, err := a.ready()
	if err != nil {
		return 0, err
	}
	return ops.CountByType(typeName)
}

// CountByTypeAt returns len(ByType(typeName, opts)) without building the
// relationships: the exact count at the read coordinate in opts. The type's
// counter when opts has no temporal filter; with TxAt (and ValidAt) the
// type's state cut at TxAt, cached for the type and pin from the second read
// on (no row read then); otherwise a pass over ByType's
// candidates that decides a candidate on its current row where that row alone
// answers. See core.RelOps.CountByTypeAt.
func (a *API) CountByTypeAt(typeName string, opts storepkg.QueryOpts) (int, error) {
	ops, err := a.ready()
	if err != nil {
		return 0, err
	}
	return ops.CountByTypeAt(typeName, opts)
}

// Outgoing returns outgoing relationships from nodeID, optionally filtered by type.
func (a *API) Outgoing(nodeID types.NodeID, typeName string) ([]*types.Relationship, error) {
	ops, err := a.ready()
	if err != nil {
		return nil, err
	}
	return ops.Outgoing(nodeID, typeName)
}

// Incoming returns incoming relationships to nodeID, optionally filtered by type.
func (a *API) Incoming(nodeID types.NodeID, typeName string) ([]*types.Relationship, error) {
	ops, err := a.ready()
	if err != nil {
		return nil, err
	}
	return ops.Incoming(nodeID, typeName)
}

// ForEachOutgoing streams outgoing relationships from nodeID (optionally
// type-filtered; empty typeName means all types) to fn in snowflake-ID
// order; fn returning false stops the scan early. The streaming sibling of
// Outgoing for hub-degree adjacency consumers — same relaxed isolation and
// frozen-row contract as ForEachByType.
func (a *API) ForEachOutgoing(nodeID types.NodeID, typeName string, fn func(*types.Relationship) bool) error {
	ops, err := a.ready()
	if err != nil {
		return err
	}
	return ops.ForEachOutgoing(nodeID, typeName, fn)
}

// ForEachIncoming is ForEachOutgoing for the incoming direction.
func (a *API) ForEachIncoming(nodeID types.NodeID, typeName string, fn func(*types.Relationship) bool) error {
	ops, err := a.ready()
	if err != nil {
		return err
	}
	return ops.ForEachIncoming(nodeID, typeName, fn)
}

// OutgoingIter returns a Go 1.23+ range-over-func iterator over nodeID's
// outgoing relationships (optionally type-filtered; empty typeName means all
// types), built directly on top of ForEachOutgoing (no new scan machinery) —
// same rows, same order, same relaxed isolation and frozen-row contract. ctx
// is checked once per row; cancellation yields (nil, ctx.Err()) exactly once
// and stops the scan, same as Iter. Breaking out of the range loop stops the
// underlying scan immediately. A nil/zero-value API yields a single
// (nil, grapherr.ErrNilGraph).
func (a *API) OutgoingIter(ctx context.Context, nodeID types.NodeID, typeName string) iter.Seq2[*types.Relationship, error] {
	return func(yield func(*types.Relationship, error) bool) {
		ops, err := a.ready()
		if err != nil {
			yield(nil, err)
			return
		}
		apiutil.IterateForEach(ctx, yield, func(fn func(*types.Relationship) bool) error {
			return ops.ForEachOutgoing(nodeID, typeName, fn)
		})
	}
}

// IncomingIter is OutgoingIter for the incoming direction, built on
// ForEachIncoming.
func (a *API) IncomingIter(ctx context.Context, nodeID types.NodeID, typeName string) iter.Seq2[*types.Relationship, error] {
	return func(yield func(*types.Relationship, error) bool) {
		ops, err := a.ready()
		if err != nil {
			yield(nil, err)
			return
		}
		apiutil.IterateForEach(ctx, yield, func(fn func(*types.Relationship) bool) error {
			return ops.ForEachIncoming(nodeID, typeName, fn)
		})
	}
}

// ForEachAdjacentEndpoint streams (relID, otherEndpoint) for nodeID's adjacency
// in the given direction WITHOUT decoding relationship rows — for traversals
// that need only the neighbour, not the relationship's properties. fn returning
// false stops the scan. See core.RelOps.ForEachAdjacentEndpoint.
func (a *API) ForEachAdjacentEndpoint(nodeID types.NodeID, typeName string, incoming bool, fn func(rel types.RelID, other types.NodeID) bool) error {
	ops, err := a.ready()
	if err != nil {
		return err
	}
	return ops.ForEachAdjacentEndpoint(nodeID, typeName, incoming, fn)
}

// ForEachAdjacentEndpointOrdinal is ForEachAdjacentEndpoint with the dense
// ordinals of each relationship and of its other endpoint (Relationship.Ordinal,
// Node.Ordinal), read by the store while it walks the adjacency (memory: from
// its rows; badger: from its RAM maps, no row decoded), so a traversal
// numbering both needs no Lend per edge. 0 where the store numbers none or the
// other endpoint has no current row. See core.RelOps.ForEachAdjacentEndpointOrdinal.
func (a *API) ForEachAdjacentEndpointOrdinal(nodeID types.NodeID, typeName string, incoming bool, fn func(rel types.RelID, relOrdinal uint32, other types.NodeID, otherOrdinal uint32) bool) error {
	ops, err := a.ready()
	if err != nil {
		return err
	}
	return ops.ForEachAdjacentEndpointOrdinal(nodeID, typeName, incoming, fn)
}

// ForEachAdjacentEndpointAt streams (relID, otherEndpoint) for nodeID's
// adjacency in the given direction under the opts temporal filter. With a
// filter set the door is VERSION-AWARE: each adjacent relationship
// resolves to the version valid under opts, like the node doors and
// Temporal().OutgoingRelsAt, and a since-deleted edge stays visible inside
// its window. fn returning false stops the scan.
// See core.RelOps.ForEachAdjacentEndpointAt.
//
// DECLARED view under a temporal filter: each relationship's own asserted
// validity only, NOT masked by endpoint validity; use Temporal().Snapshot /
// NeighborsAt / OutgoingRelsAt for the effective graph view.
func (a *API) ForEachAdjacentEndpointAt(nodeID types.NodeID, typeName string, incoming bool, opts storepkg.QueryOpts, fn func(rel types.RelID, other types.NodeID) bool) error {
	ops, err := a.ready()
	if err != nil {
		return err
	}
	return ops.ForEachAdjacentEndpointAt(nodeID, typeName, incoming, opts, fn)
}

// ForEachAdjacentRelAt streams the DECODED relationships for nodeID's adjacency
// in the given direction under the opts temporal filter. With a filter set the
// door is VERSION-AWARE: it yields, per adjacent relationship, the
// version valid under opts — never a live row the filter rejects while an
// older version matches. fn returning false stops the scan.
// See core.RelOps.ForEachAdjacentRelAt.
//
// DECLARED view under a temporal filter: each relationship's own asserted
// validity only, NOT masked by endpoint validity; use Temporal().Snapshot /
// NeighborsAt / OutgoingRelsAt for the effective graph view.
func (a *API) ForEachAdjacentRelAt(nodeID types.NodeID, typeName string, incoming bool, opts storepkg.QueryOpts, fn func(*types.Relationship) bool) error {
	ops, err := a.ready()
	if err != nil {
		return err
	}
	return ops.ForEachAdjacentRelAt(nodeID, typeName, incoming, opts, fn)
}

// OutgoingDegree returns the count of outgoing relationships from nodeID
// (optionally type-filtered) without materializing them. O(1)/O(degree) on the
// adjacency index via the store's DegreeCapability, with a len(Outgoing) fallback.
func (a *API) OutgoingDegree(nodeID types.NodeID, typeName string) (int, error) {
	ops, err := a.ready()
	if err != nil {
		return 0, err
	}
	return ops.OutgoingDegree(nodeID, typeName)
}

// IncomingDegree returns the count of incoming relationships to nodeID
// (optionally type-filtered) without materializing them. See OutgoingDegree.
func (a *API) IncomingDegree(nodeID types.NodeID, typeName string) (int, error) {
	ops, err := a.ready()
	if err != nil {
		return 0, err
	}
	return ops.IncomingDegree(nodeID, typeName)
}

// RelMutationEpoch returns the store's relationship-mutation epoch (0 if the backend
// lacks the capability) — the X5 expand-aggregation column path's Gate-2 adjacency
// staleness check. See core.RelOps.RelMutationEpoch.
func (a *API) RelMutationEpoch() uint64 {
	ops, err := a.ready()
	if err != nil {
		return 0
	}
	return ops.RelMutationEpoch()
}

// OutgoingForNodes returns outgoing relationships for the given set of node IDs.
func (a *API) OutgoingForNodes(nodeIDs []types.NodeID, typeName string) (map[types.NodeID][]*types.Relationship, error) {
	ops, err := a.ready()
	if err != nil {
		return nil, err
	}
	return ops.OutgoingForNodes(nodeIDs, typeName)
}

// IncomingForNodes returns incoming relationships for the given set of node IDs.
func (a *API) IncomingForNodes(nodeIDs []types.NodeID, typeName string) (map[types.NodeID][]*types.Relationship, error) {
	ops, err := a.ready()
	if err != nil {
		return nil, err
	}
	return ops.IncomingForNodes(nodeIDs, typeName)
}

// OutgoingForNodesAtTx is the bitemporal (transaction-time-pinned) counterpart
// of OutgoingForNodes: it resolves each candidate relationship's version at
// txAt through the adjacency index instead of paying a full history-aware
// ByType scan.
//
// This door agrees with the TxAt-pinned BITEMPORAL door (QueryOpts{TxAt: txAt})
// filtered by endpoint — which valid-filters at now (wall or transaction clock, whichever is later) when no valid-time
// opts are set — NOT with a belief-state pin: an edge whose valid interval lies
// wholly in the past (a CloseVersion-ed edge, or a width-1 [t, t+1) point-event
// edge) is SILENTLY DROPPED even though it was believed at txAt. For pure
// knowledge-time (AS-OF-SYSTEM-TIME) semantics use OutgoingForNodesAtPin /
// IncomingForNodesAtPin instead. A relationship
// deleted after txAt is still visible (delete is a transaction-time tombstone),
// so is the earlier life of one deleted and re-imported with other endpoints,
// one created after txAt is invisible, and a backfilled relationship (AddWithTx)
// is visible from its backfilled TxFrom onward. txAt == 0 delegates to
// OutgoingForNodes verbatim (no TX filter, no caller churn).
// See core.RelOps.OutgoingForNodesAtTx.
//
// DECLARED view under a temporal filter: each relationship's own asserted
// validity only, NOT masked by endpoint validity; use Temporal().Snapshot /
// NeighborsAt / OutgoingRelsAt for the effective graph view.
func (a *API) OutgoingForNodesAtTx(nodeIDs []types.NodeID, typeName string, txAt types.Instant) (map[types.NodeID][]*types.Relationship, error) {
	ops, err := a.ready()
	if err != nil {
		return nil, err
	}
	return ops.OutgoingForNodesAtTx(nodeIDs, typeName, txAt)
}

// IncomingForNodesAtTx is the bitemporal counterpart of IncomingForNodes. See
// OutgoingForNodesAtTx for the resolution semantics.
//
// DECLARED view under a temporal filter: each relationship's own asserted
// validity only, NOT masked by endpoint validity; use Temporal().Snapshot /
// NeighborsAt / OutgoingRelsAt for the effective graph view.
func (a *API) IncomingForNodesAtTx(nodeIDs []types.NodeID, typeName string, txAt types.Instant) (map[types.NodeID][]*types.Relationship, error) {
	ops, err := a.ready()
	if err != nil {
		return nil, err
	}
	return ops.IncomingForNodesAtTx(nodeIDs, typeName, txAt)
}

// OutgoingForNodesAtPin is the pure knowledge-time (belief-state) counterpart of
// OutgoingForNodes: it returns every outgoing relationship BELIEVED at the
// transaction-time pin, with NO valid-time filtering — the door to use for
// AS-OF-SYSTEM-TIME semantics. It agrees with ByType(QueryOpts{TxPin: pin})
// filtered by endpoint BY CONSTRUCTION (both funnel through the same as-of
// resolver). Unlike OutgoingForNodesAtTx it returns past-valid facts, width-1
// point events, and unset-valid_from (snowflake-fallback) edges believed at the
// pin. An edge hard-deleted after the pin is still visible; one created after
// the pin is invisible; a backfilled edge (AddWithTx) is visible from its
// backfilled TxFrom onward.
//
// SEED TOLERANCE — a seed hard-deleted after the pin is ACCEPTED (its pre-delete
// edges are returned via the deleted-rel fold), and a seed absent from the
// belief state at the pin is skipped silently (no ErrNodeNotFound, matching
// ByType{TxPin} filtered by endpoint). pin == 0 delegates to OutgoingForNodes
// verbatim. See core.RelOps.OutgoingForNodesAtPin.
//
// DECLARED view under a temporal filter: each relationship's own asserted
// validity only, NOT masked by endpoint validity; use Temporal().Snapshot /
// NeighborsAt / OutgoingRelsAt for the effective graph view.
func (a *API) OutgoingForNodesAtPin(nodeIDs []types.NodeID, typeName string, pin types.Instant) (map[types.NodeID][]*types.Relationship, error) {
	ops, err := a.ready()
	if err != nil {
		return nil, err
	}
	return ops.OutgoingForNodesAtPin(nodeIDs, typeName, pin)
}

// IncomingForNodesAtPin is the belief-state counterpart of IncomingForNodes. See
// OutgoingForNodesAtPin for the resolution semantics and seed-tolerance contract.
//
// DECLARED view under a temporal filter: each relationship's own asserted
// validity only, NOT masked by endpoint validity; use Temporal().Snapshot /
// NeighborsAt / OutgoingRelsAt for the effective graph view.
func (a *API) IncomingForNodesAtPin(nodeIDs []types.NodeID, typeName string, pin types.Instant) (map[types.NodeID][]*types.Relationship, error) {
	ops, err := a.ready()
	if err != nil {
		return nil, err
	}
	return ops.IncomingForNodesAtPin(nodeIDs, typeName, pin)
}

// SetProperty sets a single property on the relationship honoring ctx.
func (a *API) SetProperty(ctx context.Context, id types.RelID, key string, value any) error {
	ops, err := a.ready()
	if err != nil {
		return err
	}
	return ops.SetProperty(ctx, id, key, value)
}

// DeleteProperty deletes a single property from the relationship honoring ctx.
func (a *API) DeleteProperty(ctx context.Context, id types.RelID, key string) error {
	ops, err := a.ready()
	if err != nil {
		return err
	}
	return ops.DeleteProperty(ctx, id, key)
}

// CompareAndSetProperty atomically updates a relationship property honoring
// ctx; expected compares as nodes.API.CompareAndSetProperty.
// A read budget in ctx admits every endpoint peek/recheck and whole-axis
// history validation before comparison; later mutation work is not a budgeted read.
func (a *API) CompareAndSetProperty(ctx context.Context, id types.RelID, key string, expected, newVal any) (bool, error) {
	ops, err := a.ready()
	if err != nil {
		return false, err
	}
	return ops.CompareAndSetProperty(ctx, id, key, expected, newVal)
}

// HasType reports whether the relationship has the given type name.
func (a *API) HasType(r *types.Relationship, typ string) bool {
	if a == nil || !a.ok {
		return false
	}
	return a.ops.HasType(r, typ)
}

// Type returns the relationship's type name.
func (a *API) Type(r *types.Relationship) string {
	if a == nil || !a.ok {
		return ""
	}
	return a.ops.Type(r)
}

// CloseVersion closes the open-ended ValidTo of the current relationship version, honoring ctx.
func (a *API) CloseVersion(ctx context.Context, id types.RelID, t types.Instant) error {
	ops, err := a.ready()
	if err != nil {
		return err
	}
	return ops.CloseVersion(ctx, id, t)
}

// History returns the version chain for a relationship.
//
// The chain holds the rows as written, including an excise's void pieces
// (Temporal().Void, Temporal().ExciseRelValidity): a void row asserts that the
// relationship is absent over its [ValidFrom, ValidTo), it is not a state of
// it: it keeps the voided version's type and endpoints and carries no
// properties (v4.90.0 on; older void rows copy the voided version's). A consumer that reads raw History intervals must skip void rows (or read
// RelEffectiveTimeline, which never returns them).
func (a *API) History(id types.RelID) ([]*types.Relationship, error) {
	ops, err := a.ready()
	if err != nil {
		return nil, err
	}
	return ops.History(id)
}

// HasHistory reports whether the relationship has at least one history row (it was
// updated, cascaded, closed or deleted and the store still holds that history),
// without reading the rows: it equals len(History(id)) > 0 at every moment.
// False for a relationship with only its current row or an unknown ID. A badger store
// answers from a RAM set of the IDs with history, built by one key-only scan on
// the first call. Errors: ErrNilGraph, ErrGraphClosed, an invalid ID
// (ErrInvalidStoreMutation).
func (a *API) HasHistory(id types.RelID) (bool, error) {
	ops, err := a.ready()
	if err != nil {
		return false, err
	}
	return ops.HasHistory(id)
}

// LatestStamps is Nodes().LatestStamps for relationships: the newest TxFrom
// and TxTo-or-DeletedAt over the relationship's current row and every history
// row, and whether it is deleted (rows but no current row). Errors:
// ErrRelNotFound for an ID without any row, ErrNilGraph, ErrGraphClosed, an
// invalid ID (ErrInvalidStoreMutation).
func (a *API) LatestStamps(id types.RelID) (txFrom, txTo types.Instant, deleted bool, err error) {
	ops, err := a.ready()
	if err != nil {
		return 0, 0, false, err
	}
	return ops.LatestStamps(id)
}

// VersionAfter returns the next version for the given relationship.
func (a *API) VersionAfter(id types.RelID, version uint32) (*types.Relationship, error) {
	ops, err := a.ready()
	if err != nil {
		return nil, err
	}
	return ops.VersionAfter(id, version)
}

// VersionBefore returns the previous version for the given relationship.
func (a *API) VersionBefore(id types.RelID, version uint32) (*types.Relationship, error) {
	ops, err := a.ready()
	if err != nil {
		return nil, err
	}
	return ops.VersionBefore(id, version)
}

// budgetedPropertyOps is the read-budget form of the property equality door;
// the graph's own Ops implement it.
type budgetedPropertyOps interface {
	ByTypeAndPropertyCtx(ctx context.Context, typeName, key string, value any, opts storepkg.QueryOpts) ([]*types.Relationship, error)
}

// ByTypeAndPropertyCtx is ByTypeAndProperty under ctx's read budget
// (store.WithReadBudget): each index match counts as a candidate inside the
// store before its row is decoded (a key without an index counts the type's
// every relationship before the scan reads one), then the stored bytes of
// every row decoded (DecodedBytes) and, on tiered, each closed shard it is
// about to open (ShardOpens); past a limit *store.ReadBudgetError
// (store.ErrReadBudget) and no rows. A read at a time coordinate (TxAt,
// TxPin, ValidAt, the valid interval) counts as the node twin
// ByLabelAndPropertyCtx does: each membership candidate, the history
// versions looked at and the rows decoded to resolve it, and on tiered the
// shards opened; without a budget in ctx every read is ByTypeAndProperty
// after a ctx check. An Ops without the budgeted doors answers unmetered.
func (a *API) ByTypeAndPropertyCtx(ctx context.Context, typeName, key string, value any, opts storepkg.QueryOpts) ([]*types.Relationship, error) {
	ops, err := a.ready()
	if err != nil {
		return nil, err
	}
	if b, ok := ops.(budgetedPropertyOps); ok {
		return b.ByTypeAndPropertyCtx(ctx, typeName, key, value, opts)
	}
	if err := apiutil.CtxErr(ctx); err != nil {
		return nil, err
	}
	return ops.ByTypeAndProperty(typeName, key, value, opts)
}

// byValidStartOps is the adjacency read in the order of valid start; the
// graph's own Ops implement it.
type byValidStartOps interface {
	ForEachAdjacentByValidStart(ctx context.Context, nodeID types.NodeID, typeName string, incoming bool, starts storepkg.ValidStartRange, descending bool, fn func(*types.Relationship) bool) error
}

// ForEachAdjacentByValidStart hands fn nodeID's live relationships of one type
// whose valid start lies in the closed range starts, in the order of (start,
// ID), descending when asked; fn returning false ends the read. The latest
// relationship before an instant is a descending read of a range ending there,
// ended after its first row; the next one after it an ascending read. The work
// is the rows fn takes, not the node's degree: the store reads an index ordered
// by start, and one without it is refused (ErrAdjacencyByValidStartUnsupported).
// See core.RelOps.ForEachAdjacentByValidStart.
func (a *API) ForEachAdjacentByValidStart(ctx context.Context, nodeID types.NodeID, typeName string, incoming bool, starts storepkg.ValidStartRange, descending bool, fn func(*types.Relationship) bool) error {
	ops, err := a.ready()
	if err != nil {
		return err
	}
	b, ok := ops.(byValidStartOps)
	if !ok {
		return storepkg.ErrAdjacencyByValidStartUnsupported
	}
	return b.ForEachAdjacentByValidStart(ctx, nodeID, typeName, incoming, starts, descending, fn)
}

// adjacentEndOps is the read of a node's relationships from their edge
// entries; the graph's own Ops implement it.
type adjacentEndOps interface {
	ForEachAdjacentEnd(ctx context.Context, nodeID types.NodeID, typeName string, incoming bool, starts storepkg.ValidStartRange, descending bool, fn func(storepkg.AdjacentEnd) bool) error
}

// ForEachAdjacentEnd hands fn nodeID's relationships of one type whose valid
// start lies in the closed range starts, each as its ID, its start and the
// node at its other end, in the order of (start, ID), descending when asked;
// fn returning false ends the read. The store answers from the edge entries
// it keeps for the type and reads no row; a type it names in no entry is
// refused (ErrAdjacentEndsUnsupported). See core.RelOps.ForEachAdjacentEnd.
func (a *API) ForEachAdjacentEnd(ctx context.Context, nodeID types.NodeID, typeName string, incoming bool, starts storepkg.ValidStartRange, descending bool, fn func(storepkg.AdjacentEnd) bool) error {
	ops, err := a.ready()
	if err != nil {
		return err
	}
	b, ok := ops.(adjacentEndOps)
	if !ok {
		return storepkg.ErrAdjacentEndsUnsupported
	}
	return b.ForEachAdjacentEnd(ctx, nodeID, typeName, incoming, starts, descending, fn)
}

// budgetedAdjacencyOps is the read-budget form of the adjacency doors; the
// graph's own Ops implement it.
type budgetedAdjacencyOps interface {
	OutgoingCtx(ctx context.Context, nodeID types.NodeID, typeName string) ([]*types.Relationship, error)
	IncomingCtx(ctx context.Context, nodeID types.NodeID, typeName string) ([]*types.Relationship, error)
}

// budgetedEndpointOps is the read-budget form of the version-aware endpoint
// door; the graph's own Ops implement it.
type budgetedEndpointOps interface {
	ForEachAdjacentEndpointAtCtx(ctx context.Context, nodeID types.NodeID, typeName string, incoming bool, opts storepkg.QueryOpts, fn func(rel types.RelID, other types.NodeID) bool) error
}

// ForEachAdjacentEndpointAtCtx is ForEachAdjacentEndpointAt under ctx's read
// budget (store.WithReadBudget) for a read with a temporal filter, the same
// stream with each step charged before it is done under the door name
// "ForEachAdjacentEndpointAt": the node's adjacency entries and each
// ex-adjacent entry as candidates, the rows decoded (DecodedBytes), on tiered
// each closed shard about to open (ShardOpens), 8 buffer bytes per listed ID,
// one candidate per relationship before its version is resolved and the
// history versions (HistoryExamined) and rows that resolution reads. On tiered
// a start node's read opens its own day shard alone once the cold shards are
// sealed; an unsealed shard that may hold a deleted edge's history is opened
// too, and counted. Pairs handed to fn before a refusal stand; past a limit
// *store.ReadBudgetError (store.ErrReadBudget). Under a budget a read without
// a temporal filter or with a Depth other than DepthAll is refused (limit
// "unsupported"; OutgoingCtx / IncomingCtx read the live adjacency). Without
// a budget in ctx it is ForEachAdjacentEndpointAt after a ctx check; an Ops
// without the budgeted door refuses a budget (limit "unsupported") before any
// read. See core.RelOps.ForEachAdjacentEndpointAtCtx.
func (a *API) ForEachAdjacentEndpointAtCtx(ctx context.Context, nodeID types.NodeID, typeName string, incoming bool, opts storepkg.QueryOpts, fn func(rel types.RelID, other types.NodeID) bool) error {
	ops, err := a.ready()
	if err != nil {
		return err
	}
	if b, ok := ops.(budgetedEndpointOps); ok {
		return b.ForEachAdjacentEndpointAtCtx(ctx, nodeID, typeName, incoming, opts, fn)
	}
	if err := apiutil.CtxErr(ctx); err != nil {
		return err
	}
	if m := storepkg.ReadMeterFrom(ctx); m != nil {
		return &storepkg.ReadBudgetError{Door: "ForEachAdjacentEndpointAt", Limit: "unsupported", Work: m.Work()}
	}
	return ops.ForEachAdjacentEndpointAt(nodeID, typeName, incoming, opts, fn)
}

// OutgoingCtx is Outgoing under ctx's read budget (store.WithReadBudget): the
// node's adjacency entries count as candidates before they are collected (a
// RAM index: the node's whole set, before the list is built; a disk index:
// each entry as the walk produces it), then the stored bytes of each row
// decoded (DecodedBytes) and, on tiered, each closed shard it is about to open
// (ShardOpens), a reference node's mint-placed rels included; past a limit
// *store.ReadBudgetError (store.ErrReadBudget) and no rows. Without a budget
// in ctx it is Outgoing after a ctx check. An Ops without the budgeted doors
// answers unmetered.
func (a *API) OutgoingCtx(ctx context.Context, nodeID types.NodeID, typeName string) ([]*types.Relationship, error) {
	ops, err := a.ready()
	if err != nil {
		return nil, err
	}
	if b, ok := ops.(budgetedAdjacencyOps); ok {
		return b.OutgoingCtx(ctx, nodeID, typeName)
	}
	if err := apiutil.CtxErr(ctx); err != nil {
		return nil, err
	}
	return ops.Outgoing(nodeID, typeName)
}

// IncomingCtx is OutgoingCtx for the incoming adjacency.
func (a *API) IncomingCtx(ctx context.Context, nodeID types.NodeID, typeName string) ([]*types.Relationship, error) {
	ops, err := a.ready()
	if err != nil {
		return nil, err
	}
	if b, ok := ops.(budgetedAdjacencyOps); ok {
		return b.IncomingCtx(ctx, nodeID, typeName)
	}
	if err := apiutil.CtxErr(ctx); err != nil {
		return nil, err
	}
	return ops.Incoming(nodeID, typeName)
}

// budgetedIDOps is the read-budget form of the by-ID doors; the graph's own
// Ops implement it.
type budgetedIDOps interface {
	GetByIDsCtx(ctx context.Context, ids []types.RelID) ([]*types.Relationship, error)
	HasHistoryCtx(ctx context.Context, id types.RelID) (bool, error)
	LatestStampsCtx(ctx context.Context, id types.RelID) (txFrom, txTo types.Instant, deleted bool, err error)
}

// GetByIDsCtx is GetByIDs under ctx's read budget (store.WithReadBudget): one
// candidate per ID, counted before any read, then the stored bytes of every
// row the store decodes (DecodedBytes) and, on tiered, each closed shard it is
// about to open (ShardOpens); past a limit *store.ReadBudgetError
// (store.ErrReadBudget) and no rows. Without a budget in ctx it is GetByIDs
// after a ctx check. An Ops without the budgeted doors answers unmetered.
func (a *API) GetByIDsCtx(ctx context.Context, ids []types.RelID) ([]*types.Relationship, error) {
	ops, err := a.ready()
	if err != nil {
		return nil, err
	}
	if b, ok := ops.(budgetedIDOps); ok {
		return b.GetByIDsCtx(ctx, ids)
	}
	if err := apiutil.CtxErr(ctx); err != nil {
		return nil, err
	}
	return ops.GetByIDs(ids)
}

// HasHistoryCtx is HasHistory under ctx's read budget: one candidate, and on
// tiered each closed shard the presence walk is about to open (ShardOpens).
func (a *API) HasHistoryCtx(ctx context.Context, id types.RelID) (bool, error) {
	ops, err := a.ready()
	if err != nil {
		return false, err
	}
	if b, ok := ops.(budgetedIDOps); ok {
		return b.HasHistoryCtx(ctx, id)
	}
	if err := apiutil.CtxErr(ctx); err != nil {
		return false, err
	}
	return ops.HasHistory(id)
}

// LatestStampsCtx is LatestStamps under ctx's read budget: one candidate, and
// on tiered each closed shard the stamp reads are about to open (ShardOpens).
func (a *API) LatestStampsCtx(ctx context.Context, id types.RelID) (txFrom, txTo types.Instant, deleted bool, err error) {
	ops, err := a.ready()
	if err != nil {
		return 0, 0, false, err
	}
	if b, ok := ops.(budgetedIDOps); ok {
		return b.LatestStampsCtx(ctx, id)
	}
	if err := apiutil.CtxErr(ctx); err != nil {
		return 0, 0, false, err
	}
	return ops.LatestStamps(id)
}

// budgetedHistoryOps is the read-budget form of the history door; the graph's
// own Ops implement it.
type budgetedHistoryOps interface {
	HistoryCtx(ctx context.Context, id types.RelID) ([]*types.Relationship, error)
}

// HistoryCtx is History under ctx's read budget (store.WithReadBudget): the
// same rows in the same order, or *store.ReadBudgetError (store.ErrReadBudget)
// and no rows. It counts one candidate (the ID) and, each before it is done,
// the history versions the read looks at (HistoryExamined, one per version, a
// delta version and its anchor as one), the stored bytes it decodes
// (DecodedBytes) and, on tiered, each closed shard it is about to open
// (ShardOpens: a relationship live nowhere is searched on every shard).
// Without a budget in ctx it is History after a ctx check. An Ops without the
// budgeted doors answers unmetered.
func (a *API) HistoryCtx(ctx context.Context, id types.RelID) ([]*types.Relationship, error) {
	ops, err := a.ready()
	if err != nil {
		return nil, err
	}
	if b, ok := ops.(budgetedHistoryOps); ok {
		return b.HistoryCtx(ctx, id)
	}
	if err := apiutil.CtxErr(ctx); err != nil {
		return nil, err
	}
	return ops.History(id)
}

// NextID generates and returns the next relationship ID.
func (a *API) NextID() types.RelID {
	if a == nil || !a.ok {
		return 0
	}
	return a.ops.NextID()
}
