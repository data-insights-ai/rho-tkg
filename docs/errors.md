# Error Sentinels Reference

This page documents public error sentinels returned by the temporal knowledge graph API. Each sentinel is a unique identity usable with `errors.Is()` to classify errors by type.

Coverage spans three sources:

- **`pkg/graph` re-exports** — sentinels aliased into `pkg/graph/errors.go` so a single `import "github.com/data-insights-ai/rho-tkg/v4/pkg/graph"` reaches them via `graph.ErrXxx`. Most sections below are this source.
- **`pkg/graph/store`-only sentinels** — declared in `pkg/graph/store/errors.go` but NOT aliased into `pkg/graph`. A handful of these leak through public `Graph` methods anyway (documented per-row below); callers must `import "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"` and check `errors.Is(err, store.ErrXxx)` — `errors.Is(err, graph.ErrXxx)` will not match. See "Store-Internal Sentinels" below.
- **`pkg/types` sentinels** — declared in `pkg/types/*.go`. Some are aliased verbatim into `pkg/graph/internal/core` and therefore reachable as `graph.ErrXxx` too (documented both places, cross-referenced); the rest are `pkg/types`-only, surfaced by direct `pkg/types` API calls (`Node`/`Relationship` methods, `PropertySlice`, `RegisterPropertyStructType`, Allen-relation helpers, temporal-value validation) that a caller can reach without going through the Graph façade at all. See "pkg/types Sentinels" below.

## Store — Entity Queries

| Sentinel | Package | Meaning | Typical Doors |
|----------|---------|---------|---------------|
| `ErrNodeNotFound` | store | Node does not exist in the graph | `g.Nodes().Get()`, `g.Nodes().Retract*()` (an unknown ID; a deleted one also matches `ErrEntityDeleted`), `g.Nodes().LatestStamps()` (an ID without any row), `g.Temporal().NodeAt*()`, all rel mutations requiring node validation |
| `ErrRelNotFound` | store | Relationship does not exist | `g.Rels().Get()`, `g.Rels().Retract*()` (an unknown ID; a deleted one also matches `ErrEntityDeleted`), `g.Rels().LatestStamps()` (an ID without any row), `g.Temporal().RelAt*()` |
| `ErrNodeExists` | store | Node with the caller-supplied ID already exists | `g.Nodes().Import()`, `g.IO().Import()` (when ID collision occurs) |
| `ErrRelExists` | store | Relationship with the caller-supplied ID already exists | `g.Rels().Import()`, `g.IO().Import()` (when ID collision occurs) |

## Store — Indexes

| Sentinel | Package | Meaning | Typical Doors |
|----------|---------|---------|---------------|
| `ErrIndexExists` | store | Property index already exists at the given name (node OR relationship) | `g.Index().CreateProperty()`, `g.Index().CreateRelProperty()` |
| `ErrIndexNotFound` | store | Property index not found (also returned by the range doors when no usable index exists for non-temporal opts, so callers fall back to a scan; a temporal `QueryOpts` needs no index there; the ID-only ordered walks return it for temporal opts too) | `g.Index().DeleteRelProperty()`, `g.Nodes().ForEachIDByLabelPropertyRangeOrdered()` / `ForEachIDByLabelPropertyPrefix()` and `Rels()` mirrors, `g.Rels().ForEachByTypePropertyRange()`, index mutation/removal doors |
| `ErrElementsIndexUnsupported` | store | An operation that needs value equality on a key with an Elements property index (`PropertyIndexOptions.Elements`, backlog 63), or Elements with RangeCounts | `g.Index().CreatePropertyWithOptions()` / `CreateRelPropertyWithOptions()`, `g.Constraints().CreateUnique()`, `g.Nodes().GetOrCreateByKey()`, `g.Nodes().ByLabelAndProperties()`, `g.Index().CreateComposite()`, `g.Temporal().ForEachNodeEffectiveByLabelAndProperties()` / `ForEachNodeEffectiveByLabelAndPropertyValues()`; see api.md "Elements index" |
| `ErrRelPropertyIndexUnsupported` | store | The backend recognizes relationship property indexes but declines to CREATE them. No in-tree backend returns it (tiered builds the index per shard). Query still works via the type-scan fallback. Distinct from `ErrCapabilityNotSupported` | `g.Index().CreateRelProperty()` |
| `ErrTemporalIndexExists` | store | Temporal index already exists | `g.Index().CreateTemporal()`, `g.Index().CreateHighFrequency()` |
| `ErrTemporalIndexNotFound` | store | Temporal index not found | `g.Index().DeleteTemporal()`, `g.Index().DeleteHighFrequency()` |
| `ErrVectorIndexExists` | store | Vector index already exists | `g.Index().CreateVector()` |
| `ErrVectorIndexNotFound` | store | Vector index not found | `g.Index().SearchNearest()` |
| `ErrDimensionMismatch` | store | Vector dimension does not match the index | `g.Index().SearchNearest()` |
| `ErrInvalidTemporalIndexConfig` | store | Temporal index configuration is invalid (non-positive or fractional-millisecond high-frequency bucket size) | `g.Index().CreateHighFrequency()` |
| `ErrInvalidVectorIndexConfig` | store | Vector index configuration is invalid | `g.Index().CreateVector()` |
| `ErrInvalidVectorValue` | store | Vector value is invalid (NaN, Inf, wrong dimension) | `g.Index().SearchNearest()`, vector index query paths |
| `ErrInvalidShardDepth` | store | Shard depth is out of valid range | Any query door with an unknown `QueryOpts.Depth` (`g.Nodes().ByLabel()` / `All()`, `g.Rels().ByType()` / `All()`, index searches) |
| `ErrInvalidQueryLimit` | store | Query limit is negative (`0` = unbounded; there is no upper cap) | Scan/query paths with limits |
| `ErrInvalidQueryCursor` | store | Pagination cursor is invalid | Paginated query paths |
| `ErrValidEndAfterUnsupported` | store | `QueryOpts.ValidEndAfter` outside a current `ByLabelAndProperty` / `ByLabelAndPropertyValues` (another door, or with a time filter or pin) | Every `QueryOpts` door |
| `ErrValidStartRangeUnsupported` | store | `QueryOpts.ValidStartFrom..ValidStartTo` outside the version-aware adjacency doors (`Rels().ForEachAdjacentEndpointAt`, its Ctx form, `ForEachAdjacentRelAt`), or there without a temporal filter | Every `QueryOpts` door |
| `ErrAdjacencyByValidStartUnsupported` | store | the store keeps no adjacency ordered by valid start (a badger or tiered store made without its `Config.AdjacencyByValidStart`, a memory store with declared segment types); the door never scans the node instead. Also badger's `New` with the option on a store that holds relationships written without the entries (nothing written), tiered's `New` with the option on an existing store made without it, the split writes (`PutRelEntityAndOut`, `PutRelIncoming` and their deletes) on a store with the entries, and on such a tiered store a relationship whose legs would lie on two shards and the archive of a node with a relationship on the reference shard (before any effect) | `Rels().ForEachAdjacentByValidStart`, badger and tiered `New`, the badger split writes, the tiered relationship creates, `Tier().Archive` |
| `ErrPropertyIndexCurrentOnly` | store | a pinned or windowed read (`TxPin`, `TxAt`, `ValidAt`, a valid-time window, a membership door) on a node property index whose label is in `PropertyIndexCurrentOnlyLabels` (CURRENTONLY), refused before any work | `ByLabelAndProperty`, `ByLabelAndPropertyValues`, the membership doors |

## Indexes — Provider Registration

| Sentinel | Package | Meaning | Typical Doors |
|----------|---------|---------|---------------|
| `ErrIndexProviderExists` | index | An index provider is already registered with that name | `g.Index().RegisterProvider()` |
| `ErrIndexProviderNotFound` | index | No index provider registered with that name | `g.Index().UnregisterProvider()` |
| `ErrIndexProviderEmptyName` | index | Index provider name cannot be empty | `g.Index().RegisterProvider()`, `UnregisterProvider()` |
| `ErrOrderedScanTemporal` | store | **LEGACY — no longer returned by anything.** The ordered / prefix range doors used to decline temporal `QueryOpts` with it; they now SERVE those opts via a sound full fold (values resolved at the pin, then sorted — see query-planners.md). Kept exported so an `errors.Is` match still compiles | none (historically `g.Nodes().ForEachByLabelPropertyRangeOrdered()`) |

## Registry

| Sentinel | Package | Meaning | Typical Doors |
|----------|---------|---------|---------------|
| `ErrEmptyName` | registry | Label, relationship type, or property key name cannot be empty | `g.Nodes().Add*()` with blank label, `g.Rels().Add*()` with blank type |
| `ErrRegistryNotEmpty` | registry | A token registry's bulk name import was asked to load into a non-empty registry. Consumed inside `g.IO().Import()`: an identical existing mapping is accepted, a different one is returned as `ErrIncompatibleRegistry`. No public door returns it today (`g.Admin().Reset()` keeps the registries) | none (internal to `g.IO().Import()`) |

## Temporal & Constraints

| Sentinel | Package | Meaning | Typical Doors |
|----------|---------|---------|---------------|
| `ErrValidFromBeforePrevious` | core | `tkg_valid_from` must be strictly greater than the previous version's valid-from | `g.Nodes().Update()`, `g.Rels().Update()` with explicit `tkg_valid_from` |
| `ErrValidFromOutsideIDRange` | store | A create on a tiered store with `Config.MintAtValidFrom` whose `ValidFrom` an ID cannot carry: before the snowflake epoch 2026-01-01 UTC, or past the end of the 48-bit microsecond field, 2034-12-02 19:29 UTC (ADR-0013). A relationship with a reference or archived start node is not refused: its ID is minted at the clock. Also `tiered.ErrValidFromOutsideIDRange` | `g.Nodes().Add()`, `g.Rels().Add()`, batch adds (`g.Batch()`), with `tkg_valid_from` outside the range |
| `ErrNoVersionAsOf` | core | No entity version recorded at the given transaction time | `g.Temporal().NodeAsOf()`, `g.Temporal().RelAsOf()` |
| `ErrEntityDeleted` | core | The entity was hard-deleted; a valid-time correction is not appended after its tombstone. Also matches `ErrNodeNotFound` / `ErrRelNotFound` (`errors.Is` holds for both); an ID that never existed returns only the not-found sentinel | `g.Temporal().SetNodeVersionInterval()` / `SetRelVersionInterval()` and their `*WithTx` variants, `GraphTx.SetNodeVersionInterval()` / `SetRelVersionInterval()`, the `BatchBuilder` and ingest `Session` doors of the same names; every retraction door (`g.Nodes()` / `g.Rels()` `Retract()` / `RetractWithTx()`, `GraphTx.RetractNode*()` / `RetractRelationship*()`, the `BatchBuilder` and ingest `Session` doors of the same names) on an ID already deleted or retracted: a delete's tombstone is not turned into a retraction, nothing is written; the excise doors (`g.Temporal().ExciseNodeValidity()` / `ExciseRelValidity()`, `*WithTx`, `GraphTx` / `BatchBuilder` twins) on a hard-deleted entity |
| `ErrNoVersionValidAt` | store | The entity is known (current or historical rows exist) but no version's effective valid-time interval covers the requested instant. Aliases `store.ErrNoVersionValidAt` — previously leaked raw from these four doors with no `pkg/graph` alias | `g.Temporal().NodeAt()`, `g.Temporal().RelAt()`, `g.Temporal().NodeAtTx()`, `g.Temporal().RelAtTx()`; `g.Temporal().ExciseNodeValidity()` / `ExciseRelValidity()`, their `*WithTx` variants and `GraphTx` / `BatchBuilder` twins when no version is valid anywhere in `[a, b)` (nothing to excise, also the excised hole itself; nothing written), and every valid-time read inside an excised span |
| `ErrConflictingTemporalOpts` | core | `QueryOpts.TxPin` (the belief-state / knowledge-time pin) was set together with a valid-time filter (`ValidAt` / `ValidStart` / `ValidEnd`) or with `TxAt`; TxPin resolves like `NodesAsOf` with NO valid-time filtering, so combining it with any other temporal filter is contradictory and rejected rather than silently mis-resolved | `g.Nodes().All()` / `ByLabel()`, `g.Rels().All()` / `ByType()` with a conflicting `QueryOpts` |
| `ErrVectorSearchTxPinUnsupported` | core | `QueryOpts.TxPin` was set on a vector search. The vector index holds only the LATEST vector per node and drops deleted nodes entirely, so a belief-state (`AS OF SYSTEM TIME`) nearest-neighbor ranking is ill-defined — a node hard-deleted after the pin would be silently missing and distances would rank by post-pin vectors; the door refuses loudly instead | `g.Index().SearchNearest()` (and the tx-side mirror) with `QueryOpts.TxPin` set |
| `ErrInvalidClockAdvance` | core | The `AdvanceClock` target lands implausibly far ahead of wall-clock (more than the ~10-year skew tolerance) — guards against a unit/scale mixup (e.g. microseconds passed where milliseconds are expected) permanently poisoning the transaction clock | `g.Temporal().AdvanceClock()` |
| `ErrTemporalConstraint` | temporal | A temporal constraint was violated (interval predicate failed) | `g.Rels().Add*()` / `g.Rels().Update()` / `g.IO().Import()` with a configured constraint set |
| `ErrInvalidTemporalConstraint` | temporal | Temporal constraint definition is invalid (unknown kind, including the zero-value `TemporalConstraint{}`; also a nil `ConstraintSet.ForEach` callback) | `g.Constraints().Add()`, `g.Constraints().Set()` |
| `ErrRelBeforeStartNode` | temporal | Relationship begins before its start node is valid | `g.Rels().Add*()` with temporal validation enabled |
| `ErrRelBeforeEndNode` | temporal | Relationship begins before its end node is valid | `g.Rels().Add*()` with temporal validation enabled |
| `ErrRelAfterStartNode` | temporal | Relationship begins after its start node expires | `g.Rels().Add*()` with temporal validation enabled |
| `ErrRelAfterEndNode` | temporal | Relationship begins after its end node expires | `g.Rels().Add*()` with temporal validation enabled |
| `ErrRelExceedsStartNodeValidity` | temporal | Relationship validity extends beyond start node validity | `g.Rels().Add*()`, `g.Rels().Update()` with temporal validation |
| `ErrRelExceedsEndNodeValidity` | temporal | Relationship validity extends beyond end node validity | `g.Rels().Add*()`, `g.Rels().Update()` with temporal validation |

## Entity Validation

| Sentinel | Package | Meaning | Typical Doors |
|----------|---------|---------|---------------|
| `ErrNoLabels` | core | Node requires at least one label | `g.Nodes().Add*()` and every create path (node validation); removing the last label is `ErrLastLabel` |
| `ErrNilNode` | core | Pointer to Node is nil (canonically declared in `pkg/types` as `ErrNilNode` — same identity; see pkg/types Sentinels below) | All paths accepting `*Node` values |
| `ErrNilRelationship` | core | Pointer to Relationship is nil (canonically declared in `pkg/types` as `ErrNilRelationship` — same identity; see pkg/types Sentinels below) | All paths accepting `*Relationship` values |
| `ErrZeroID` | core | Entity ID is zero (invalid for import/creation) | `g.Nodes().Import()`, `g.Nodes().AddByIDIfAbsent()`, `g.Rels().Import()`, `g.IO().Import()` |
| `ErrInvalidID` | core | Entity ID is invalid | `g.IO().Import()` with corrupted IDs |
| `ErrVersionOverflow` | core | Entity version counter overflowed | `g.Nodes().Update()`, `g.Rels().Update()` after 2^32 mutations |
| `ErrLabelNotFound` | core | Node does not have the specified label | `g.Nodes().RemoveLabel()` with non-existent label |
| `ErrLastLabel` | core | Cannot remove the last label from a node | `g.Nodes().RemoveLabel()` on sole label |
| `ErrSelfLoop` | core | Relationship cannot start and end at the same node (when disallowed) | `g.Rels().Add*()` with `start == end` and `AllowSelfLoops=false` |
| `ErrForeignEndpointUnsupported` | core | Cross-machine (foreign-endpoint) edges require a partitioned (sharded) store | `g.Rels().AddByIDForeignEnd()` on a non-sharded store |
| `ErrForeignEndpointConstraint` | core | Temporal constraints cannot be enforced on a cross-machine edge (foreign end not locally available) | `g.Rels().AddByIDForeignEnd()` with temporal constraints configured |
| `ErrInvalidForeignEndpoint` | store | Malformed `ForeignEndpoint` descriptor (zero node ID, empty attested hash, or zero attest-time) | `g.Rels().AddByIDForeignEnd()` with an invalid descriptor |
| `ErrTooManyLabels` | core | Node exceeds max label count (default 50) | `g.Nodes().Add*()` with excess labels |
| `ErrTooManyProperties` | core | Entity exceeds max property count (default 1000) | `g.Nodes().Add*()`, `g.Nodes().Update()`, `g.Rels().Add*()`, `g.Rels().Update()` |
| `ErrKeyTooLong` | core | Property key exceeds max length (default 256) | `g.Nodes().Add*()`, `g.Nodes().Update()`, `g.Rels().Add*()`, `g.Rels().Update()` |
| `ErrValueTooLarge` | core | Property value exceeds max size (default 64 KiB) | `g.Nodes().Add*()`, `g.Nodes().Update()`, `g.Rels().Add*()`, `g.Rels().Update()` |
| `ErrNameTooLong` | core | Label, relationship type, or property key name exceeds max length (default 256) | `g.Nodes().Add*()`, `g.Rels().Add*()`, index names |

## Graph Lifecycle

| Sentinel | Package | Meaning | Typical Doors |
|----------|---------|---------|---------------|
| `ErrGraphClosed` | core | Graph is closed (no operations permitted) | All API calls after `g.Close()` |
| `ErrReplaceVersionNotListed` | core | The node's primary label is not in `Config.ReplaceVersionLabels`; the whole-row replace is refused, nothing written (ADR-0014) | `g.Nodes().ReplaceVersion()`, `GraphTx.ReplaceNodeVersion()` |
| `ErrAlreadyClosed` | core | The entity's current version is closed (`ValidTo` set, e.g. by `CloseVersion`); a mutation of it or a second close is refused | `g.Nodes()` / `g.Rels()` `CloseVersion()` (second close), `Update()`, `UpdateWithTx()`, `UpdateInPlace()`, `CompareAndSetProperty()`, and the `GraphTx` update doors on a closed entity |
| `ErrNotTieredStore` | core | Operation requires a tiered store but a different backend is configured | `g.Tier().Archive()`, `g.Tier().Restore()` on non-tiered backends |
| `ErrReadOnlyReplica` | core | Write operation on a read-only replica | `g.Nodes().Add*()`, mutations on `ReadOnlyReplica=true` graph |
| `ErrNilGraph` | core | Pointer to Graph is nil | Chained accessor calls on nil graph |
| `ErrNilStore` | store | Store pointer is nil (`store.ErrNilStore`, aliased in core) | `graph.New()` with a typed-nil `Config.Store` (a nil interface builds the default store); a store method on a nil receiver |

## Context & Transactions

| Sentinel | Package | Meaning | Typical Doors |
|----------|---------|---------|---------------|
| `ErrNilContext` | core | Context is nil; context.Background() required | All methods requiring `context.Context` |
| `ErrNilTxCallback` | core | Transaction callback is nil | `g.Tx().Run()`, `g.Tx().RunContext()` with nil callback |
| `ErrBatchFailed` | core | Batch had one or more failed operations, a caller-instant unit was refused before any write, or (with `Config.DurableCommit`) the durable flush failed — then it wraps `ErrCommitNotDurable` too. Queue-time validation errors (e.g. `ErrNoLabels`) are returned by the queue method itself, not by `Execute` | `BatchBuilder.Execute()` (`g.Batch().New()`), `g.Batch().Run()` / `RunContext()` |
| `ErrBatchDone` | core | Batch already executed (cannot reuse) | A second `Execute()`, or any queue method, on a `BatchBuilder` whose `Execute` has begun |
| `ErrInvalidTimeRange` | core | Supplied time range is invalid (start >= end, or the instant 0 where a bound is required on the legacy axis, as an excise start; negative instants are real instants). Aliases `store.ErrInvalidTimeRange`. Distinct identity from `types.ErrInvalidTimeRange` (see pkg/types Sentinels below) despite the identical name | `g.Temporal().NodesDuring()`, `g.Temporal().RelsDuring()`, `QueryOpts.ValidStart`/`ValidEnd` validation, `g.Nodes().CloseVersion()` with `t` at the valid axis's open end (0 on the legacy axis); the excise doors (`g.Temporal().ExciseNodeValidity()` / `ExciseRelValidity()`, `*WithTx`, `GraphTx` / `BatchBuilder` twins) on `a >= b` with a bounded `b`, or `a == 0` on the legacy axis (an open `b` excises the tail since v4.76.0; the batch doors at queue time; a negative `a` is a real start since sigma round 10); `g.Temporal().NodesAtTxByIDs()` / `RelsAtTxByIDs()` on `txAt == 0` (a pin is required; a pin at or below 0 on the effective, as-of and value-class doors is no longer an error since round 11: nothing was recorded by then) |

## Ingest Pipeline

| Sentinel | Package | Meaning | Typical Doors |
|----------|---------|---------|---------------|
| `ErrIngestClosed` | core | The ingest pipeline (graph + applier) is closed before the work could be applied — an enqueue racing `Close` is rejected cleanly with this sentinel (never accepted-then-dropped, never hung) | `g.Ingest()` `Session.Submit()` / `Session.Close()`, `g.Ingest().WaitApplied()`; every `Session` method after that session's own `Close` |
| `ErrNilSession` | core | An `ingest.Session` method was called on a nil `*Session`. `ingest.Session` is a type alias for `core.Session` (not a wrapper), so this is reachable directly through the public surface | Every error-returning `*ingest.Session` method (the adds, updates, deletes, retractions, `Set*VersionInterval` and their `*WithTx` forms, `Submit`, `Close`) called on a nil receiver (`Pending` returns 0) |

## I/O Operations

| Sentinel | Package | Meaning | Typical Doors |
|----------|---------|---------|---------------|
| `ErrNilReader` | io | Import reader is nil | `g.IO().Import()` |
| `ErrNilWriter` | io | Export writer is nil | `g.IO().Export()` |
| `ErrIncompatibleExport` | io | Export stream format version is not supported by this binary | `g.IO().Import()` with data from newer release |
| `ErrIncompatibleRegistry` | io | Imported registry conflicts with existing registry (e.g., diverged label tokens) | `g.IO().Import()` when registries are out of sync |
| `ErrCorruptExport` | io | Export record is corrupted or malformed | `g.IO().Import()` with truncated or corrupted stream. Wraps `store.ErrCorruptWire` (and `store.ErrWireFormatVersionUnsupported`) when the underlying cause is a decode-boundary rejection (see Integrity & Wire below; since v4.105.7, before it the cause was in the message only). The cause can also be the decoder's `io.EOF` / `io.ErrUnexpectedEOF` on a truncated record: test `ErrCorruptExport` before `io.EOF` |
| `ErrImportSizeLimit` | io | Import staging buffer exceeds maximum allowed size | `g.IO().Import()` with very large export streams |

## Delta Export & Merge

| Sentinel | Package | Meaning | Typical Doors |
|----------|---------|---------|---------------|
| `ErrCursorUnknown` | io | Export cursor is from another graph, ahead of the change-log, or predates retained history | `g.IO().ExportSince()` with invalid/stale cursor |
| `ErrDeltaBaseMismatch` | io | Delta does not match the base it is applied to (different snapshot state or epoch) | `g.IO().ImportMerge()` with mismatched base |

## Backup Ergonomics

| Sentinel | Package | Meaning | Typical Doors |
|----------|---------|---------|---------------|
| `ErrBackupExists` | io | The deterministic target filename (content-addressed by change-log cursor) already exists in the backup directory — `BackupTo`/`BackupDeltaTo` never silently overwrite a prior backup or pick for the caller | `g.IO().BackupTo()`, `g.IO().BackupDeltaTo()` |

## Replication & Change-Log

| Sentinel | Package | Meaning | Typical Doors |
|----------|---------|---------|---------------|
| `ErrPrimaryRegistryStale` | store | Primary's registry snapshot has not yet caught up to the change record (retryable) | `g.Replication().ApplyChange()` during token refetch |
| `ErrRegistryDiverged` | store | Replica's registry is not a prefix of primary's (fatal, re-bootstrap required) | `g.Replication().ApplyChange()` during token refetch |
| `ErrChangesDropped` | store | A change-feed read starts below the records a consumer dropped with `g.Replication().DropChangesThrough`: those records are gone, so the read fails instead of returning a gap. A read with `afterLSN` equal to `ChangeLogFloor()` is the normal feed | `g.Replication().ChangeFeed()` / `ForEachChange()` with `afterLSN` below the floor, `Watch()` from an LSN at or below it, `g.IO().ExportSince()` from a cursor below it (before any byte is written); memory, badger and tiered stores (RHO-1014, RHO-1018) |

## Transaction Handles

| Sentinel | Package | Meaning | Typical Doors |
|----------|---------|---------|---------------|
| `ErrTxDone` | store | Transaction already committed or rolled back (no further operations) | `GraphTx` methods (`g.Tx().Begin()`) after `Commit()` or `Rollback()` |

## Integrity & Wire

Sentinels guarding the on-disk / on-wire trust boundary: format compatibility and adversarial-or-corrupt-byte decoding. (Hash-chain verification itself — `g.Hash().VerifyNodeChain()` / `VerifyRelChain()` — returns a plain `(bool, error)`; the `error` is `ErrNodeNotFound`/`ErrRelNotFound` for a missing entity, documented under Store — Entity Queries above, not a dedicated hash-chain sentinel.)

| Sentinel | Package | Meaning | Typical Doors |
|----------|---------|---------|---------------|
| `ErrWireFormatVersionUnsupported` | store | On-disk wire format is newer than this binary supports | `graph.New()` with data directory created by newer release; per-row checked decode during `loadIndexes`, an import, a change feed or a replica apply; which release refuses which marker or row format: persistence.md "Upgrading a store" |
| `ErrHistoryAnchorIntervalMismatch` | store | Configured `HistoryAnchorInterval` differs from the interval the store's existing delta history was written at (baked into the on-disk delta layout; a mismatch would silently reconstruct against the wrong anchor) | `graph.New()` reopening a delta store at a different `Config.HistoryAnchorInterval` |
| `ErrCorruptWire` | store | msgpack decoding of a persisted, imported, or replicated row failed in a way indicating corrupt or adversarial bytes — including a recovered decoder panic (`guardMsgpackDepth` / `SafeUnmarshal`). The store trust boundary fails closed rather than crashing. **NOT re-exported through `pkg/graph`** under its own name — only the `ErrCorruptExport` wrapping alias is (see I/O Operations above) | a node or relationship read (badger) that misses the row of an entity the store lists, a damaged table block (v4.84.0), also `Rels().ForEachAdjacentByValidStart` and `ForEachAdjacentEnd` on such a relationship (RHO-1036); `g.Replication().ChangeFeed()` / `ForEachChange()` on a corrupt `0x09` change-log record; `g.Replication().ChangeRelationship()` on a corrupt put record or an unknown type token; `tiered.New` on a malformed day-type key in the global index; `g.Temporal().AsOfTags()` / `ResolveAsOf()` / `TagAsOf()` on a corrupted `asof_tags` MetaKV blob; wrapped as `ErrCorruptExport` at the `g.IO().Import()` trust boundary |

## Capabilities

| Sentinel | Package | Meaning | Typical Doors |
|----------|---------|---------|---------------|
| `ErrCapabilityNotSupported` | store | Required optional Store capability is not implemented by the configured backend | `g.IO().ExportSince()` on a store without an enabled change-log, `g.Replication().Watch()` on its very first pull — either no change-feed capability at all (an external store) or a store whose change-log is present but disabled (`store.ChangeLogStatusCapability.ChangeLogEnabled() == false`), mirroring the same fail-closed check as `Watermark`/`ExportSince`; `graph.New` with `Config.RelSegments` on a backend without column segments (ADR-0011 S2: every backend but memory), or with `Config.SegmentDir` on a backend without `store.RelSegmentDirCapability` (S3); `graph.New` with `Config.DurableCommit` on a store without stable storage (memory store, `BadgerInMemory`, an in-memory tiered or sharded store) |
| `ErrRelSegmentDeclaration` | store | A `Config.RelSegments` entry is malformed (blank type, `tkg_`/blank/duplicate column, unknown kind, `IntegrityBlockRows` not 0 or a power of two ≤ 4,096), a type is declared twice, `SegmentMemoryBudget` is negative, or a store re-declaration conflicts with an existing one (ADR-0011); `Config.SegmentDir` whitespace-only or set without `RelSegments`; the segment directory's manifest lists a type that is not declared identically (name, token, columns, `IntegrityBlockRows`); `DeclareRelSegment` after `OpenRelSegmentDir`, or `OpenRelSegmentDir` twice, with no declared type, or after an in-RAM seal (S3) | `graph.New`; `store.RelSegmentCapability.DeclareRelSegment` |
| `ErrRelSegmentNotDeclared` | store | The relationship type is not declared as a bulk (segment) type | `g.Admin().SealRelSegments()`, `g.Admin().RelSegmentStats()` |
| `ErrRelSegmentDirLocked` | store | `Config.SegmentDir` is held (flock on its `LOCK` file) by another open graph or store (ADR-0011 S3) | `graph.New`; `store.RelSegmentDirCapability.OpenRelSegmentDir` |
| `ErrRelSegmentManifestInvalid` | store | The segment directory's `MANIFEST` is unreadable, damaged (magic, length, CRC32C), of an unknown version, has unknown fields, or lists something impossible (a segment of an undeclared type, a sequence at or above `next_seq`, zero rows, a bad root). The open fails closed and touches nothing (ADR-0011 S3) | `graph.New`; `OpenRelSegmentDir` |
| `ErrRelSegmentFileInvalid` | store | A segment file the manifest lists is missing, of another size than listed, damaged (a section CRC, wraps `segment.ErrCorrupt`), fails its integrity roots (wraps `segment.ErrIntegrity`, naming the `IntegrityBlockRows` groups), or does not match its manifest entry (rows, root) or its type's declaration. The open fails closed and touches nothing (ADR-0011 S3) | `graph.New`; `OpenRelSegmentDir` |

## TieredStore Reference/Event Ontology

Sentinels enforcing `tiered.Store`'s reference-vs-event primary-label class boundary (see [`docs/architecture.md` § tiered.Store](architecture.md#tieredstore-pkggraphstoretiered)). Declared in `pkg/graph/store/tiered` and reachable through three DIFFERENT sub-APIs depending on which door the caller used, so they are re-exported centrally in `pkg/graph/errors.go` rather than in a single sub-API package's own `errors.go`.

| Sentinel | Package | Meaning | Typical Doors |
|----------|---------|---------|---------------|
| `ErrNotReferenceEntity` | tiered | The target entity is not a reference entity — event entities cannot be archived | `g.Tier().Archive()` / `Restore()` on an event-classed node |
| `ErrEventPropertyIndex` | tiered | **Deprecated — no longer returned since v4.58.0** (property indexes cover every label on every tiered shard); removed in v5.0.0. Kept exported so an `errors.Is` match still compiles | none (historically `g.Index().CreateProperty()` on an event-classed label) |
| `ErrPrimaryLabelClassMutation` | tiered | A label mutation would change the primary label's reference↔event ontology class (routing depends on this class, so flipping it mid-flight would fragment the version chain across shards) | `g.Nodes().AddLabel()` / `RemoveLabel()` — surfaced from the store-level label-token doors (`AddNodeLabelToken` / `RemoveNodeLabelToken` and their `WithHistory` variants) |

## Column Scans (Experimental)

| Sentinel | Package | Meaning | Typical Doors |
|----------|---------|---------|---------------|
| `ErrMixedNumericColumn` | store | A requested column holds both integral and floating values, so it has no single type; the scan refuses rather than widening. Also declared as `graph.ErrMixedNumericColumn` (same value, in `pkg/graph/column_scan.go`, outside the `errors.go` inventory) | `g.ScanNodeColumns()`, `g.ScanRelColumns()`, `store.ScanColumnsFromNodes()` |

## Replication Helpers

| Sentinel | Package | Meaning | Typical Doors |
|----------|---------|---------|---------------|
| `ErrNoEntityIdentity` | replication | A well-formed change record names no single entity (the store-global `ChangeMeta` and `ChangeClear` records and the predicate purges `ChangeRangePurge` / `ChangeRelRangePurge`); a CDC consumer handles these out of band | `replication.DecodeChangeIdentity()`, `g.Replication().ChangeIdentity()`, `replication.ChangeOpOf()` |

## Backend-Specific Sentinels

Declared by one store package and returned by its constructor or its own doors; not aliased into `pkg/graph`. Import the backend package to match them.

| Sentinel | Package | Meaning | Typical Doors |
|----------|---------|---------|---------------|
| `ErrCatalogConflict` | sharded | The persisted slot catalog disagrees with the config (claimed range, discipline, a missing shard directory). Experimental backend | `sharded.New()` |
| `ErrCatalogCorrupt` | sharded | The persisted slot catalog blob cannot be decoded | `sharded.New()` |
| `ErrForeignEndpointLocal` | sharded | A foreign-endpoint door was reached with an endpoint whose slot is local; use the ordinary door | `sharded.Store.PutRelationshipForeignEnd()` and its incoming mirror |
| `ErrChangeLogWatermarkUnreadable` | tiered | The change-log reseed watermark on the reference shard is unreadable at open; the feed doors fail closed, primary reads/writes keep working. Recover with `RecoverChangeLog` | the tiered store's change-feed doors, reached through `g.Replication()` |
| `ErrCrossShardArchiveRel` | tiered | **LEGACY — no longer returned**; archive/restore migrate relationship placement instead. Kept for `errors.Is` compatibility | none |
| `ErrManualRotation` | tiered | A manual rotation on a store with `Config.MintAtValidFrom`: its windows are calendar windows that follow `Config.Clock`, and a cut inside one would strand the rows already minted past it (ADR-0013) | `tiered.Store.RotateHotShard` / `ForceRotate` |
| `ErrDrainTimeout` | tiered | A bounded active-request drain did not reach zero (signals a checkin leak), wrapped into the close error | `g.Close()` / `tiered.Store.Close()` |
| `ErrShardPinned` | tiered | A move whose wait for the shard's pins passed its 2 s bound; nothing moved, and the move may be tried again | `g.Tier().MoveShard()` / `tiered.Store.MoveShard` |
| `ErrUniqueOwnerIndexNotDeclared` | tiered | A unique-owner claim or lookup on a (label, key) with no owner index declared | the store's owner-index doors (`PutUniqueOwner`, `SeedUniqueOwner`, `MarkUniqueOwnerIndexReady`, `UniqueOwner`), which rho's unique-constraint paths call on tiered |
| `ErrOversizedWAL` | badger | The data dir holds a WAL that cannot be opened safely at the configured `MemTableSize` (read-only open, or a WAL from a memtable above the 1 GB cap); open once writable at a large enough `MemTableSize` | `badger.New()`, `graph.New()` on a badger dir |
| `ErrInvalidEncryptionKeyLength` | badger | `EncryptionKey` length is not 0, 16, 24 or 32 bytes | `badger.New()` |
| `ErrEncryptionRequiresBlockCache` | badger | `EncryptionKey` set with `BlockCacheSize` 0 (Badger would panic at open) | `badger.New()` |
| `ErrNoBlockCacheNeedsPlainTables` | badger | `NoBlockCache` set with compression or an `EncryptionKey` (Badger would panic at open) | `badger.New()` |
| `ErrEncryptionRequiresIndexCache` | badger | `EncryptionKey` set with `IndexCacheSize` 0 (Badger would panic at the first encrypted flush) | `badger.New()` |

Three typed errors carry a failed operation (match them with `errors.As`): `graph.BatchError{Op, ID, Err}` (one failed op of a batch, in `BatchResult.Errors`), `*sharded.PartialBatchError{Op, CommittedShards, FailedShard, Err}` (a batch door that committed some shards and failed on one; `Unwrap` gives `Err`), and `*store.ReadBudgetError{Door, Limit, Budget, Work, ShardOpensLimited, ShardWindows, ShardsHeldBound}` (a selective read stopped at its budget, since v4.107.0; the last three say the shard-open scope at a `"shard opens"` or `"shards held"` refusal). `ReadBudgetError.Is` matches `store.ErrReadBudget`. That sentinel is declared in `pkg/graph/store/read_budget.go`, not re-exported as `graph.ErrReadBudget`. The doors are `docs/api.md` "Read budgets". A context without a budget does not return it.

Three internal sentinels have no exported alias and can reach a caller only as an error message: a nil callback on the callback scan doors (`ErrNilCallback`, e.g. `g.Temporal().ForEachNodeEffectiveByLabel` / `ForEachRelEffectiveByType`, the adjacent-ordinal and `ForEach*` scans), the commit clock reaching its maximum (`ErrCommitClockExhausted`, defence in depth) and `RecordForeignIncoming` refusing a foreign stamp implausibly far past the host clock (`ErrForeignStampImplausible`).

## Store-Internal Sentinels (Not Re-Exported Through pkg/graph)

These sentinels have **no alias in `pkg/graph/errors.go`**. Most are declared in `pkg/graph/store/errors.go`; `ErrReadBudget` is declared in `pkg/graph/store/read_budget.go`. Some are purely internal (never surfaced past the store implementation); others leak through a specific public `Graph` method (noted per row) because that door has no conversion step. To classify these, import the store package directly: `storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"` and check `errors.Is(err, storepkg.ErrXxx)` — `errors.Is(err, graph.ErrXxx)` will never match them. (`ErrCorruptWire`, also store-only and not re-exported, is documented above under Integrity & Wire alongside its wire-format sibling rather than repeated here.)

| Sentinel | Package | Meaning | Typical Doors |
|----------|---------|---------|---------------|
| `ErrStoreClosed` | store | The backing store instance has been closed; returned directly by store-implementation methods, independent of the graph-level `ErrGraphClosed` check | Any `Store` interface method called on a closed `badger.Store` / `memory.Store` / `tiered.Store`. Most graph-façade doors intercept with `ErrGraphClosed` first (via `core.checkOpen()`), so this is chiefly visible to a caller driving a `store.Store` implementation directly (custom wiring, store-level tests) |
| `ErrVersionNotFound` | store | The requested history version *number* does not exist for the entity (version-number lookup, distinct from a time-based query) | Store-level `GetNodeVersion(id, version)` / `GetRelVersion(id, version)`. Consumed and converted internally by most public callers — `g.Nodes().VersionBefore()` / `VersionAfter()` fold it into `(nil, nil)` or `ErrNodeNotFound`; `g.Temporal().NodeAsOf()` / `RelAsOf()` fold it into `ErrNoVersionAsOf`; `g.IO().Import()` takes it as "version absent" and writes the version |
| `ErrEntryTooLarge` | store | A write would hand the badger store an entry it cannot persist: a row or change-log record above the value-log file size (in an in-memory store, 1 MB), an on-disk property index key above 65,000 bytes, staging overhead included (`docs/badger.md` section 2) | Every badger node and relationship write door (put, replace, label changes, batches, history versions, a cascade delete whose record would be too large), before any mutation; tiered and sharded through their badger shards. Before v4.75.0 such an entry was acknowledged and then failed every flush |
| `ErrInvalidStoreMutation` | store | A `Store` implementation returned a result violating its documented contract (mismatched ID, non-ascending order, wrong row count, dangling adjacency reference), or a backend-specific mutation guard rejected the write (deleting a node that still has live relationships via a raw store call, a nil iteration callback, a write attempted against a read-only badger store) | Internal `store_validation.go` invariant checks that wrap a misbehaving custom `Store`; direct `memory.Store` / `badger.Store` / `tiered.Store` method calls that bypass the graph façade's cascade-safe doors; leaks raw from `g.Nodes()` / `g.Rels()` `HasHistory()` and `LatestStamps()` for a zero or negative ID |
| `ErrChangesNotAscending` | store | A batch passed to `ApplyChanges` is not in strictly ascending LSN order | `g.Replication().ApplyChanges(recs)` — the successful ascending prefix before the out-of-order record is still applied and watermarked; this sentinel itself is not re-exported through `pkg/graph` or `pkg/graph/replication` |
| `ErrInvalidForeignIncoming` | store | Malformed `store.ForeignIncomingEdge` descriptor (zero rel ID, empty type name, zero endpoint ID, or zero attest-time) | `g.Rels().RecordForeignIncoming()` |
| `ErrSlotNotLocal` | store | A PARTITIONED store was handed an entity whose snowflake slot it does not own (its authority lives on another partition). Re-exported as `sharded.ErrSlotNotLocal` (same value) | A point read or write routed to the wrong `sharded.Store` partition (an ID whose slot is unclaimed fails closed — see api.md's Sharded store section); also raised inside `g.IO().Import()` when a re-shard would drop a non-empty slot, where it drives the import rollback |
| `ErrReadBudget` | store | A selective read passed a `ReadBudget` limit and handed out no rows (an answer is exact or refused). The value is `*ReadBudgetError` (`Door`, `Limit`, `Budget`, `Work`, and at a shard refusal `ShardOpensLimited`, `ShardWindows`, `ShardsHeldBound`); `Limit` is `candidates`, `segments`, `shard opens`, `shards held`, `decoded bytes`, `history examined`, `buffer bytes` or `unsupported`; `errors.Is` matches this sentinel. A zero budget field is unbounded. A context with no budget does not return it | Every budgeted `Ctx` door listed in `docs/api.md` "Read budgets", since v4.107.0 |
| `ErrStreamsRefused` | store | A door a store with write streams (`tiered.Config.Streams`) does not route, refused before any effect with the door's name: transactions and batches over several streams, the change log, archive, purge, shard moves and maintenance, walks ordered by value, column reads, vector search, the planner's sketches, history compaction, a read-only open, a reopen. Declared in `pkg/graph/store/streams.go` | `g.Tx().Begin()`, `g.Batch().New()`, `g.Replication()` doors, `tiered.New` on a directory that holds data |
| `ErrWriteBufferAllowance` | store | A writable shard's memtables do not fit the bytes left of the store's `WriteBuffers` allowance; refused before the shard opens, nothing taken. Declared in `pkg/graph/store/write_buffers.go` | `tiered.New`, `badger.New`, the first write to a day whose shard is not open |

## Transaction-Time Backfill (§4.1)

| Sentinel | Package | Meaning | Typical Doors |
|----------|---------|---------|---------------|
| `ErrTxBackfillDisabled` | core | Transaction-time backfill is disabled (gate not set) | `g.Nodes()` / `g.Rels()` `AddWithTx()`, `UpdateWithTx()`, `DeleteWithTx()`, `RetractWithTx()` and their `GraphTx` / `BatchBuilder` / ingest `Session` twins, a `tkg_tx_from` property on Add / Import, when `Config.AllowTxBackfill=false`; `g.Temporal().SetNodeVersionIntervalWithTx()` / `SetRelVersionIntervalWithTx()` and their `GraphTx` / `BatchBuilder` / ingest `Session` twins; `g.Temporal().ExciseNodeValidityWithTx()` / `ExciseRelValidityWithTx()` and their `GraphTx` / `BatchBuilder` twins |
| `ErrInvalidTxFrom` | core | Backfilled `tkg_tx_from` or caller instant is invalid: negative or after the graph's current clock, or 0 on the `*WithTx` doors (a `tkg_tx_from` of 0 means unset). `ErrTxOrder` wraps it | `g.Nodes()` / `g.Rels()` `AddWithTx()`, `UpdateWithTx()`, `DeleteWithTx()`, `RetractWithTx()` and their twins, a `tkg_tx_from` property, with an invalid instant; `g.Temporal().SetNodeVersionIntervalWithTx()` / `SetRelVersionIntervalWithTx()` and their `GraphTx` / `BatchBuilder` / ingest `Session` twins; `g.Temporal().ExciseNodeValidityWithTx()` / `ExciseRelValidityWithTx()` and their `GraphTx` / `BatchBuilder` twins |
| `ErrZeroInstantLegacyAxis` | core | A valid-time claim of the instant 0 on a store on the legacy valid axis (`UntimedFromTxFrom`, `UntimedUnbounded`): its rows read a stored valid-from of 0 as "no claim" and a stored valid-to of 0 as open, so they cannot record the instant 0; nothing is written. Record it on an `UntimedWholeAxis` store (literal valid axis, where a plain 0 is the instant 0). Wraps `ErrInvalidTimeRange` (round 11) | `types.ExplicitInstant(0)` as `tkg_valid_from` or `tkg_valid_to` on every create, update and in-place update door (`g.Nodes()` / `g.Rels()`, `GraphTx`, `BatchBuilder`, ingest `Session`); `g.Constraints().DryRunValidate` (`DryRunRel.ValidFromSet` / `ValidToSet` at 0: an "invalid" violation) |
| `ErrTxOrder` | core | Caller transaction instant does not follow the entity's recorded history (wraps `ErrInvalidTxFrom`) | `g.Nodes()`/`g.Rels()` `DeleteWithTx()` / `UpdateWithTx()` / `RetractWithTx()`, `GraphTx.DeleteNodeWithTx()` / `UpdateNodeWithTx()` / `DeleteRelationshipWithTx()` / `UpdateRelationshipWithTx()` / `RetractNodeWithTx()` / `RetractRelationshipWithTx()`, the `BatchBuilder` and ingest `Session` doors of the same names (a refusal in a batch or ingest unit refuses the whole unit; also returned for a caller-instant delete over a recorded close at or after t, an update at t that changes nothing, and a second op on the same entity in one unit). Since v4.48.0 also a re-import of a deleted ID whose `tkg_tx_from` is at or below any `TxFrom` / `TxTo` / `DeletedAt` of the ID's chain: `g.Nodes().Import()` / `AddByIDIfAbsent()`, `g.Rels().Import()`, `GraphTx.ImportNodeWithID()` / `ImportRelationshipWithID()`; nothing is written; `g.Temporal().SetNodeVersionIntervalWithTx()` / `SetRelVersionIntervalWithTx()` and their `GraphTx` / `BatchBuilder` / ingest `Session` twins (after every `TxFrom` / `TxTo` of the chain); `g.Temporal().ExciseNodeValidityWithTx()` / `ExciseRelValidityWithTx()` and their `GraphTx` / `BatchBuilder` twins (after every `TxFrom` / `TxTo` of the chain; the batch twin refuses the whole unit) |

## Named As-Of Tags (§4.2)

| Sentinel | Package | Meaning | Typical Doors |
|----------|---------|---------|---------------|
| `ErrInvalidAsOfTag` | core | As-of tag name is blank or the instant is non-positive | `g.Temporal().TagAsOf()` with invalid inputs |
| `ErrTooManyAsOfTags` | core | Graph exceeds maximum as-of tags (4096) | `g.Temporal().TagAsOf()` after limit reached |

## Unique Property Constraints

Unique property constraints (`g.Constraints().CreateUnique(...)`) forbid two current nodes carrying the same value for a constrained `(label, property)`. Enforcement covers the standalone node doors (Add / AddWithTx / GetOrCreateByKey / AddByIDIfAbsent / Import / Update / UpdateWithTx / UpdateInPlace / CompareAndSetProperty / AddLabel), `BatchBuilder.AddNode`/`AddNodes`/`UpdateNode`/`UpdateNodeWithTx`, `GraphTx.AddNode`/`AddNodes` (all or nothing: one violation refuses the whole call)/`ImportNodeWithID`/`GetOrCreateByKey`/`UpdateNode`/`UpdateNodeWithTx`/`AddNodeLabel`, the ingest `Session` (creates, `UpdateNode`, `UpdateNodeWithTx`; strong and concurrent mode), `SetNodeVersionInterval` on every door (`Temporal()`, `GraphTx`, `BatchBuilder`, ingest `Session`; an open-ended patch is checked for both scopes, a bounded one against `UniqueForever` only), and `g.IO().Import` (default-strict — a duplicate rolls the whole import back; `ImportOptions.SkipUniqueValidation` opts a trusted restore out). Replica apply reproduces rows verbatim and does NOT enforce. Since v4.49.0 every door that claims a `UniqueForever` value withdraws the claims its call made when the call fails (a value the node owned before the call is kept); only a crash between the claim's MetaKV write and the row write can still leave a claim without its row (`ReleaseOwnership` frees it).

| Sentinel | Package | Meaning | Typical Doors |
|----------|---------|---------|---------------|
| `ErrUniqueViolation` | core | A write would make two current nodes hold the same value for a constrained `(label, property)`, a `UniqueForever` value already owned by another entity was claimed, or an import stream carried a duplicate. Wrapped with the label, key, and winning/owning entity ID | Every enforcing door listed above (node creates, imports, updates, label adds, `SetNodeVersionInterval()` on all four doors) and `g.IO().Import()` into a duplicate value |
| `ErrUniqueViolationExisting` | core | `CreateUnique` found existing duplicate values; the constraint is NOT installed. Wrapped with up to five offender IDs | `g.Constraints().CreateUnique()` over duplicated data |
| `ErrUniqueConstraintExists` | core | A unique constraint already exists for the `(label, property)`, or the registry is at capacity | `g.Constraints().CreateUnique()` |
| `ErrUniqueConstraintNotFound` | core | No unique constraint exists for the `(label, property)`, or `ReleaseOwnership` was called without a `UniqueForever` constraint on the pair | `g.Constraints().DropUnique()` / `ReleaseOwnership()` |
| `ErrUniqueUnsupportedType` | core | A constrained key or an existing/incoming value is a floating-point type (bit-pattern equality is user-hostile), or an unimplemented `UniqueScope` was requested | `g.Constraints().CreateUnique()`/`CreateUniqueForever()` over float data; a float write on a constrained key; `g.Nodes().GetOrCreateByKey()` / `Constraints().ReleaseOwnership()` with a non-scalar or float value |
| `ErrUniqueEventLabelUnsupported` | core | On the tiered store, `CreateUniqueForever` was requested on an event-class label (its permanent claims live in one MetaKV map), or `CreateUnique` on a store without the owner index. Since v4.81.0 (UNIQIDX) `CreateUnique` on an event label is kept by the tiered owner index on the hot volume; distinct from the tiered store's `ErrEventPropertyIndex` | `g.Constraints().CreateUniqueForever()` on an event label of a tiered graph; `CreateUnique()` there without an owner index |

## History Retention & Compaction

History compaction (`g.Admin().CompactHistoryNodes(...)` / `CompactHistoryRels(...)`) trims an entity's oldest version-history rows per a `RetentionPolicy`, keeping the newest belief and recording a per-entity detached-anchor stub. Compaction removes the ability to answer transaction-time pins older than the trimmed knowledge; that loss is explicit, never silent.

| Sentinel | Package | Meaning | Typical Doors |
|----------|---------|---------|---------------|
| `ErrHistoryCompacted` | core | A temporal read's transaction-time pin falls before compacted knowledge, so the answer would require a trimmed version. Point doors (`NodeAsOf` / `NodeAtTx` / rel mirrors) check per entity; scan doors (`NodesAsOf` / `ByLabel` with `TxAt` / `TxPin`) check the graph watermark and fail the whole scan | `g.Temporal().NodeAsOf()` / `NodeAtTx()` / `NodesAsOf()`, `g.Nodes().ByLabel()` / `g.Rels().ByType()` with a pin below compacted knowledge |
| `ErrTxPinTooNew` | core | The transaction-time pin of an effective-timeline door is above the commit clock (`PeekTx`): no write, `NowTx` or `CommittedTx` has handed it out, so a write at or below it may still land | `g.Temporal().NodeEffectiveTimeline()` / `RelEffectiveTimeline()` and every effective scan (`ForEachNodeEffective*` / `ForEachRelEffective*`, `NodesEffectiveByIDs()` / `RelsEffectiveByIDs()`) and `NodesAtTxByIDs()` / `RelsAtTxByIDs()`, `NodesAtOptsByIDs()` / `RelsAtOptsByIDs()` with a pin above `PeekTx()` |
| `ErrInvalidDirection` | core | `ForEachRelEffectiveAtNodes` was called with a direction other than `temporal.Outgoing` / `temporal.Incoming` (the zero value included); nothing is streamed | `g.Temporal().ForEachRelEffectiveAtNodes()` |
| `ErrCompactionProtectedTag` | core | A registered named as-of tag (§4.2) pins knowledge the policy would trim; a tag is a promise the state stays addressable. No history is trimmed. Remove the tag first | `g.Admin().CompactHistoryNodes()` / `CompactHistoryRels()` |
| `ErrInvalidRetentionPolicy` | core | The `RetentionPolicy` has no bound set (both `KeepVersions` and `KeepSince` zero) or a negative bound | `g.Admin().CompactHistoryNodes()` / `CompactHistoryRels()` |
| `ErrCompactionChangeLogEnabled` | core | Compaction is refused while the change-log is enabled (compaction records / replica apply / delta interplay land later), so no replica can silently diverge from a compacted primary | `g.Admin().CompactHistoryNodes()` / `CompactHistoryRels()` |
| `ErrRetentionExpired` | core | A temporal read's pin falls before a relevant label's retention watermark (whole entities purged below a policy boundary with no tombstone). Point doors (`NodeAtTx` / `NodeAsOf` / rel mirrors) check the queried entity's label watermark(s); scan doors (`NodesAsOf` / `ByLabel` / `All` with a temporal pin) fail the whole scan against the graph max watermark. A relationship purge (`PurgeExpiredRels`, backlog 21) sets a per-TYPE watermark: reads of that type (or of every type) below it fail, other types and nodes are answered. | `g.Temporal().NodeAtTx()` / `NodesAsOf()`, `g.Nodes().All()` / `ByLabel()` with a pin below a retention watermark |
| `ErrRetentionPurgeDisabled` | core | The retention-purge admin door was called but the graph was not opened with `Config.AllowRetentionPurge`. A no-tombstone hard removal must be explicitly enabled | `g.Admin().PurgeExpiredNodes()`, `g.Admin().PurgeExpiredRels()` |
| `ErrRetentionPurgeChangeLogEnabled` | core | The change-log is enabled but the store cannot emit the `ChangeRangePurge` / `ChangeRelRangePurge` predicate record (no `RangePurgeLogCapability` / `RelRangePurgeLogCapability`), so a purge would remove data locally without telling a replica — a silent divergence, refused. Defensive: no in-tree backend hits it (the native purge stores also implement `RangePurgeLogCapability`); it guards a future/partial backend | `g.Admin().PurgeExpiredNodes()`, `g.Admin().PurgeExpiredRels()` |
| `ErrInvalidPurgePolicy` | core | The `PurgePolicy` is missing its `Label`, carries a non-positive `Before`, or names an unsupported `Mode`; a `RelPurgePolicy` names no `Types` or an empty one, carries a non-positive `Before`, or names a `Mode` other than `PurgeByAge` | `g.Admin().PurgeExpiredNodes()`, `g.Admin().PurgeExpiredRels()` |
| `ErrResetDisabled` | core | `g.Admin().Reset()` (a whole-graph destructive wipe — every entity, index, history row, named as-of tag, and unique-constraint definition) was called but the graph was not opened with `Config.AllowReset`. Mirrors `ErrRetentionPurgeDisabled`'s safety-valve pattern (BACKLOG 13d) | `g.Admin().Reset()` |
| `ErrIntegrityDisabled` | core | The graph was opened with `Config.DisableIntegrityHashes` (backlog 61): it holds no integrity hashes, so the integrity doors have nothing to verify and do not answer "valid". Also returned by `New` for `Config.RelSegments` with hashes off (a segment's witness is built over the rows' hashes) | `g.Hash().VerifyNodeChain`, `g.Hash().VerifyRelChain`, `g.Tier().VerifyShard`, `New` |
| `ErrIntegrityModeMismatch` | core | `New` on a store written under the other `Config.DisableIntegrityHashes` setting (persisted with the store at its first open; a store holding rows from before the setting existed was written with hashes on). Fail closed: a store never holds hashed and unhashed rows side by side. Reopen with the setting the store was written under, or export with it and import into a new store (an off-graph drops the hashes it imports; an on-graph refuses an off-export, `ErrCorruptExport`) | `New` |
| `ErrUntimedModeMismatch` | core | `New` on a store whose rows were written under the other `Config.UntimedValidStart` mode, configured explicitly (`UntimedDefault` opens a store under its own mode) (persisted with the store at its first open; a store holding rows from before the option existed is an `UntimedFromTxFrom` store), or whose conversion to `UntimedUnbounded` did not finish (reopen under `UntimedUnbounded` or `UntimedDefault` finishes it); `Admin().SetUntimedValidStart(ctx, UntimedFromTxFrom)` on an `UntimedUnbounded` graph (the conversion is one way); `IO().Import` of an export written under the other mode into a store with rows, `IO().ImportMerge` of a delta of the other mode (nothing written); `UntimedWholeAxis` (round 11) is fixed at creation: `New` under it on a store with rows of another mode, `New` under another explicit mode on a whole-axis store, `Admin().SetUntimedValidStart` on a whole-axis graph, and an untimed `CompareAndSetProperty` of an entity whose valid time is not one whole-axis segment under it (nothing written; a label change applies per segment). Fail closed: a store never holds creates of both modes. Reopen with the store's mode, or convert a `TxFrom` store once with `Admin().SetUntimedValidStart(ctx, UntimedUnbounded)` | `New`, `Admin().SetUntimedValidStart`, `IO().Import`, `IO().ImportMerge` |
| `ErrInvalidUntimedValidStart` | core | `Config.UntimedValidStart` is out of range, or the `Admin().SetUntimedValidStart` mode is not `UntimedFromTxFrom` or `UntimedUnbounded` (`UntimedDefault` names no target) | `New`, `Admin().SetUntimedValidStart` |
| `ErrCommitNotDurable` | core | `Config.DurableCommit` is set and the store's durable flush failed after the group was applied: the group is committed in memory (visible, not rolled back, change-log records minted) but not on disk. It stays in the pending write buffer and the next successful flush (the next durable commit, an empty `Tx().Run`, the background flush, or `Close`) persists it; until then a crash can lose it. The store error is wrapped alongside; from `BatchBuilder.Execute` the error also wraps `ErrBatchFailed` (the result carries a `durable-commit` `BatchError`). Standalone mutations and concurrent-mode ingest are not covered by `DurableCommit` and never return it | `GraphTx.Commit`, `g.Tx().Run` / `RunContext` / `RunWithLSN` (with the committed LSN), `BatchBuilder.Execute`, the strong ingest applier (`Session.Submit` / `g.Ingest().WaitApplied()`) |
| `ErrExactErasureDisabled` | core | The bounded legal-erasure door was called without the explicit `Config.AllowExactErasure` safety opt-in | `g.Admin().ExactErase()` |
| `ErrInvalidExactErasureRequest` | core | The exact-erasure request is empty, contains a non-positive node/relationship ID, or omits positive relationship-closure bounds for node erasure | `g.Admin().ResolveExactErasure()` / `g.Admin().ExactErase()` |
| `ErrExactErasureRelationshipEscape` | store | A current or historical relationship version touching a declared node has an identity absent from the declared relationship set. The operation refuses before writing and never widens caller scope implicitly | `g.Admin().ExactErase()` / direct `store.ExactErasureCapability` |
| `ErrExactErasureClosureLimit` | store | Current-plus-history relationship closure exhausted its caller-declared relationship-identity, scanned-version, or endpoint-node-identity bound. Planning or execution refuses before mutation | `g.Admin().ResolveExactErasure()` / `g.Admin().ExactErase()` / direct `store.ExactErasureCapability` |
| `ErrExactErasureChangeLogRetained` | store | Exact erasure found enabled, buffered, scoped, or persisted change-log material. Change records contain full entity payloads, so leaving them behind would retain erased data; the operation refuses before writing | `g.Admin().ExactErase()` / direct `store.ExactErasureCapability` |

Compaction declines with `ErrCapabilityNotSupported` on the sharded backend (memory, badger and tiered implement `store.HistoryCompactionCapability`). Retention purge (R2–R5) is implemented on memory, badger, tiered, and sharded; it is gated at the graph layer by `Config.AllowRetentionPurge` (`ErrRetentionPurgeDisabled` when off).

## pkg/types Sentinels

`pkg/types` is directly importable (`import "github.com/data-insights-ai/rho-tkg/v4/pkg/types"`). A handful of its sentinels are aliased verbatim into `pkg/graph/internal/core` and are therefore ALSO reachable as `graph.ErrXxx` (cross-referenced in their row below and in the section that documents the graph-side alias); the rest are `pkg/types`-only and never pass through the Graph façade at all — they surface from direct `pkg/types` API calls (`Node`/`Relationship` mutators, `PropertySlice`, `RegisterPropertyStructType`, Allen-relation helpers, `TemporalValue` validation, `RecurrencePattern.Expand`).

| Sentinel | Package | Meaning | Typical Doors |
|----------|---------|---------|---------------|
| `ErrNilNode` | types | Pointer to Node is nil. Same identity as `graph.ErrNilNode` / `core.ErrNilNode` — `pkg/types` is the canonical declaration (see Entity Validation above) | `(*types.Node)` mutator methods called on a nil receiver (`SetProperty`, `AddLabel`, `RemoveLabel`, `Freeze`, ...) |
| `ErrNilRelationship` | types | Pointer to Relationship is nil. Same identity as `graph.ErrNilRelationship` / `core.ErrNilRelationship` — `pkg/types` is the canonical declaration (see Entity Validation above) | `(*types.Relationship)` mutator methods called on a nil receiver |
| `ErrNilPropertySlice` | types | Pointer to PropertySlice is nil. Not re-exported through `pkg/graph` | `(*types.PropertySlice)` methods (`Set`, `Delete`, ...) called on a nil receiver |
| `ErrFrozenNode` | types | Node is frozen (returned by a scan/plural read); mutation requires `DeepCopy()` first. Not re-exported through `pkg/graph` | Error-returning `types.Node` mutators (`SetProperty`, `AddLabel`, ...) called on a frozen node; void/bool mutators panic instead |
| `ErrFrozenRelationship` | types | Relationship is frozen; mutation requires `DeepCopy()` first. Not re-exported through `pkg/graph` | Error-returning `types.Relationship` mutators called on a frozen relationship; void/bool mutators panic instead |
| `ErrTypeNotHashable` | types | A type registered via `RegisterPropertyStructType` does not implement `HashableValue`. Not re-exported through `pkg/graph` | `types.RegisterPropertyStructType(v)` |
| `ErrTypeNotDeepCopyable` | types | A type registered via `RegisterPropertyStructType` does not implement `DeepCopier`. Not re-exported through `pkg/graph` | `types.RegisterPropertyStructType(v)` |
| `ErrPropertyTypeNameCollision` | types | Two registered custom property struct types share the same type name from different packages. Not re-exported through `pkg/graph` | `types.RegisterPropertyStructType(v)` |
| `ErrOpenInterval` | types | An Allen-relation interval is open: an endpoint is 0 / the axis's open end, where the helper needs a finite one. Not re-exported through `pkg/graph`: match `types.ErrOpenInterval` | `types.Relate(aStart, aEnd, bStart, bEnd)` (any endpoint 0), `types.RelateOpen` (a start 0), `types.ValidAxis.Relate` / `RelateVersion`; `g.Temporal().NodeInterval` / `RelInterval` / `RelateNodes` / `RelateRels` on an open-ended version (`pkg/graph/internal/core/temporal_allen.go`). `types.Compose` / `ComposeSets` return no error |
| `ErrInvalidInterval` | types | An Allen-relation interval has start >= end. Not re-exported through `pkg/graph` | `types.Relate`, `types.RelateOpen`, `types.ValidAxis.Relate` / `RelateVersion`; `g.Temporal().NodeInterval` / `RelInterval` / `RelateNodes` / `RelateRels` |
| `ErrReservedPrefix` | types | A property key uses the reserved `tkg_` prefix. Not re-exported through `pkg/graph` | `types.PropertySlice.Set()`, `types.NewPropertySlice(map)` |
| `ErrEmptyPropertyKey` | types | A property key is the empty string. Not re-exported through `pkg/graph` | `types.PropertySlice.Set()`, `types.NewPropertySlice(map)` |
| `ErrUnsupportedValueType` | types | A property value is not on the recursive allowlist (or a deep-copy round-trip changed its shape — an internal invariant break). Not re-exported through `pkg/graph` | `types.PropertySlice.Set()`, `types.NewPropertySlice(map)`, `DeepCopy()`, `types.RegisterPropertyStructType()` (nil or non-struct) |
| `ErrUnsupportedMapType` | types | A property value is a map type other than `map[string]any` / `map[string]string`. Not re-exported through `pkg/graph` | `types.PropertySlice.Set()` with an unsupported map value |
| `ErrMaxDepthExceeded` | types | A property value's nesting exceeds the 32-level depth limit. Not re-exported through `pkg/graph` | `types.PropertySlice.Set()`, `types.NewPropertySlice(map)` |
| `ErrInvalidTemporalValue` | types | A `TemporalValue` fails shape validation (unknown kind, empty rendering, oversized rendering). Not re-exported through `pkg/graph` | `pkg/types/temporal_value.go` validation helpers |
| `ErrInvalidTimeRange` | types | **DISTINCT IDENTITY** from the `core`/`store`/`graph` sentinel of the same name (see Context & Transactions above) — `pkg/types/recurrence.go` declares its own `errors.New("types: invalid time range")`, never aliased to or from the core/store one. Returned when a `RecurrencePattern.Expand(from, to)` window is empty or inverted. Not re-exported through `pkg/graph` | `types.RecurrencePattern.Expand(from, to)` |
| `ErrRecurrenceSpanTooLarge` | types | A `RecurrencePattern.Expand(from, to)` window exceeds the maximum expansion span (`to - from` too large). Not re-exported through `pkg/graph` | `types.RecurrencePattern.Expand(from, to)` |

---

## Using errors.Is

To classify errors returned by graph API calls, use the `errors.Is()` function from the `errors` standard library:

```go
import (
	"context"
	"errors"
	"log"

	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

func main() {
	g, _ := graph.New(graph.Config{SnowflakeNodeID: 4})
	defer g.Close()

	ctx := context.Background()

	// Query a node that doesn't exist
	_, err := g.Nodes().Get(ctx, types.NodeID(999999))
	if err != nil {
		// Classify the error by type
		if errors.Is(err, graph.ErrNodeNotFound) {
			log.Println("Node does not exist — create it or handle gracefully")
		} else if errors.Is(err, graph.ErrGraphClosed) {
			log.Println("Graph is closed — reinitialize")
		} else {
			log.Printf("Unexpected error: %v", err)
		}
	}

	// Batch operations: queue-time validation fails the queue call itself,
	// apply-time failures are collected and reported by Execute.
	bb, err := g.Batch().New()
	if err != nil {
		log.Fatal(err)
	}
	if _, err := bb.AddNode([]string{"Person"}, map[string]any{"name": "Alice"}); err != nil {
		log.Fatal(err)
	}
	if _, err := bb.AddNode(nil, nil); errors.Is(err, graph.ErrNoLabels) {
		log.Println("rejected at queue time — not part of the batch")
	}
	_ = bb.UpdateNode(types.NodeID(999999), map[string]any{"x": 1}) // unknown ID: fails at Execute
	if res, err := bb.Execute(); errors.Is(err, graph.ErrBatchFailed) {
		log.Printf("%d operation(s) failed — see res.Errors", res.Failed)
	}
}
```

The sentinels `pkg/graph/errors.go` re-exports (most of the core, store and io rows above; a row says when one is not) are reached with a single import:

```go
import "github.com/data-insights-ai/rho-tkg/v4/pkg/graph"

// Check with a single qualifier
errors.Is(err, graph.ErrNodeNotFound)
errors.Is(err, graph.ErrTxBackfillDisabled)
errors.Is(err, graph.ErrPrimaryRegistryStale)
```

Sentinels documented under "Store-Internal Sentinels" (`ErrReadBudget` included) and `ErrCorruptWire` under "Integrity & Wire" have no `graph.ErrXxx` alias — reach them via `pkg/graph/store` directly:

```go
import storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"

// GetNodeVersion(id, version) returns storepkg.ErrVersionNotFound raw at the
// store layer — there is no graph.ErrVersionNotFound.
if _, err := someStore.GetNodeVersion(id, version); errors.Is(err, storepkg.ErrVersionNotFound) {
	log.Println("that version number does not exist for this entity")
}
```

`ErrNoVersionValidAt` DOES have a `graph.ErrXxx` alias (added alongside this
example — it used to be store-only, hence the historical footgun this
section used to warn about):

```go
// g.Temporal().NodeAt(id, at) returns graph.ErrNoVersionValidAt (identical
// to storepkg.ErrNoVersionValidAt — pick whichever import you already have).
if _, err := g.Temporal().NodeAt(id, at); errors.Is(err, graph.ErrNoVersionValidAt) {
	log.Println("no version covers that instant")
}
```
