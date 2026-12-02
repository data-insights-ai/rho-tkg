// This file is the CANONICAL consumer surface for sentinel errors: every
// sentinel a public Graph operation can return is re-exported here, so
// `errors.Is(err, graph.ErrX)` always works with a single import. Each
// variable below is a pure alias of the one canonical declaration (store,
// internal/core, io, index, or registry — see the import each block aliases
// from); sub-packages that re-export the same sentinels alias those same
// values. NEVER redeclare a sentinel with errors.New on a second surface —
// the message would match while errors.Is silently stops working.
// TestSentinelAliasesShareIdentity enforces this.
package graph

import (
	indexpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/index"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/core"
	registrypkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/registry"
	iopkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/io"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	tieredpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/tiered"
)

// ErrCapabilityNotSupported is the capability-missing sentinel — returned
// (wrapped with the missing-capability name) when a graph operation needs
// an optional Store capability that the configured backend does not
// implement. Callers MUST check via errors.Is(err, ErrCapabilityNotSupported);
// the wrapping message is diagnostic only.
var ErrCapabilityNotSupported = storepkg.ErrCapabilityNotSupported

// ErrChangesDropped is returned by a change-feed read (ChangeFeed,
// ForEachChange, Watch, ExportSince) whose start lies below the records a
// consumer dropped with Replication().DropChangesThrough.
var ErrChangesDropped = storepkg.ErrChangesDropped

// ErrPrimaryRegistryStale (RETRYABLE) and ErrRegistryDiverged (FATAL) classify
// a replica token-refetch failure during ApplyChange/ApplyChanges: stale means
// the primary's registry snapshot has not yet caught up to the record (pause and
// retry); diverged means the replica's registry is not a prefix of the primary's
// (re-bootstrap required). Check with errors.Is to branch retry-vs-abort.
var (
	ErrPrimaryRegistryStale = storepkg.ErrPrimaryRegistryStale
	ErrRegistryDiverged     = storepkg.ErrRegistryDiverged
)

// ErrWireFormatVersionUnsupported is the on-disk format sentinel — returned
// when a store directory (or an individual persisted row) declares a wire
// format version newer than this binary supports. The store fails closed at
// open instead of misdecoding data written by a newer release. Aliases
// store.ErrWireFormatVersionUnsupported.
var ErrWireFormatVersionUnsupported = storepkg.ErrWireFormatVersionUnsupported

// ErrHistoryAnchorIntervalMismatch is returned at open when Config.HistoryAnchorInterval
// differs from the interval a store's existing delta history was written at (the
// interval is baked into the on-disk delta layout — a mismatch would silently
// reconstruct against the wrong anchor). Reopen at the original interval, or rewrite
// history. Aliases store.ErrHistoryAnchorIntervalMismatch.
var ErrHistoryAnchorIntervalMismatch = storepkg.ErrHistoryAnchorIntervalMismatch

// ErrValidFromOutsideIDRange is returned by a create on a store that mints IDs
// at valid time (tiered Config.MintAtValidFrom, ADR-0013) when the ValidFrom
// lies before the ID epoch 2026-01-01 UTC or past the ID's last instant
// (2034-12-02 19:29 UTC). Aliases store.ErrValidFromOutsideIDRange.
var ErrValidFromOutsideIDRange = storepkg.ErrValidFromOutsideIDRange

// Store entity sentinels re-exported for public Graph API callers.
// Graph methods return ErrNodeNotFound / ErrRelNotFound for missing current
// entities (including bulk GetByIDs requests with any missing explicit ID),
// and ErrNodeExists / ErrRelExists for caller-supplied-ID create paths
// (Import / AddByIDIfAbsent) when an entity at that ID is already present.
var (
	ErrNodeNotFound = storepkg.ErrNodeNotFound
	ErrRelNotFound  = storepkg.ErrRelNotFound
	ErrNodeExists   = storepkg.ErrNodeExists
	ErrRelExists    = storepkg.ErrRelExists
)

// Index sentinel errors. Returned from the index sub-API.
var (
	ErrIndexExists                      = storepkg.ErrIndexExists
	ErrIndexNotFound                    = storepkg.ErrIndexNotFound
	ErrElementsIndexUnsupported         = storepkg.ErrElementsIndexUnsupported
	ErrTemporalIndexExists              = storepkg.ErrTemporalIndexExists
	ErrTemporalIndexNotFound            = storepkg.ErrTemporalIndexNotFound
	ErrVectorIndexExists                = storepkg.ErrVectorIndexExists
	ErrVectorIndexNotFound              = storepkg.ErrVectorIndexNotFound
	ErrDimensionMismatch                = storepkg.ErrDimensionMismatch
	ErrInvalidTemporalIndexConfig       = storepkg.ErrInvalidTemporalIndexConfig
	ErrInvalidVectorIndexConfig         = storepkg.ErrInvalidVectorIndexConfig
	ErrInvalidVectorValue               = storepkg.ErrInvalidVectorValue
	ErrInvalidShardDepth                = storepkg.ErrInvalidShardDepth
	ErrInvalidQueryLimit                = storepkg.ErrInvalidQueryLimit
	ErrInvalidQueryCursor               = storepkg.ErrInvalidQueryCursor
	ErrValidEndAfterUnsupported         = storepkg.ErrValidEndAfterUnsupported
	ErrValidStartRangeUnsupported       = storepkg.ErrValidStartRangeUnsupported
	ErrPropertyIndexCurrentOnly         = storepkg.ErrPropertyIndexCurrentOnly
	ErrAdjacencyByValidStartUnsupported = storepkg.ErrAdjacencyByValidStartUnsupported
	ErrAdjacentEndsUnsupported          = storepkg.ErrAdjacentEndsUnsupported
	ErrIndexProviderExists              = indexpkg.ErrIndexProviderExists
	ErrIndexProviderNotFound            = indexpkg.ErrIndexProviderNotFound
	ErrIndexProviderEmptyName           = indexpkg.ErrIndexProviderEmptyName
	// ErrOrderedScanTemporal is returned by
	// g.Nodes().ForEachByLabelPropertyRangeOrdered when temporal QueryOpts are
	// supplied — the ordered / top-k door is current-state only in v1.
	ErrOrderedScanTemporal = storepkg.ErrOrderedScanTemporal
)

// Registry sentinel errors. Surface through node/rel mutations.
var (
	ErrEmptyName        = registrypkg.ErrEmptyName
	ErrRegistryNotEmpty = registrypkg.ErrRegistryNotEmpty
)

// Sentinel errors re-exported from pkg/graph/internal/core for the public API.
var (
	ErrNoLabels                = core.ErrNoLabels
	ErrNilNode                 = core.ErrNilNode
	ErrNilRelationship         = core.ErrNilRelationship
	ErrZeroID                  = core.ErrZeroID
	ErrInvalidID               = core.ErrInvalidID
	ErrVersionOverflow         = core.ErrVersionOverflow
	ErrNotTieredStore          = core.ErrNotTieredStore
	ErrAlreadyClosed           = core.ErrAlreadyClosed
	ErrGraphClosed             = core.ErrGraphClosed
	ErrReadOnlyReplica         = core.ErrReadOnlyReplica
	ErrNilGraph                = core.ErrNilGraph
	ErrNilStore                = core.ErrNilStore
	ErrNilContext              = core.ErrNilContext
	ErrNilTxCallback           = core.ErrNilTxCallback
	ErrInvalidTimeRange        = core.ErrInvalidTimeRange
	ErrLabelNotFound           = core.ErrLabelNotFound
	ErrLastLabel               = core.ErrLastLabel
	ErrBatchFailed             = core.ErrBatchFailed
	ErrBatchDone               = core.ErrBatchDone
	ErrTooManyLabels           = core.ErrTooManyLabels
	ErrTooManyProperties       = core.ErrTooManyProperties
	ErrKeyTooLong              = core.ErrKeyTooLong
	ErrValueTooLarge           = core.ErrValueTooLarge
	ErrNameTooLong             = core.ErrNameTooLong
	ErrSelfLoop                = core.ErrSelfLoop
	ErrValidFromBeforePrevious = core.ErrValidFromBeforePrevious
	ErrReplaceVersionNotListed = core.ErrReplaceVersionNotListed
	// A cascade (SetNodeVersionInterval / SetRelVersionInterval) on a hard-deleted
	// entity; also matches ErrNodeNotFound / ErrRelNotFound.
	ErrEntityDeleted = core.ErrEntityDeleted
	// Cross-machine (foreign-endpoint) edges (ADR-0010).
	ErrForeignEndpointUnsupported = core.ErrForeignEndpointUnsupported
	ErrForeignEndpointConstraint  = core.ErrForeignEndpointConstraint
	ErrInvalidForeignEndpoint     = storepkg.ErrInvalidForeignEndpoint
	// Generic-door belief-state pin conflict (QueryOpts.TxPin).
	ErrConflictingTemporalOpts = core.ErrConflictingTemporalOpts
	// Vector search refuses the belief-state pin (index holds latest vectors only).
	ErrVectorSearchTxPinUnsupported = core.ErrVectorSearchTxPinUnsupported
	// Transaction-time backfill.
	ErrTxBackfillDisabled = core.ErrTxBackfillDisabled
	ErrInvalidTxFrom      = core.ErrInvalidTxFrom
	ErrTxOrder            = core.ErrTxOrder
	// A claim of the instant 0 on a store with the legacy valid axis (round 11).
	ErrZeroInstantLegacyAxis = core.ErrZeroInstantLegacyAxis
	// Named as-of (Erkenntniszeit) tags.
	ErrInvalidAsOfTag  = core.ErrInvalidAsOfTag
	ErrTooManyAsOfTags = core.ErrTooManyAsOfTags
	// HLC clock-merge seam.
	ErrInvalidClockAdvance = core.ErrInvalidClockAdvance
	// Unique property constraints (ADR-0002).
	ErrUniqueViolation             = core.ErrUniqueViolation
	ErrUniqueViolationExisting     = core.ErrUniqueViolationExisting
	ErrUniqueConstraintExists      = core.ErrUniqueConstraintExists
	ErrUniqueConstraintNotFound    = core.ErrUniqueConstraintNotFound
	ErrUniqueUnsupportedType       = core.ErrUniqueUnsupportedType
	ErrUniqueEventLabelUnsupported = core.ErrUniqueEventLabelUnsupported
	// History retention & compaction (ADR-0001).
	ErrHistoryCompacted = core.ErrHistoryCompacted
	// Effective timeline pin ahead of the commit clock.
	ErrTxPinTooNew = core.ErrTxPinTooNew
	// Effective adjacency scan with a direction other than Outgoing / Incoming.
	ErrInvalidDirection           = core.ErrInvalidDirection
	ErrCompactionProtectedTag     = core.ErrCompactionProtectedTag
	ErrInvalidRetentionPolicy     = core.ErrInvalidRetentionPolicy
	ErrCompactionChangeLogEnabled = core.ErrCompactionChangeLogEnabled
	// Retention purge (ADR-0008).
	ErrRetentionExpired               = core.ErrRetentionExpired
	ErrRetentionPurgeDisabled         = core.ErrRetentionPurgeDisabled
	ErrRetentionPurgeChangeLogEnabled = core.ErrRetentionPurgeChangeLogEnabled
	ErrInvalidPurgePolicy             = core.ErrInvalidPurgePolicy
	// Admin.Reset safety valve.
	ErrResetDisabled = core.ErrResetDisabled
	// Config.DisableIntegrityHashes.
	ErrIntegrityDisabled     = core.ErrIntegrityDisabled
	ErrIntegrityModeMismatch = core.ErrIntegrityModeMismatch
	// Config.UntimedValidStart.
	ErrUntimedModeMismatch      = core.ErrUntimedModeMismatch
	ErrInvalidUntimedValidStart = core.ErrInvalidUntimedValidStart
	// Config.DurableCommit.
	ErrCommitNotDurable = core.ErrCommitNotDurable
	// Exact legal erasure.
	ErrExactErasureDisabled           = core.ErrExactErasureDisabled
	ErrInvalidExactErasureRequest     = core.ErrInvalidExactErasureRequest
	ErrExactErasureRelationshipEscape = storepkg.ErrExactErasureRelationshipEscape
	ErrExactErasureClosureLimit       = storepkg.ErrExactErasureClosureLimit
	ErrExactErasureChangeLogRetained  = storepkg.ErrExactErasureChangeLogRetained
)

// IO sentinels. Re-exported so external callers can write
// `errors.Is(err, ErrImportSizeLimit)` without dipping into internal/core.
// Mirrored on pkg/graph/io as well — pick whichever import the caller
// already has.
var (
	ErrNilReader            = core.ErrNilReader
	ErrNilWriter            = core.ErrNilWriter
	ErrIncompatibleExport   = core.ErrIncompatibleExport
	ErrIncompatibleRegistry = core.ErrIncompatibleRegistry
	ErrCorruptExport        = core.ErrCorruptExport
	ErrImportSizeLimit      = core.ErrImportSizeLimit
)

// Delta export/merge sentinels (ExportSince / ImportMerge). Re-exported so
// callers can `errors.Is(err, ErrCursorUnknown)` from pkg/graph directly.
var (
	ErrCursorUnknown     = core.ErrCursorUnknown
	ErrDeltaBaseMismatch = core.ErrDeltaBaseMismatch
)

// ErrBackupExists is returned by g.IO().BackupTo / BackupDeltaTo when the
// deterministic target filename already exists in the backup directory — the
// one-call backup ergonomics layer over Export/ExportSince never silently
// overwrites a prior backup. Aliases io.ErrBackupExists; there is no
// internal/core declaration to mirror because BackupTo/BackupDeltaTo are pure
// filesystem orchestration over the existing Export/ExportSince doors.
var ErrBackupExists = iopkg.ErrBackupExists

// ErrNoVersionAsOf is the bitemporal sentinel returned by g.Temporal().NodeAsOf
// / RelAsOf when no version was committed at or before the supplied
// transaction time.
var ErrNoVersionAsOf = core.ErrNoVersionAsOf

// ErrNoVersionValidAt is returned by g.Temporal().NodeAt / RelAt / NodeAtTx /
// RelAtTx when the entity is known (current or historical rows exist) but no
// version's effective valid-time interval covers the requested instant.
// Aliases store.ErrNoVersionValidAt so a consumer that bans pkg/graph/store
// imports can still classify the error with errors.Is(err,
// graph.ErrNoVersionValidAt) — previously this sentinel leaked raw from
// those four public doors with no pkg/graph-qualified alias.
var ErrNoVersionValidAt = storepkg.ErrNoVersionValidAt

// ErrTxDone is the transaction-completion sentinel returned by g.Tx().Run /
// RunContext / the imperative *GraphTx methods when the transaction has
// already committed or rolled back. Aliases store.ErrTxDone so external
// callers can use either qualifier.
var ErrTxDone = storepkg.ErrTxDone

// Relationship property-index sentinel re-exports.
var (
	ErrRelPropertyIndexUnsupported = storepkg.ErrRelPropertyIndexUnsupported
)

// ErrIngestClosed is the ingest pipeline sentinel (ADR-0006). It is returned by a session
// method (Submit / Close) or by g.Ingest().WaitApplied when the pipeline (the
// graph and its applier) has been closed before the work could be applied — an
// enqueue racing Close is rejected cleanly with this sentinel, never
// accepted-then-dropped and never hung. Aliases core.ErrIngestClosed so external
// callers can classify it with errors.Is(err, graph.ErrIngestClosed).
var ErrIngestClosed = core.ErrIngestClosed

// TieredStore reference/event ontology sentinels (ADR-0007; see
// docs/architecture.md "TieredStore rules"). Reachable through THREE different
// sub-APIs depending on which door the caller used, so they are re-exported
// here (the central consumer surface) rather than in a single sub-API package's
// own errors.go.
var (
	// ErrNotReferenceEntity is returned by g.Tier().Archive/Restore when the
	// target entity is not a reference entity — event entities cannot be
	// archived.
	ErrNotReferenceEntity = tieredpkg.ErrNotReferenceEntity
	// ErrEventPropertyIndex was returned by g.Index().CreateProperty on a
	// tiered.Store for an event label.
	//
	// Deprecated: since v4.58.0 property indexes cover every label on every
	// tiered shard and nothing returns it; removed in v5.0.0.
	ErrEventPropertyIndex = tieredpkg.ErrEventPropertyIndex //nolint:staticcheck // SA1019: the deprecated re-export keeps errors.Is matches compiling
	// ErrPrimaryLabelClassMutation is returned by g.Nodes().AddLabelToken /
	// RemoveLabelToken (and their WithHistory variants) when the mutation
	// would change the primary label's reference<->event ontology class.
	ErrPrimaryLabelClassMutation = tieredpkg.ErrPrimaryLabelClassMutation
)

// ErrNilSession is returned by every ingest.Session method (AddNode,
// AddRelationship, Submit, Close, ...) called on a nil *ingest.Session.
// ingest.Session is a TYPE ALIAS for core.Session (not a wrapper), so a
// pkg/graph caller holding a nil *ingest.Session reaches core.Session's own
// nil-receiver guard directly — this sentinel IS reachable through the
// public surface, unlike an internal-core-only guard. Aliases
// core.ErrNilSession so external callers can classify it with
// errors.Is(err, graph.ErrNilSession).
var ErrNilSession = core.ErrNilSession

// ErrRelSegmentDeclaration is returned by New when a Config.RelSegments entry
// is malformed or conflicts with another (ADR-0011).
var ErrRelSegmentDeclaration = storepkg.ErrRelSegmentDeclaration

// ErrRelSegmentNotDeclared is returned by the g.Admin() segment doors for a
// relationship type that Config.RelSegments did not declare.
var ErrRelSegmentNotDeclared = storepkg.ErrRelSegmentNotDeclared

// ErrRelSegmentDirLocked is returned by New when Config.SegmentDir is held by
// another open graph (ADR-0011 S3).
var ErrRelSegmentDirLocked = storepkg.ErrRelSegmentDirLocked

// ErrRelSegmentManifestInvalid is returned by New when Config.SegmentDir's
// manifest is unreadable, damaged or of an unknown version (ADR-0011 S3).
var ErrRelSegmentManifestInvalid = storepkg.ErrRelSegmentManifestInvalid

// ErrRelSegmentFileInvalid is returned by New when a segment file that
// Config.SegmentDir's manifest lists is missing, truncated, damaged or fails
// its integrity roots (ADR-0011 S3).
var ErrRelSegmentFileInvalid = storepkg.ErrRelSegmentFileInvalid
