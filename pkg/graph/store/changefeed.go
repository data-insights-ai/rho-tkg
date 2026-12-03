package store

// ChangeTag identifies the kind of mutation a change-log record describes. It
// is the first byte of a persisted change-log value (followed by the
// tag-specific msgpack body) and the discriminator a replica-apply path
// switches on. Tags are append-only: never renumber an existing tag, because
// the value is durable on disk.
type ChangeTag byte

// Change-log record tags. The body layout for each tag is defined alongside the
// wire format in internal/storeutil (the bodies reference the NodeWire/RelWire
// types); current-state Put records carry a bare NodeWire/RelWire payload.
const (
	// ChangeNodePut / ChangeRelPut carry the new CURRENT state of an entity
	// (a bare NodeWire / RelWire). Emitted by create, replace, replace-with-
	// history, and label-token mutation doors. Apply = upsert the current row.
	ChangeNodePut ChangeTag = 1
	ChangeRelPut  ChangeTag = 2

	// ChangeNodeDelete / ChangeRelDelete describe a delete. The body carries a
	// sub-kind (hard-cascade vs with-history): a hard cascade removes the
	// current rows with no tombstone/history; a with-history delete appends
	// tombstone version rows. ChangeNodeDelete additionally carries the
	// relationship tombstones for a cascade-with-history node delete.
	ChangeNodeDelete ChangeTag = 3
	ChangeRelDelete  ChangeTag = 4

	// ChangeNodeHistoryVersion / ChangeRelHistoryVersion append a history row at
	// an EXPLICIT version (not the current row). Emitted by PutNodeVersion /
	// PutRelVersion — the import, bitemporal-cascade-correction, migration, and
	// transaction-rollback-restore paths.
	ChangeNodeHistoryVersion ChangeTag = 5
	ChangeRelHistoryVersion  ChangeTag = 6

	// ChangeNodeHistoryTruncate / ChangeRelHistoryTruncate mirror a history
	// truncation (keep the N most recent versions) or a trim-from (drop versions
	// at or above a minimum). The body carries the entity ID and the bound plus
	// a flag distinguishing truncate (keep-count) from trim (min-version).
	ChangeNodeHistoryTruncate ChangeTag = 7
	ChangeRelHistoryTruncate  ChangeTag = 8

	// ChangeMeta is a replicated meta entry. Plain MetaSet does not emit it (a
	// synchronous meta write cannot share the async buffer's LSN/watermark);
	// MetaFormatMarkerCapability.MetaSetDurableRaising does, from the pending
	// batch, for the one entry a replica applies: the untimed valid-start mode
	// (any other key fails the apply closed). Delta exports skip
	// it. Body = key+value (MetaBody).
	ChangeMeta ChangeTag = 9

	// ChangeClear marks a full store clear (DropAll). A replica applying it must
	// reproduce the exact state a primary's Admin.Reset() ends up in, not just
	// wipe this Store implementation's own data: the graph layer above the Store
	// interface also holds Core-level in-memory state a bare store.Clear() cannot
	// reach (the as-of DocValues cache, unique-constraint ownership registries,
	// compaction/retention watermarks, operation counters) — see
	// core.reapCoreStateForClear, invoked by the replica apply path
	// immediately after this Store's own Clear(). Carries no body.
	ChangeClear ChangeTag = 10

	// ChangeForeignIncoming is the cross-machine incoming half-edge stub (ADR-0010
	// Model A): a relationship whose ID belongs to a FOREIGN slot but is stored
	// on the END node's shard so IncomingRelationships(END) is locally complete.
	// Body is the same as ChangeRelPut (the stub's RelWire), but a replica MUST
	// route apply by the END-node's slot (not the rel's slot, which is foreign),
	// idempotently — a plain ChangeRelPut apply would route by rel-slot and fail
	// ErrSlotNotLocal. Emitted only by the sharded store's RecordForeignIncoming.
	ChangeForeignIncoming ChangeTag = 11

	// ChangeForeignIncomingDelete removes a Model-A incoming half-edge stub
	// (ADR-0010 §3.3 cascade). It is the delete counterpart of ChangeForeignIncoming
	// and, like it, MUST route apply by the END-node's slot — the rel's own slot is
	// foreign, so a plain ChangeRelDelete apply would fail ErrSlotNotLocal. Emitted
	// when the END node is deleted (the stub's row + adjacency are removed from the
	// END shard) BEFORE the node's own with-history delete, so the node-delete
	// tombstone validation sees a stub-free adjacency. Body is ForeignIncoming
	// DeleteBody (rel ID + END-node ID for routing). Idempotent on apply.
	ChangeForeignIncomingDelete ChangeTag = 12

	// ChangeRangePurge is a retention range purge (ADR-0008 R3): a single logical
	// record naming a PREDICATE ("label L older than T"), NOT N per-entity deletes.
	// A replica RE-EXECUTES the predicate against its own state — because replicas
	// apply LSN-ordered, their pre-purge state for label L below the boundary is
	// byte-identical to the primary's, so the same range predicate removes exactly
	// the same entities (even onto a different shard count). Body is RangePurgeBody
	// (label token + boundary + mode). Idempotent: re-executing below an
	// already-advanced watermark is a no-op.
	ChangeRangePurge ChangeTag = 13

	// ChangeRelRangePurge is a relationship retention range purge:
	// the relationship sibling of ChangeRangePurge, naming the PREDICATE
	// "relationships of type T minted before B". A replica re-executes it
	// against its own state and advances its own per-type watermark. Body is
	// RelRangePurgeBody (type token + boundary + mode). A separate tag, not a
	// kind field on tag 13: a replica that predates it stops at the unknown tag
	// instead of purging NODES of the label that happens to share the token, so
	// replicas are upgraded first. Idempotent.
	ChangeRelRangePurge ChangeTag = 14
)

// String renders the tag for diagnostics and tests.
func (t ChangeTag) String() string {
	switch t {
	case ChangeNodePut:
		return "NodePut"
	case ChangeRelPut:
		return "RelPut"
	case ChangeNodeDelete:
		return "NodeDelete"
	case ChangeRelDelete:
		return "RelDelete"
	case ChangeNodeHistoryVersion:
		return "NodeHistoryVersion"
	case ChangeRelHistoryVersion:
		return "RelHistoryVersion"
	case ChangeNodeHistoryTruncate:
		return "NodeHistoryTruncate"
	case ChangeRelHistoryTruncate:
		return "RelHistoryTruncate"
	case ChangeMeta:
		return "Meta"
	case ChangeClear:
		return "Clear"
	case ChangeForeignIncoming:
		return "ForeignIncoming"
	case ChangeForeignIncomingDelete:
		return "ForeignIncomingDelete"
	case ChangeRangePurge:
		return "RangePurge"
	case ChangeRelRangePurge:
		return "RelRangePurge"
	default:
		return "ChangeTag(unknown)"
	}
}

// Valid reports whether t is a known change tag.
func (t ChangeTag) Valid() bool {
	return t >= ChangeNodePut && t <= ChangeRelRangePurge
}

// ChangeRecord is one entry of the durable ordered change-log (op-log). LSN is
// the monotonic cluster commit sequence (gap-free, ascending == commit order);
// Tag is the mutation kind; Payload is the tag-specific msgpack body (decoded
// by the consumer / replica-apply path). The Payload is owned by the caller —
// implementations return a copy, never an alias into store-internal buffers.
type ChangeRecord struct {
	LSN     uint64
	Tag     ChangeTag
	Payload []byte
}

// ChangeFeedCapability is OPTIONAL. Backends that maintain a durable, ordered
// change-log (op-log) expose it so a primary can stream committed mutations and
// a replica resume from a checkpoint. It is the topology-agnostic foundation
// for replication; on its own it is also usable as change-data-capture, an
// audit trail, and point-in-time recovery.
//
// Semantics:
//   - Records are returned in ascending LSN order; LSNs are strictly monotonic
//     across the lifetime of a store (preserved across a clean restart) and gap-free on
//     the happy path. After a process kill the LSNs of units that were not yet flushed
//     are minted again for other records. A failed flush can leave a permanent gap (the LSN was
//     consumed but its record never committed) — consumers must tolerate gaps
//     and rely only on monotonic ascending order.
//   - Only DURABLY-COMMITTED records are visible: a record buffered but not yet
//     flushed is not surfaced. A consumer resumes from LastCommittedLSN.
//   - The feed is MUTATION-LEVEL: every write door appends its record with its
//     row, one per store mutation, with an LSN drawn at the mutation, inside a
//     transaction or batch too. A rolled-back transaction leaves its records and
//     then those of its restores.
//   - The change-log ALONE does not converge a replica from empty: a replica
//     bootstraps from a full snapshot (export, including the token registry)
//     and then tails the feed from the snapshot's LSN. Tokens referenced by a
//     record are resolvable from the snapshot plus the record's own wire bytes.
//
// Callbacks passed to ForEachChange are invoked OUTSIDE backend locks (the same
// contract as IterationCapability.ForEachNodeID), so callback code may re-enter
// Store methods. A nil callback returns ErrInvalidStoreMutation.
type ChangeFeedCapability interface {
	// ChangeFeed returns up to limit committed records with LSN > afterLSN, in
	// ascending LSN order. limit <= 0 returns all available records (callers
	// concerned with memory should prefer ForEachChange or pass a positive
	// limit). Payloads are owned copies.
	ChangeFeed(afterLSN uint64, limit int) ([]ChangeRecord, error)

	// ForEachChange streams committed records with LSN > afterLSN in ascending
	// LSN order, invoking fn for each. Returning false from fn stops iteration
	// early. The ChangeRecord (including Payload) passed to fn is valid only for
	// the duration of the call; copy Payload to retain it.
	ForEachChange(afterLSN uint64, fn func(ChangeRecord) bool) error

	// LastCommittedLSN returns the highest durably-committed LSN, or 0 when the
	// change-log is empty.
	LastCommittedLSN() (uint64, error)
}

// FeedFlushCapability is OPTIONAL. A feed backend whose LastCommittedLSN flushes
// the whole store before it returns implements it.
type FeedFlushCapability interface {
	// LastCommittedLSNFlushes declares that LastCommittedLSN flushes the store.
	LastCommittedLSNFlushes()
}

// MintedLSNCapability is OPTIONAL. A feed backend whose every read flushes the whole store first implements it, so a
// transaction or batch ends without a flush and takes its LSN from MintedLSN.
type MintedLSNCapability interface {
	// MintedLSN returns the highest LSN minted so far, without a flush; 0 with the log off.
	MintedLSN() (uint64, error)
}

// ChangeLogStatusCapability is OPTIONAL. A backend that exposes
// ChangeFeedCapability whether or not its change-log is actually recording (the
// in-tree memory and badger stores always expose the feed methods, returning an
// empty feed when the log is disabled) implements this so a consumer can tell
// "recording" from "present but off". ExportSince / Watermark use it to fail
// closed when the log is disabled — a delta that silently recorded nothing would
// be a data-loss footgun in a backup. A feed backend that does not implement it
// is assumed active (it opted into exposing the feed). Core also uses it to gate
// the per-tx change-log buffer and the append-only-registry behavior.
type ChangeLogStatusCapability interface {
	// ChangeLogEnabled reports whether this store is recording committed
	// mutations to its change-log.
	ChangeLogEnabled() bool
}

// ChangeLogDropCapability is OPTIONAL. A backend implements it so a consumer
// that has read the log through an LSN can drop those records, their memory
// (memory) or their keys (badger, tiered). The sharded store does not.
//
// After DropChangesThrough(n) the records with LSN at or below n are gone;
// LastCommittedLSN and the records above n are unchanged. A feed read with
// afterLSN below the floor fails with ErrChangesDropped; a read with afterLSN
// equal to the floor is the normal feed.
type ChangeLogDropCapability interface {
	// DropChangesThrough drops the records with LSN at or below lsn. An lsn above
	// LastCommittedLSN is refused with ErrInvalidStoreMutation before any effect;
	// an lsn at or below the floor is a no-op; a store whose log is off refuses
	// with ErrCapabilityNotSupported.
	DropChangesThrough(lsn uint64) error

	// ChangeLogFloor returns the highest dropped LSN, or 0 when nothing was
	// dropped: the log starts after it.
	ChangeLogFloor() (uint64, error)
}
