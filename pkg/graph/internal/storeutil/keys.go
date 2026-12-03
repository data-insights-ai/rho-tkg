// Package storeutil hosts shared helpers used by the Store backend
// implementations: the binary key encoding for the Badger backend, the
// msgpack wire format, pagination and temporal-filter helpers. The public
// Store contract (interface, QueryOpts, sentinel errors) lives in
// pkg/graph/store; this package only contains backend-internal helpers.
package storeutil

import (
	"encoding/binary"

	snowflake "github.com/bds421/rho-snowflake-2026"

	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// Chokepoint invariant for raw snowflake.ID: this file (binary key encoding)
// is one of a small set of files that legitimately consume raw snowflake.ID
// values. The rest of pkg/graph flows typed (NodeID / RelID / EntityID); the
// raw form is needed here only because keys are big-endian uint64 byte slices
// and the snowflake bits are the canonical sort order on disk. Other Tier D
// raw-ID files: wire.go (msgpack on-disk format), lru.go (type-agnostic
// cache), entity_locks.go (type-agnostic lock pool).
//
// Key prefix tags — single-byte, non-overlapping, fixed-width keys.
// All snowflake IDs are stored as big-endian uint64 (cast from int64) for correct
// sort order. Tokens are stored as big-endian uint16.
const (
	KeyNode      byte = 0x01 // + 8B nodeID                              =  9B
	KeyRel       byte = 0x02 // + 8B relID                               =  9B
	KeyLabel     byte = 0x03 // + 2B labelToken + 8B nodeID              = 11B
	KeyRelType   byte = 0x04 // + 2B relTypeToken + 8B relID             = 11B
	KeyOut       byte = 0x05 // + 8B start + 2B type + 8B end + 8B rel   = 27B
	KeyIn        byte = 0x06 // + 8B end + 2B type + 8B start + 8B rel   = 27B
	KeyHistNode  byte = 0x07 // + 8B nodeID + 8B version              = 17B
	KeyHistRel   byte = 0x08 // + 8B relID + 8B version               = 17B
	KeyChangeLog byte = 0x09 // + 8B LSN                               =  9B
	KeyExAdj     byte = 0x0D // + 8B node + 1B dir + 8B rel            = 18B
	// KeyOutByStart / KeyInByStart hold a live relationship's legs in the
	// order of its valid start (badger.Config.AdjacencyByValidStart):
	// + 8B node + 2B type + 8B start (order-preserving) + 8B rel = 27B, no value.
	KeyOutByStart byte = 0x12
	KeyInByStart  byte = 0x13
	// KeyFlushStage holds a staged flush (FLUSHPART, docs/badger.md rule 1):
	// + 8B staging sequence + the entry's own key; value = 1B op + value.
	// Live only between a staged flush's start and its clean-up; recovery at
	// open applies or deletes it. No reader iterates it.
	KeyFlushStage byte = 0x0E
	KeyMeta       byte = 0x0F // + variable (rare, only registry keys)
)

// Key size constants — byte counts for the Badger key layout.
const (
	SizeNodeKey    = 1 + 8             // 9B
	SizeRelKey     = 1 + 8             // 9B
	SizeLabelIdx   = 1 + 2 + 8         // 11B
	SizeRelTypeIdx = 1 + 2 + 8         // 11B
	SizeAdjacency  = 1 + 8 + 2 + 8 + 8 // 27B
	SizeHistKey    = 1 + 8 + 8         // 17B
	SizeChangeLog  = 1 + 8             // 9B
	SizeExAdj      = 1 + 8 + 1 + 8     // 18B
	SizeAdjByStart = 1 + 8 + 2 + 8 + 8 // 27B
	// SizeAdjByStartPrefix is a by-start key's (tag, node, type) prefix.
	SizeAdjByStartPrefix = 1 + 8 + 2
)

// PutUint64 writes v as big-endian at buf[off..off+8].
// Snowflake IDs are int64 but stored as uint64 for correct big-endian sort order.
func PutUint64(buf []byte, off int, v int64) {
	binary.BigEndian.PutUint64(buf[off:], uint64(v)) // #nosec G115 — intentional int64→uint64 for binary key encoding
}

// PutUint16 writes v as big-endian at buf[off..off+2].
func PutUint16(buf []byte, off int, v uint16) {
	binary.BigEndian.PutUint16(buf[off:], v)
}

// --- Entity keys ---

// NodeKey returns the 9-byte key for a node entity.
func NodeKey(id snowflake.ID) []byte {
	b := make([]byte, SizeNodeKey)
	b[0] = KeyNode
	PutUint64(b, 1, int64(id))
	return b
}

// RelKey returns the 9-byte key for a relationship entity.
func RelKey(id snowflake.ID) []byte {
	b := make([]byte, SizeRelKey)
	b[0] = KeyRel
	PutUint64(b, 1, int64(id))
	return b
}

// --- Label index keys ---

// LabelIndexKey returns the 11-byte key for a label→node index entry.
func LabelIndexKey(token uint16, nodeID snowflake.ID) []byte {
	b := make([]byte, SizeLabelIdx)
	b[0] = KeyLabel
	PutUint16(b, 1, token)
	PutUint64(b, 3, int64(nodeID))
	return b
}

// --- RelType index keys ---

// RelTypeIndexKey returns the 11-byte key for a relType→rel index entry.
func RelTypeIndexKey(token uint16, relID snowflake.ID) []byte {
	b := make([]byte, SizeRelTypeIdx)
	b[0] = KeyRelType
	PutUint16(b, 1, token)
	PutUint64(b, 3, int64(relID))
	return b
}

// --- Adjacency keys ---

// OutKey returns the 27-byte key for an outgoing adjacency entry.
func OutKey(startID snowflake.ID, relType uint16, endID snowflake.ID, relID snowflake.ID) []byte {
	b := make([]byte, SizeAdjacency)
	b[0] = KeyOut
	PutUint64(b, 1, int64(startID))
	PutUint16(b, 9, relType)
	PutUint64(b, 11, int64(endID))
	PutUint64(b, 19, int64(relID))
	return b
}

// InKey returns the 27-byte key for an incoming adjacency entry.
func InKey(endID snowflake.ID, relType uint16, startID snowflake.ID, relID snowflake.ID) []byte {
	b := make([]byte, SizeAdjacency)
	b[0] = KeyIn
	PutUint64(b, 1, int64(endID))
	PutUint16(b, 9, relType)
	PutUint64(b, 11, int64(startID))
	PutUint64(b, 19, int64(relID))
	return b
}

// --- Adjacency keys in the order of valid start ---

// AdjByStartPrefix returns the 11-byte (tag, node, type) prefix of node's
// by-start entries of one type, outgoing or incoming (capacity for the key).
func AdjByStartPrefix(incoming bool, node snowflake.ID, relType uint16) []byte {
	b := make([]byte, SizeAdjByStartPrefix, SizeAdjByStart)
	b[0] = KeyOutByStart
	if incoming {
		b[0] = KeyInByStart
	}
	PutUint64(b, 1, int64(node))
	PutUint16(b, 9, relType)
	return b
}

// AdjByStartKey returns the 27-byte by-start entry of relationship rel at
// node: the prefix, start order-preserving, then rel.
func AdjByStartKey(incoming bool, node snowflake.ID, relType uint16, start types.Instant, rel snowflake.ID) []byte {
	b := AdjByStartPrefix(incoming, node, relType)[:SizeAdjByStart]
	binary.BigEndian.PutUint64(b[11:], orderPreservingInt64Bits(int64(start)))
	PutUint64(b, 19, int64(rel))
	return b
}

// AdjByStartBound returns the first (hi false) or last (hi true) key a
// by-start entry starting at start can have under prefix.
func AdjByStartBound(prefix []byte, start types.Instant, hi bool) []byte {
	b := append(make([]byte, 0, SizeAdjByStart), prefix[:SizeAdjByStartPrefix]...)
	b = binary.BigEndian.AppendUint64(b, orderPreservingInt64Bits(int64(start)))
	if hi {
		return append(b, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff)
	}
	return append(b, 0, 0, 0, 0, 0, 0, 0, 0)
}

// AdjByStartOfKey returns the start of a by-start key (ParseRelIDFromAdjKey
// reads its relationship).
func AdjByStartOfKey(key []byte) types.Instant {
	return types.Instant(orderPreservingInt64Value(binary.BigEndian.Uint64(key[11:19])))
}

// IsAdjByStartKey reports whether key is a by-start entry.
func IsAdjByStartKey(key []byte) bool {
	return len(key) == SizeAdjByStart && (key[0] == KeyOutByStart || key[0] == KeyInByStart)
}

// --- History keys ---

// HistNodeKey returns the 17-byte key for a node history entry.
func HistNodeKey(nodeID snowflake.ID, version uint64) []byte {
	b := make([]byte, SizeHistKey)
	b[0] = KeyHistNode
	PutUint64(b, 1, int64(nodeID))
	binary.BigEndian.PutUint64(b[9:], version)
	return b
}

// HistRelKey returns the 17-byte key for a relationship history entry.
func HistRelKey(relID snowflake.ID, version uint64) []byte {
	b := make([]byte, SizeHistKey)
	b[0] = KeyHistRel
	PutUint64(b, 1, int64(relID))
	binary.BigEndian.PutUint64(b[9:], version)
	return b
}

// HistNodePrefix returns the 9-byte prefix for scanning all node version entries.
func HistNodePrefix(nodeID snowflake.ID) []byte {
	b := make([]byte, 1+8)
	b[0] = KeyHistNode
	PutUint64(b, 1, int64(nodeID))
	return b
}

// HistRelPrefix returns the 9-byte prefix for scanning all relationship version entries.
func HistRelPrefix(relID snowflake.ID) []byte {
	b := make([]byte, 1+8)
	b[0] = KeyHistRel
	PutUint64(b, 1, int64(relID))
	return b
}

// --- Change-log keys ---

// ChangeLogKey returns the 9-byte key for a change-log record at the given LSN.
// The LSN is the monotonic cluster commit sequence; big-endian encoding makes a
// prefix scan over KeyChangeLog yield records in ascending LSN (commit) order.
func ChangeLogKey(lsn uint64) []byte {
	b := make([]byte, SizeChangeLog)
	b[0] = KeyChangeLog
	binary.BigEndian.PutUint64(b[1:], lsn)
	return b
}

// ChangeLogPrefix returns the 1-byte prefix for scanning all change-log records.
func ChangeLogPrefix() []byte {
	return []byte{KeyChangeLog}
}

// ChangeLogLSNFromKey extracts the LSN from a change-log key. Returns
// (0, false) when the key is not a well-formed KeyChangeLog key — callers must
// check the bool before trusting the LSN.
func ChangeLogLSNFromKey(key []byte) (uint64, bool) {
	if len(key) != SizeChangeLog || key[0] != KeyChangeLog {
		return 0, false
	}
	return binary.BigEndian.Uint64(key[1:]), true
}

// --- Meta keys ---

// MetaKey returns a variable-length key for metadata entries.
func MetaKey(name string) []byte {
	b := make([]byte, 1+len(name))
	b[0] = KeyMeta
	copy(b[1:], name)
	return b
}

// PropIndexDefsKey is the Badger key for persisting property index definitions.
var PropIndexDefsKey = MetaKey("prop_indexes")

// RelPropIndexDefsKey is the Badger key for persisting relationship property
// index definitions (K3b). Only the definitions are persisted; the RAM value
// maps are rebuilt from current relationship state at open, mirroring the
// node property index's non-disk rebuild path.
var RelPropIndexDefsKey = MetaKey("rel_prop_indexes")

// TemporalIndexDefsKey is the Badger key for persisting temporal index label tokens.
var TemporalIndexDefsKey = MetaKey("temporal_index_defs")

// RelTypeTemporalIndexDefsKey is the Badger key for persisting the rel-type
// tokens that carry a relationship-type temporal interval index;
// the index data is rebuilt on open, as for TemporalIndexDefsKey.
var RelTypeTemporalIndexDefsKey = MetaKey("reltype_temporal_index_defs")

// HighFrequencyIndexDefsKey is the Badger key for persisting high-frequency temporal index definitions.
var HighFrequencyIndexDefsKey = MetaKey("high_frequency_index_defs")

// VectorIndexDefsKey is the Badger key for persisting vector index definitions.
var VectorIndexDefsKey = MetaKey("vector_index_defs")

// CompositeIndexDefsKey is the Badger key for persisting composite property
// index definitions (label token + declared ordered key list). Entries are
// always RAM-only and rebuilt from current node state on reopen — there is
// no on-disk composite-index keyspace equivalent to PropertyIndexOnDisk (v1
// scope; see docs/query-planners.md "Composite property indexes").
var CompositeIndexDefsKey = MetaKey("composite_index_defs")

// WireFormatVersionKey is the Badger key for the store-level on-disk format
// marker: a single big-endian uint16 holding the highest wire format version
// any row in this store may carry. Stamped at open when absent; a marker
// greater than CurrentWireFormatVersion makes open fail closed with
// store.ErrWireFormatVersionUnsupported. Absence means "pre-versioning
// store" and is equivalent to version 1.
var WireFormatVersionKey = MetaKey("wire_format_version")

// HistoryAnchorIntervalKey is the Badger key for the persisted anchor interval used
// by HistoryDeltaEncoding. The interval is baked into the on-disk delta layout, so a
// mismatch between the stored marker and the configured interval fails closed at open
// (a delta reconstructed against the wrong anchor is a silent misread).
var HistoryAnchorIntervalKey = MetaKey("history_anchor_interval")

// PropertyIndexOnDiskBuiltKey marks that the persisted 0x0A property-index
// keyspace has been backfilled from current node state at least once (a
// single byte, value irrelevant — presence is the signal). Absent means a
// fresh store, or an existing store having PropertyIndexOnDisk turned on for
// the first time: the open path must scan current node state for every
// existing property-index definition and write the corresponding disk rows
// before serving reads, exactly once (mirrors the wire_format_version marker
// pattern — stamped after a successful backfill so subsequent opens with the
// flag still on skip the rescan and trust the keyspace ongoing maintenance
// already kept in sync).
var PropertyIndexOnDiskBuiltKey = MetaKey("property_index_on_disk_built")

// PropertyIndexOnDiskDefBuiltPrefix starts the per-definition built markers
// of PropertyIndexOnDiskLabels (PROPDISKLABEL): one per property index whose
// label is listed, present while every open since its rebuild kept the
// definition on disk (a writable open that keeps it in RAM deletes it).
var PropertyIndexOnDiskDefBuiltPrefix = MetaKey("property_index_on_disk_def_built/")

// PropertyIndexOnDiskDefBuiltKey is the built marker of the property index on
// (labelToken, propertyKey): the prefix, the token big-endian, the key.
func PropertyIndexOnDiskDefBuiltKey(labelToken uint16, propertyKey string) []byte {
	b := make([]byte, 0, len(PropertyIndexOnDiskDefBuiltPrefix)+2+len(propertyKey))
	b = append(b, PropertyIndexOnDiskDefBuiltPrefix...)
	b = binary.BigEndian.AppendUint16(b, labelToken)
	return append(b, propertyKey...)
}

// PropertyIndexValidEndBuiltPrefix starts the valid-end built markers
// (VALIDENDPRUNE): one per on-disk property index listed in
// PropertyIndexValidEnd whose entries' bounds are trusted, present while every
// writable open since kept it listed (one that does not deletes it).
var PropertyIndexValidEndBuiltPrefix = MetaKey("property_index_valid_end_built/")

// PropertyIndexValidEndBuiltKey is the valid-end built marker of the property
// index on (labelToken, propertyKey): the prefix, the token big-endian, the key.
func PropertyIndexValidEndBuiltKey(labelToken uint16, propertyKey string) []byte {
	b := make([]byte, 0, len(PropertyIndexValidEndBuiltPrefix)+2+len(propertyKey))
	b = append(b, PropertyIndexValidEndBuiltPrefix...)
	b = binary.BigEndian.AppendUint16(b, labelToken)
	return append(b, propertyKey...)
}

// EncodeValidEndBound is a 0x0A entry's value carrying bound, an upper bound on
// its node's effective valid end (store.ValidEndOpen, store.ValidEndNone
// included): eight bytes, big-endian. An empty value is no bound.
func EncodeValidEndBound(bound types.Instant) []byte {
	return binary.BigEndian.AppendUint64(make([]byte, 0, 8), uint64(bound)) // #nosec G115 -- the instant's bits
}

// DecodeValidEndBound reads an entry value EncodeValidEndBound wrote; ok is
// false for any other length (no bound).
func DecodeValidEndBound(v []byte) (bound types.Instant, ok bool) {
	if len(v) != 8 {
		return 0, false
	}
	return types.Instant(binary.BigEndian.Uint64(v)), true // #nosec G115 -- the instant's bits
}

// TemporalIndexOnDiskBuiltKey marks that the persisted 0x0B temporal-index
// raw-entry keyspace has been backfilled from current node state at least
// once (a single byte, value irrelevant — presence is the signal). Absent
// means a fresh store, or an existing store having TemporalIndexOnDisk
// turned on for the first time: the open path must fall back to the
// (slower) full-node-fetch rebuild for every existing temporal index
// definition, collecting the corresponding 0x0B rows as it goes, and commit
// them plus this marker in one WriteBatch — mirroring the
// PropertyIndexOnDiskBuiltKey pattern exactly. Subsequent opens with the
// flag still on trust the keyspace (kept in sync by ongoing write-path
// maintenance) and stream straight from it instead.
//
// The name carries the start rule the rows were keyed with: v2 = the TxFrom start
// (an untimed row starts at its TxFrom). A keyspace built under the
// older marker (TemporalIndexOnDiskBuiltV1Key) keys an untimed row by its mint
// instant, an envelope start that can lie after the row's start (a TxFrom
// backfill), which would prune a valid node; the open rebuilds it.
var TemporalIndexOnDiskBuiltKey = MetaKey("temporal_index_on_disk_built_v2")

// TemporalIndexOnDiskBuiltV1Key is the marker of a keyspace keyed by the mint
// start (before v4.54.0). The rebuild deletes it, so an older release that
// opens the store afterwards rebuilds its own keyspace instead of trusting rows
// keyed by the TxFrom start.
var TemporalIndexOnDiskBuiltV1Key = MetaKey("temporal_index_on_disk_built")

// AdjacencyByValidStartKey marks a store that keeps its live relationships'
// legs in the order of their valid start (KeyOutByStart, KeyInByStart) since
// it was created: present, every relationship row has its two entries.
var AdjacencyByValidStartKey = MetaKey("adjacency_by_valid_start")

// LastLSNKey is the Badger key for the durable change-log watermark: a single
// big-endian uint64 holding the highest LSN committed to the change-log. It is
// written in the SAME WriteBatch as the change-log records it covers, so after
// a crash the marker and the maximum KeyChangeLog key are always consistent.
// Absent (or zero) means an empty change-log; the LSN allocator seeds from 0.
var LastLSNKey = MetaKey("last_lsn")

// ChangeLogFloorKey holds the highest change-log LSN a consumer dropped, a
// big-endian uint64: the log holds no record a read may return at or below it.
var ChangeLogFloorKey = MetaKey("changelog_floor")

// ChangeLogInMemoryKey marks a store whose open held change-log records in
// memory; a clean close deletes it, so an open that finds it raises the floor.
var ChangeLogInMemoryKey = MetaKey("changelog_in_memory")

// FlushStageMarkerKey marks a committed staged flush: 8B staging sequence +
// 8B entry count. Present only between a staged flush's commit and its apply.
var FlushStageMarkerKey = MetaKey("flush_stage")

// --- Parser functions ---

// ParseIDFromKey extracts the 8-byte big-endian snowflake.ID at the given offset.
// The uint64→int64 cast reverses the encoding in PutUint64.
func ParseIDFromKey(key []byte, offset int) snowflake.ID {
	return snowflake.ID(binary.BigEndian.Uint64(key[offset:])) // #nosec G115 — inverse of PutUint64
}

// ExAdjKey returns the 18-byte ex-adjacency key: relID named
// nodeID as its start (incoming=false) or end (incoming=true) in a row the
// live adjacency (KeyOut / KeyIn) no longer holds — a deleted relationship,
// or an earlier life of one re-imported with other endpoints.
func ExAdjKey(nodeID snowflake.ID, incoming bool, relID snowflake.ID) []byte {
	b := ExAdjPrefix(nodeID, incoming)
	b = b[:SizeExAdj]
	PutUint64(b, 10, int64(relID))
	return b
}

// ExAdjPrefix returns the 10-byte prefix of nodeID's ex-adjacency in one
// direction (capacity for the full key).
func ExAdjPrefix(nodeID snowflake.ID, incoming bool) []byte {
	b := make([]byte, 10, SizeExAdj)
	b[0] = KeyExAdj
	PutUint64(b, 1, int64(nodeID))
	if incoming {
		b[9] = 1
	}
	return b
}

// ParseRelIDFromAdjKey extracts the relationship ID from the last 8 bytes of
// a 27-byte adjacency key (OutKey, InKey or AdjByStartKey).
func ParseRelIDFromAdjKey(key []byte) snowflake.ID {
	return snowflake.ID(binary.BigEndian.Uint64(key[19:])) // #nosec G115 — inverse of PutUint64
}
