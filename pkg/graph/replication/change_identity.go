package replication

import (
	"errors"
	"fmt"
	"math"

	snowflake "github.com/bds421/rho-snowflake-2026"
	storeutil "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/storeutil"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// EntityKind identifies whether a change-log record concerns a node or a
// relationship. It is the discriminator an out-of-tree CDC consumer switches on
// after DecodeChangeIdentity — enough, with the ID, to translate a record into a
// foreign sink's mutation (re-read current state for a put, DETACH DELETE for a
// delete).
type EntityKind uint8

const (
	// EntityKindUnknown is the zero value — returned only alongside a non-nil
	// error (an unrecognized tag or a record that names no single entity).
	EntityKindUnknown EntityKind = iota
	// EntityKindNode marks a record about a node.
	EntityKindNode
	// EntityKindRelationship marks a record about a relationship.
	EntityKindRelationship
)

// String renders the kind for diagnostics.
func (k EntityKind) String() string {
	switch k {
	case EntityKindNode:
		return "Node"
	case EntityKindRelationship:
		return "Relationship"
	default:
		return "Unknown"
	}
}

// ErrNoEntityIdentity is returned by DecodeChangeIdentity for a well-formed
// record tag that does not name a single entity — the store-global control
// records ChangeMeta (a mirrored MetaSet key/value) and ChangeClear (a full
// store clear). A CDC consumer handles these out of band, not as an entity
// mutation.
var ErrNoEntityIdentity = errors.New("replication: change record names no single entity")

// ChangeOp is the mutation KIND a change-log record describes, normalized for an
// out-of-tree CDC sink that needs to route a record to an upsert vs a delete
// WITHOUT decoding the msgpack payload — the op is a pure function of the record
// tag. Pair it with DecodeChangeIdentity (which yields the entity kind + ID) to
// build the sink's mutation: ChangeOpUpsert → re-read current state and upsert,
// ChangeOpDelete → DETACH DELETE by ID. History ops let a full-history mirror
// distinguish an appended version from a trim; a current-state-only mirror
// typically ignores both.
type ChangeOp uint8

const (
	// ChangeOpUnknown is the zero value — returned only alongside a non-nil
	// error (a control record with no entity op, or an unrecognized tag).
	ChangeOpUnknown ChangeOp = iota
	// ChangeOpUpsert marks a put: the record carries the entity's new CURRENT
	// state (a create or an in-place/replace update). A mirror upserts.
	ChangeOpUpsert
	// ChangeOpDelete marks a delete (with tombstone). A mirror removes the entity.
	ChangeOpDelete
	// ChangeOpHistoryVersion marks a historical version row being appended.
	ChangeOpHistoryVersion
	// ChangeOpHistoryTruncate marks history rows being trimmed.
	ChangeOpHistoryTruncate
)

// String renders the op for diagnostics.
func (o ChangeOp) String() string {
	switch o {
	case ChangeOpUpsert:
		return "Upsert"
	case ChangeOpDelete:
		return "Delete"
	case ChangeOpHistoryVersion:
		return "HistoryVersion"
	case ChangeOpHistoryTruncate:
		return "HistoryTruncate"
	default:
		return "Unknown"
	}
}

// ChangeOpOf classifies a change-log record into its normalized ChangeOp from the
// record TAG ALONE — it does NOT decode the payload, so it never fails on a
// corrupt body and is safe to call on every record to route it before deciding
// whether the ID (via DecodeChangeIdentity) is even needed. The two store-global
// control tags (ChangeMeta, ChangeClear) return (ChangeOpUnknown,
// ErrNoEntityIdentity); an unrecognized tag returns store.ErrCorruptWire. This is
// the discriminant that, with DecodeChangeIdentity's (kind, ID), gives a CDC
// consumer the full (kind, ID, op) it needs for a durable mirror.
func ChangeOpOf(rec store.ChangeRecord) (ChangeOp, error) {
	switch rec.Tag {
	case store.ChangeNodePut, store.ChangeRelPut, store.ChangeForeignIncoming:
		return ChangeOpUpsert, nil
	case store.ChangeNodeDelete, store.ChangeRelDelete, store.ChangeForeignIncomingDelete:
		return ChangeOpDelete, nil
	case store.ChangeNodeHistoryVersion, store.ChangeRelHistoryVersion:
		return ChangeOpHistoryVersion, nil
	case store.ChangeNodeHistoryTruncate, store.ChangeRelHistoryTruncate:
		return ChangeOpHistoryTruncate, nil
	case store.ChangeMeta, store.ChangeClear, store.ChangeRangePurge, store.ChangeRelRangePurge:
		return ChangeOpUnknown, ErrNoEntityIdentity
	default:
		return ChangeOpUnknown, fmt.Errorf("%w: unknown change-log tag %d", store.ErrCorruptWire, byte(rec.Tag))
	}
}

// DecodeChangeIdentity extracts the entity KIND and Snowflake ID a change-log
// record concerns, WITHOUT the caller needing the internal wire codec (the
// msgpack NodeWire/RelWire bodies live in an internal package). It is the bridge
// that lets an out-of-tree, durable CDC mirror (e.g. a Memgraph/Neo4j sink
// riding g.Replication().Watch) translate a store.ChangeRecord into its own
// mutation: identity + kind is enough — re-read current state for a put,
// DETACH DELETE for a delete.
//
// It covers every record tag that names ONE entity: the put, delete, and
// history-version/-truncate tags. The two store-global control tags (ChangeMeta,
// ChangeClear) return (EntityKindUnknown, 0, ErrNoEntityIdentity). A corrupt or
// hostile payload fails closed with store.ErrCorruptWire (every decode routes
// through storeutil.SafeUnmarshal — never a raw panic at the trust boundary).
// An unrecognized tag returns store.ErrCorruptWire.
func DecodeChangeIdentity(rec store.ChangeRecord) (EntityKind, snowflake.ID, error) {
	kind, id, _, err := decodeChangeIdentity(rec)
	return kind, id, err
}

// ChangeIdentity returns the entity kind, the Snowflake ID and, for a
// relationship, the type name a change-log record concerns, from one decode of
// the record. Use it to learn a relationship's type from the record with the
// graph in hand; DecodeChangeIdentity gives kind and ID without a graph. The
// type is the name Rels().Type gives, resolved from the record's type token in
// this graph's registry; a record from another graph's feed resolves against
// this one.
//
// What each tag gives:
//   - ChangeNodePut, ChangeNodeDelete, ChangeNodeHistoryVersion,
//     ChangeNodeHistoryTruncate: the node's kind and ID, no type.
//   - ChangeRelPut (a create, a replace or an in-place update),
//     ChangeRelHistoryVersion and ChangeForeignIncoming: the relationship's
//     kind, ID and type.
//   - ChangeRelDelete: kind and ID; the type only when the record carries the
//     deleted version (a delete with history), else "".
//   - ChangeRelHistoryTruncate and ChangeForeignIncomingDelete: kind and ID, no type.
//   - ChangeMeta, ChangeClear, ChangeRangePurge, ChangeRelRangePurge:
//     ErrNoEntityIdentity.
//
// A corrupt payload, an unknown tag or a relationship type token this graph's
// registry does not hold fails with store.ErrCorruptWire; a closed graph fails
// with its closed error.
func (a *API) ChangeIdentity(rec store.ChangeRecord) (EntityKind, snowflake.ID, string, error) {
	ops, err := a.ready()
	if err != nil {
		return EntityKindUnknown, 0, "", err
	}
	kind, id, token, err := decodeChangeIdentity(rec)
	if err != nil || token == noType {
		return kind, id, "", err
	}
	typ, err := relTypeName(ops, id, token)
	if err != nil {
		return EntityKindUnknown, 0, "", err
	}
	return kind, id, typ, nil
}

// relTypeName resolves relationship id's type token in the graph's registry.
func relTypeName(ops Ops, id snowflake.ID, token int) (string, error) {
	if token <= 0 || token > math.MaxUint16 {
		return "", fmt.Errorf("%w: relationship %d has type token %d", store.ErrCorruptWire, id, token)
	}
	return ops.RelTypeName(uint16(token))
}

// ChangeRelationship returns the ID, the type name and the relationship a
// relationship put record holds (ChangeRelPut: a create, a replace or an
// in-place update; ChangeForeignIncoming), from one decode of the record. For
// a ChangeRelPut the relationship is the row the write stored, built as a
// fetch builds it: a Rels().Get right after the write gives the same ends,
// type, valid interval, properties, version and transaction stamps; a later
// write to it is not in it. A ChangeForeignIncoming record holds the stub the
// sharded store keeps on the end node's shard for a relationship whose own
// shard is another, as that shard stored it. want, given the type name, says whether the row is built; nil builds
// every row. Without the row nothing beyond ChangeIdentity's decode is spent.
//
// Any other record holds no relationship's current row and gives (0, "", nil,
// nil): a delete or a retract, a history row, a node or a control record.
// Errors as ChangeIdentity.
func (a *API) ChangeRelationship(rec store.ChangeRecord, want func(typ string) bool) (types.RelID, string, *types.Relationship, error) {
	ops, err := a.ready()
	if err != nil {
		return 0, "", nil, err
	}
	if rec.Tag != store.ChangeRelPut && rec.Tag != store.ChangeForeignIncoming {
		return 0, "", nil, nil
	}
	b, err := storeutil.DecodeRelPut(rec.Payload)
	if err != nil {
		return 0, "", nil, err
	}
	id := snowflake.ID(b.Wire.ID)
	typ, err := relTypeName(ops, id, b.Wire.RelType)
	if err != nil {
		return 0, "", nil, err
	}
	if want != nil && !want(typ) {
		return types.RelID(id), typ, nil, nil
	}
	r, err := storeutil.WireToRelChecked(b.Wire)
	if err != nil {
		return 0, "", nil, fmt.Errorf("%w: relationship %d: %w", store.ErrCorruptWire, id, err)
	}
	return types.RelID(id), typ, r, nil
}

// noType is decodeChangeIdentity's token for a record that carries no relationship type.
const noType = -1

// decodeChangeIdentity decodes rec's kind, ID and the relationship type token
// as the record holds it (noType when it carries none).
func decodeChangeIdentity(rec store.ChangeRecord) (EntityKind, snowflake.ID, int, error) {
	switch rec.Tag {
	case store.ChangeNodePut:
		b, err := storeutil.DecodeNodePut(rec.Payload)
		if err != nil {
			return EntityKindUnknown, 0, noType, err
		}
		return EntityKindNode, snowflake.ID(b.Wire.ID), noType, nil
	case store.ChangeRelPut, store.ChangeForeignIncoming:
		b, err := storeutil.DecodeRelPut(rec.Payload)
		if err != nil {
			return EntityKindUnknown, 0, noType, err
		}
		return EntityKindRelationship, snowflake.ID(b.Wire.ID), b.Wire.RelType, nil
	case store.ChangeNodeDelete:
		b, err := storeutil.DecodeNodeDelete(rec.Payload)
		if err != nil {
			return EntityKindUnknown, 0, noType, err
		}
		return EntityKindNode, snowflake.ID(b.ID), noType, nil
	case store.ChangeRelDelete:
		b, err := storeutil.DecodeRelDelete(rec.Payload)
		if err != nil {
			return EntityKindUnknown, 0, noType, err
		}
		if b.Tombstone == nil {
			return EntityKindRelationship, snowflake.ID(b.ID), noType, nil
		}
		return EntityKindRelationship, snowflake.ID(b.ID), b.Tombstone.RelType, nil
	case store.ChangeNodeHistoryVersion:
		b, err := storeutil.DecodeHistoryVersionNode(rec.Payload)
		if err != nil {
			return EntityKindUnknown, 0, noType, err
		}
		return EntityKindNode, snowflake.ID(b.Wire.ID), noType, nil
	case store.ChangeRelHistoryVersion:
		b, err := storeutil.DecodeHistoryVersionRel(rec.Payload)
		if err != nil {
			return EntityKindUnknown, 0, noType, err
		}
		return EntityKindRelationship, snowflake.ID(b.Wire.ID), b.Wire.RelType, nil
	case store.ChangeNodeHistoryTruncate, store.ChangeRelHistoryTruncate:
		b, err := storeutil.DecodeHistoryTruncate(rec.Payload)
		if err != nil {
			return EntityKindUnknown, 0, noType, err
		}
		if rec.Tag == store.ChangeNodeHistoryTruncate {
			return EntityKindNode, snowflake.ID(b.ID), noType, nil
		}
		return EntityKindRelationship, snowflake.ID(b.ID), noType, nil
	case store.ChangeForeignIncomingDelete:
		b, err := storeutil.DecodeForeignIncomingDelete(rec.Payload)
		if err != nil {
			return EntityKindUnknown, 0, noType, err
		}
		return EntityKindRelationship, snowflake.ID(b.RelID), noType, nil
	case store.ChangeRangePurge, store.ChangeRelRangePurge, store.ChangeMeta, store.ChangeClear:
		return EntityKindUnknown, 0, noType, ErrNoEntityIdentity
	default:
		return EntityKindUnknown, 0, noType, fmt.Errorf("%w: unknown change-log tag %d", store.ErrCorruptWire, byte(rec.Tag))
	}
}
