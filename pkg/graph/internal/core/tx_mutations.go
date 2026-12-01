package core

import (
	"context"
	"errors"
	"fmt"

	snowflake "github.com/bds421/rho-snowflake-2026"
	eventspkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/events"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// =============================================================================
// Tx — Add (Create / Import)
// =============================================================================

// AddNode creates a new node within the transaction.
// The node ID is tracked for rollback. Delegates to Graph.Nodes.Add.
//
// Holds tx.mu for the whole call: the done check, the mutation,
// the event buffer append, and the rollback-log append are one critical
// section so concurrent goroutines using the same *GraphTx serialize
// instead of racing Commit/Rollback against an in-flight method.
func (tx *GraphTx) AddNode(labels []string, props map[string]any) (*types.Node, error) {
	if err := tx.lockActiveCoreWrite(); err != nil {
		return nil, err
	}
	defer tx.unlockActiveCoreWrite()

	n, err := tx.g.addNodeInternal(context.Background(), labels, props)
	tx.noteNodeCreateResultLocked(n)
	if err != nil {
		return n, err
	}

	return n, nil
}

// AddRelationship creates a new relationship within the transaction.
// The relationship ID is tracked for rollback. Delegates to Graph.Rels.Add.
// Holds tx.mu for the whole call — see AddNode.
func (tx *GraphTx) AddRelationship(typeName string, startNode, endNode *types.Node, props map[string]any) (*types.Relationship, error) {
	if err := tx.lockActiveCoreWrite(); err != nil {
		return nil, err
	}
	defer tx.unlockActiveCoreWrite()

	r, err := tx.g.addRelationshipInternal(context.Background(), typeName, startNode, endNode, props)
	tx.noteRelCreateResultLocked(r)
	if err != nil {
		return r, err
	}

	return r, nil
}

// AddRelationshipByID creates a relationship using endpoint snowflake IDs within the transaction.
// The relationship ID is tracked for rollback. Delegates to Graph.addRelationshipByIDInternal.
// Holds tx.mu for the whole call — see AddNode.
func (tx *GraphTx) AddRelationshipByID(typeName string, startID, endID types.NodeID, props map[string]any) (*types.Relationship, error) {
	if err := tx.lockActiveCoreWrite(); err != nil {
		return nil, err
	}
	defer tx.unlockActiveCoreWrite()

	r, err := tx.g.addRelationshipByIDInternal(context.Background(), typeName, startID, endID, props, placeAtValid)
	tx.noteRelCreateResultLocked(r)
	if err != nil {
		return r, err
	}

	return r, nil
}

// AddRelationshipByIDIfAbsent atomically checks for an existing relationship of the same
// type between the same endpoints and creates one only if absent. Returns (rel, created, err)
// where created=true if a new relationship was created.
// The relationship ID is tracked for rollback only if created.
// Holds tx.mu for the whole call — see AddNode.
func (tx *GraphTx) AddRelationshipByIDIfAbsent(typeName string, startID, endID types.NodeID, props map[string]any) (*types.Relationship, bool, error) {
	if err := tx.lockActiveCoreWrite(); err != nil {
		return nil, false, err
	}
	defer tx.unlockActiveCoreWrite()

	r, created, err := tx.g.addRelationshipByIDIfAbsentInternal(context.Background(), typeName, startID, endID, props)
	if created && r != nil {
		tx.noteRelCreateResultLocked(r)
	}
	if err != nil {
		return r, created, err
	}

	return r, created, nil
}

// ImportNodeWithID creates a node with a caller-specified snowflake ID within the transaction.
// The node ID is tracked for rollback. Delegates to Graph.Nodes.Import.
// Holds tx.mu for the whole call — see AddNode.
func (tx *GraphTx) ImportNodeWithID(ctx context.Context, id types.NodeID, labels []string, props map[string]any) (*types.Node, error) {
	if err := tx.lockActiveCoreWriteContext(ctx); err != nil {
		return nil, err
	}
	defer tx.unlockActiveCoreWrite()
	if _, deletedInTx := tx.deletedNodeSet[id.SnowflakeID()]; deletedInTx {
		if err := tx.materializeDeletedNodeHistoryLocked(id); err != nil {
			return nil, err
		}
	}

	n, err := tx.g.importNodeWithIDInternal(ctx, id, labels, props)
	tx.noteNodeCreateResultLocked(n)
	if err != nil {
		return n, err
	}

	return n, nil
}

// ImportRelationshipWithID creates a relationship with a caller-specified snowflake ID within the transaction.
// The relationship ID is tracked for rollback. Delegates to Graph.Rels.Import.
// Holds tx.mu for the whole call — see AddNode.
func (tx *GraphTx) ImportRelationshipWithID(ctx context.Context, id types.RelID, typeName string, startNode, endNode *types.Node, props map[string]any) (*types.Relationship, error) {
	if err := tx.lockActiveCoreWriteContext(ctx); err != nil {
		return nil, err
	}
	defer tx.unlockActiveCoreWrite()
	if _, deletedInTx := tx.deletedRelSet[id.SnowflakeID()]; deletedInTx {
		if err := tx.materializeDeletedRelHistoryLocked(id); err != nil {
			return nil, err
		}
	}

	r, err := tx.g.importRelWithIDInternal(ctx, id, typeName, startNode, endNode, props)
	tx.noteRelCreateResultLocked(r)
	if err != nil {
		return r, err
	}

	return r, nil
}

func (tx *GraphTx) noteNodeCreateResultLocked(n *types.Node) {
	if n == nil {
		return
	}
	tx.g.publishEventNow(eventspkg.EventNodeCreate, types.EntityID(n.ID()), eventspkg.PriorityHigh)
	tx.trackCreatedNodeLocked(n.ID().SnowflakeID(), n.Version())
}

func (tx *GraphTx) noteRelCreateResultLocked(r *types.Relationship) {
	if r == nil {
		return
	}
	tx.g.publishEventNow(eventspkg.EventRelCreate, types.EntityID(r.ID()), eventspkg.PriorityHigh)
	tx.trackCreatedRelLocked(r.ID().SnowflakeID(), r.Version())
}

// =============================================================================
// Tx — Update
// =============================================================================

// UpdateNode applies property updates to a node within the transaction.
// Snapshots the pre-mutation state on first mutation (for rollback).
// Delegates the actual update to Graph.Nodes.Update.
// Holds tx.mu for the whole call — see AddNode.
func (tx *GraphTx) UpdateNode(id types.NodeID, updates map[string]any) (*types.Node, error) {
	return tx.updateNodeAt(id, updates, 0)
}

// updateNodeAt is UpdateNode with a caller transaction instant at (0 = the
// clock; see UpdateNodeWithTx). With at != 0 an empty map is refused after
// the existence check and the read-only no-op shortcut is skipped, so the
// kernel decides (order rule, no-op refusal) under the entity lock.
func (tx *GraphTx) updateNodeAt(id types.NodeID, updates map[string]any, at types.Instant) (*types.Node, error) {
	if err := tx.lockActiveCoreWrite(); err != nil {
		return nil, err
	}
	defer tx.unlockActiveCoreWrite()

	if err := storepkg.ValidateNodeID(id); err != nil {
		return nil, err
	}
	if len(updates) == 0 && at != 0 {
		if _, err := tx.g.getCurrentNode(id); err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("%w: an update at t %d with no changes records nothing", ErrTxOrder, at)
	}
	if len(updates) == 0 {
		// Empty-update no-op. Read directly from the store rather than via
		// the exported wrapper: the tx already holds c.mu.Lock(), and any
		// future addition of c.mu.RLock() to NodeOps.Get would
		// deadlock the tx. The tx convention is: never call exported
		// methods, always reach the store via *Internal helpers or
		// tx.g.store directly.
		n, err := tx.g.getCurrentNode(id)
		if err == nil {
			tx.g.opNodeReads.Add(1)
		}
		return n, err
	}

	prov, tmp, preparedUpdates, err := tx.g.prepareUpdateProperties(updates, "update node")
	if err != nil {
		return nil, err
	}
	tmp.txAt = at
	if at != 0 {
		// Refuse before the snapshot: a refused caller-instant
		// update writes nothing, so it must not leave a snapshot whose
		// rollback rewrites the entity's history. The tx holds c.mu
		// exclusively; the seam re-checks under the entity lock.
		current, err := tx.g.getCurrentNode(id)
		if err != nil {
			return nil, err
		}
		if err := tx.g.checkNodeCallerUpdate(id, current, prov, tmp, preparedUpdates); err != nil {
			return nil, err
		}
	}
	// Under UntimedWholeAxis the current row is one segment of several: the
	// seam decides the no-op over every segment (wholeAxisUpdateNode).
	if at == 0 && preparedUpdateCanBeReadOnlyNoOp(prov, tmp) && !wholeAxisUntimedUpdate(tx.g, tmp) {
		current, err := tx.g.getCurrentNode(id)
		if err != nil {
			return nil, err
		}
		if !nodePropertyUpdatesMutate(current, preparedUpdates) {
			tx.g.opNodeReads.Add(1)
			return current, nil
		}
		if err := tx.snapshotCurrentNodeLocked(current); err != nil {
			return nil, err
		}
	} else {
		if err := tx.snapshotNodeLocked(id.SnowflakeID()); err != nil {
			return nil, err
		}
	}

	n, mutated, err := tx.g.updateNodePreparedInternal(context.Background(), id, prov, tmp, preparedUpdates)
	if err == nil && mutated {
		tx.g.publishEventNow(eventspkg.EventNodeUpdate, types.EntityID(id), eventspkg.PriorityNormal)
	}
	return n, err
}

// UpdateRelationship applies property updates to a relationship within the transaction.
// Snapshots the pre-mutation state on first mutation (for rollback).
// Delegates the actual update to Graph.Rels.Update.
// Holds tx.mu for the whole call — see AddNode.
func (tx *GraphTx) UpdateRelationship(id types.RelID, updates map[string]any) (*types.Relationship, error) {
	if err := tx.lockActiveCoreWrite(); err != nil {
		return nil, err
	}
	defer tx.unlockActiveCoreWrite()

	if err := storepkg.ValidateRelID(id); err != nil {
		return nil, err
	}
	if len(updates) == 0 {
		// Empty-update no-op. See UpdateNode for why this avoids the
		// exported wrapper.
		r, err := tx.g.getCurrentRelationship(id)
		if err == nil {
			tx.g.opRelReads.Add(1)
		}
		return r, err
	}

	prov, tmp, preparedUpdates, err := tx.g.prepareUpdateProperties(updates, "update relationship")
	if err != nil {
		return nil, err
	}
	if preparedUpdateCanBeReadOnlyNoOp(prov, tmp) && !wholeAxisUntimedUpdate(tx.g, tmp) {
		current, err := tx.g.getCurrentRelationship(id)
		if err != nil {
			return nil, err
		}
		if !relPropertyUpdatesMutate(current, preparedUpdates) {
			tx.g.opRelReads.Add(1)
			return current, nil
		}
		if err := tx.snapshotCurrentRelLocked(current); err != nil {
			return nil, err
		}
	} else {
		if err := tx.snapshotRelLocked(id.SnowflakeID()); err != nil {
			return nil, err
		}
	}

	r, mutated, err := tx.g.updateRelationshipPreparedInternal(context.Background(), id, prov, tmp, preparedUpdates)
	if err == nil && mutated {
		tx.g.publishEventNow(eventspkg.EventRelUpdate, types.EntityID(id), eventspkg.PriorityNormal)
	}
	return r, err
}

// SetNodeVersionInterval runs the full cascade timeline edit inside the
// transaction. The cascade appends rows under the entity lock; the tx snapshot
// captures the current row and its history before the first write, so
// Rollback removes the appended rows and restores the current slot.
func (tx *GraphTx) SetNodeVersionInterval(id types.NodeID, validFrom, validTo types.Instant, props map[string]any) (*types.Node, error) {
	if err := tx.lockActiveCoreWrite(); err != nil {
		return nil, err
	}
	defer tx.unlockActiveCoreWrite()
	return tx.setNodeVersionIntervalLocked(id, validFrom, validTo, props, 0)
}

// setNodeVersionIntervalLocked is the body of SetNodeVersionInterval and
// SetNodeVersionIntervalWithTx (at = 0: the clock; else the gated caller
// instant). The caller holds the active-core write lock.
func (tx *GraphTx) setNodeVersionIntervalLocked(id types.NodeID, validFrom, validTo types.Instant, props map[string]any, at types.Instant) (*types.Node, error) {
	if err := storepkg.ValidateNodeID(id); err != nil {
		return nil, err
	}
	if err := tx.snapshotNodeLocked(id.SnowflakeID()); err != nil {
		if errors.Is(err, storepkg.ErrNodeNotFound) {
			return nil, tx.g.cascadeMissingNodeErr(id)
		}
		return nil, err
	}

	n, err := tx.g.cascadeNodeVersionInterval(context.Background(), id, validFrom, validTo, props, at)
	if err == nil && n != nil {
		tx.g.publishEventNow(eventspkg.EventNodeUpdate, types.EntityID(id), eventspkg.PriorityNormal)
	}
	return n, err
}

// SetRelVersionInterval is the relationship counterpart of SetNodeVersionInterval.
func (tx *GraphTx) SetRelVersionInterval(id types.RelID, validFrom, validTo types.Instant, props map[string]any) (*types.Relationship, error) {
	if err := tx.lockActiveCoreWrite(); err != nil {
		return nil, err
	}
	defer tx.unlockActiveCoreWrite()
	return tx.setRelVersionIntervalLocked(id, validFrom, validTo, props, 0)
}

// setRelVersionIntervalLocked mirrors setNodeVersionIntervalLocked.
func (tx *GraphTx) setRelVersionIntervalLocked(id types.RelID, validFrom, validTo types.Instant, props map[string]any, at types.Instant) (*types.Relationship, error) {
	if err := storepkg.ValidateRelID(id); err != nil {
		return nil, err
	}
	if err := tx.snapshotRelLocked(id.SnowflakeID()); err != nil {
		if errors.Is(err, storepkg.ErrRelNotFound) {
			return nil, tx.g.cascadeMissingRelErr(id)
		}
		return nil, err
	}

	r, err := tx.g.cascadeRelVersionInterval(context.Background(), id, validFrom, validTo, props, at)
	if err == nil && r != nil {
		tx.g.publishEventNow(eventspkg.EventRelUpdate, types.EntityID(id), eventspkg.PriorityNormal)
	}
	return r, err
}

// SetNodeProperty sets a single property on a node within the transaction.
func (tx *GraphTx) SetNodeProperty(id types.NodeID, key string, value any) error {
	_, err := tx.UpdateNode(id, map[string]any{key: value})
	return err
}

// DeleteNodeProperty removes a single property from a node within the transaction.
func (tx *GraphTx) DeleteNodeProperty(id types.NodeID, key string) error {
	_, err := tx.UpdateNode(id, map[string]any{key: nil})
	return err
}

// SetRelationshipProperty sets a single property on a relationship within the transaction.
func (tx *GraphTx) SetRelationshipProperty(id types.RelID, key string, value any) error {
	_, err := tx.UpdateRelationship(id, map[string]any{key: value})
	return err
}

// DeleteRelationshipProperty removes a single property from a relationship within the transaction.
func (tx *GraphTx) DeleteRelationshipProperty(id types.RelID, key string) error {
	_, err := tx.UpdateRelationship(id, map[string]any{key: nil})
	return err
}

// =============================================================================
// Tx — Delete
// =============================================================================

// DeleteNode removes a node and all connected relationships within the transaction.
// Snapshots the node and all cascade-deleted relationships for rollback.
// Delegates the actual deletion to Graph.Nodes.Delete.
// Holds tx.mu for the whole call — see AddNode.
func (tx *GraphTx) DeleteNode(id types.NodeID) error {
	return tx.deleteNodeAt(id, tombstoneSpec{})
}

// deleteNodeAt is DeleteNode with a tombstone spec: a caller transaction
// instant (0 = the clock; see DeleteNodeWithTx) and the retraction marker
// (RetractNode, RetractNodeWithTx).
func (tx *GraphTx) deleteNodeAt(id types.NodeID, spec tombstoneSpec) error {
	if err := tx.lockActiveCoreWrite(); err != nil {
		return err
	}
	defer tx.unlockActiveCoreWrite()
	if err := storepkg.ValidateNodeID(id); err != nil {
		return err
	}

	// Snapshot the node before deletion.
	node, err := tx.g.getCurrentNode(id)
	if err != nil {
		if spec.retract {
			return tx.g.retractMissingNodeErr(id, err)
		}
		return err
	}
	nodeSnap, err := tx.deletedNodeHistorySnapshot(id, node)
	if err != nil {
		return err
	}
	nodeSnap.node = node.DeepCopy()

	// Snapshot all connected relationships before cascade deletion.
	outRels, err := tx.g.store.OutgoingRelationships(id, 0)
	if err != nil {
		return err
	}
	inRels, err := tx.g.store.IncomingRelationships(id, 0)
	if err != nil {
		return err
	}
	if !tx.g.storeRowsTrust {
		if err := tx.g.validateOutgoingRelationshipRows(id, 0, outRels); err != nil {
			return err
		}
		if err := tx.g.validateIncomingRelationshipRows(id, 0, inRels); err != nil {
			return err
		}
	}

	// Deduplicate self-loop rels and deep copy all.
	seen := make(map[snowflake.ID]bool)
	var relCopies []deletedRelSnapshot
	allRels := make([]*types.Relationship, 0, len(outRels)+len(inRels))
	allRels = append(allRels, outRels...)
	allRels = append(allRels, inRels...)
	for _, r := range allRels {
		rid := r.ID().SnowflakeID()
		if seen[rid] {
			continue
		}
		seen[rid] = true
		relSnap, err := tx.deletedRelHistorySnapshot(r.ID(), r)
		if err != nil {
			return err
		}
		relSnap.rel = r.DeepCopy()
		relCopies = append(relCopies, relSnap)
	}

	// Perform the actual deletion (internal — tx already holds c.mu.Lock).
	cascadeRelIDs, err := tx.g.deleteNodeInternal(context.Background(), id, spec)
	if err != nil {
		return err
	}

	tx.g.publishCascadeDeleteEvents(id, cascadeRelIDs)
	tx.trackDeletedNodeLocked(id.SnowflakeID())
	for _, r := range relCopies {
		tx.trackDeletedRelLocked(r.rel.ID().SnowflakeID())
	}
	nodeSnap.rels = relCopies
	tx.deletedNodes = append(tx.deletedNodes, nodeSnap)

	return nil
}

// DeleteRelationship removes a relationship within the transaction.
// Snapshots the relationship for rollback. Delegates to Graph.Rels.Delete.
// Holds tx.mu for the whole call — see AddNode.
func (tx *GraphTx) DeleteRelationship(id types.RelID) error {
	if err := tx.lockActiveCoreWrite(); err != nil {
		return err
	}
	defer tx.unlockActiveCoreWrite()
	return tx.deleteRelationshipAtLocked(id, tombstoneSpec{})
}

// deleteRelationshipAtLocked is the body of DeleteRelationship,
// DeleteRelationshipWithTx, RetractRelationship and RetractRelationshipWithTx:
// snapshot the row and its history for Rollback, delete through the shared
// seam (spec.at == 0: the plain clock stamp; spec.at != 0: a caller instant
// already gated by resolveCallerTxInstant; spec.retract: the retraction
// marker), then record the deletion. Caller holds lockActiveCoreWrite.
func (tx *GraphTx) deleteRelationshipAtLocked(id types.RelID, spec tombstoneSpec) error {
	if err := storepkg.ValidateRelID(id); err != nil {
		return err
	}

	// Snapshot the relationship before deletion.
	rel, err := tx.g.getCurrentRelationship(id)
	if err != nil {
		if spec.retract {
			return tx.g.retractMissingRelErr(id, err)
		}
		return err
	}
	relSnap, err := tx.deletedRelHistorySnapshot(id, rel)
	if err != nil {
		return err
	}
	relSnap.rel = rel.DeepCopy()

	// Perform the actual deletion (internal — tx already holds c.mu.Lock).
	if err := tx.g.deleteRelationshipInternal(context.Background(), id, spec); err != nil {
		return err
	}

	tx.g.publishEventNow(eventspkg.EventRelDelete, types.EntityID(id), eventspkg.PriorityCritical)
	tx.trackDeletedRelLocked(id.SnowflakeID())
	tx.deletedRels = append(tx.deletedRels, relSnap)

	return nil
}

// --- Relationship doors at a caller transaction instant (W4) ---------------

// DeleteRelationshipWithTx is DeleteRelationship stamping the tombstone with
// the caller's transaction instant (TxTo = DeletedAt = txTo), with the gates
// and refusals of Rels().DeleteWithTx: txTo must be a positive instant not in
// the future (ErrInvalidTxFrom), then Config.AllowTxBackfill
// (ErrTxBackfillDisabled); under the entity lock it must follow every
// recorded TxFrom/TxTo and the version start, and no recorded close may lie at
// or after it (ErrTxOrder). Snapshot, rollback and commit behave exactly as
// DeleteRelationship: Rollback restores the row and its history.
func (tx *GraphTx) DeleteRelationshipWithTx(id types.RelID, txTo types.Instant) error {
	if err := tx.lockActiveCoreWrite(); err != nil {
		return err
	}
	defer tx.unlockActiveCoreWrite()
	at, err := tx.g.resolveCallerTxInstant(txTo)
	if err != nil {
		return err
	}
	defer tx.g.notePastDatedWrite(at) // after the store write (as-of cache)
	return tx.deleteRelationshipAtLocked(id, tombstoneSpec{at: at})
}

// RetractRelationship is DeleteRelationship writing a retraction tombstone
// (see Rels().Retract): at pins at or after its instant the relationship is
// absent at every valid time. Snapshot, rollback and commit behave exactly as
// DeleteRelationship: Rollback restores the row and its history (no marker
// survives).
func (tx *GraphTx) RetractRelationship(id types.RelID) error {
	if err := tx.lockActiveCoreWrite(); err != nil {
		return err
	}
	defer tx.unlockActiveCoreWrite()
	return tx.deleteRelationshipAtLocked(id, tombstoneSpec{retract: true})
}

// EndRelValidity is DeleteRelationship writing the tombstone of
// Rels().EndValidity: validity ends at the delete instant and the valid past
// is kept, on every valid axis (never a retraction). Snapshot, rollback and
// commit behave exactly as DeleteRelationship.
func (tx *GraphTx) EndRelValidity(id types.RelID) error {
	if err := tx.lockActiveCoreWrite(); err != nil {
		return err
	}
	defer tx.unlockActiveCoreWrite()
	return tx.deleteRelationshipAtLocked(id, tombstoneSpec{keepPast: true})
}

// RetractRelationshipWithTx is RetractRelationship at the caller's
// transaction instant txTo, with DeleteRelationshipWithTx's gates and
// refusals (ErrInvalidTxFrom, ErrTxBackfillDisabled, ErrTxOrder).
func (tx *GraphTx) RetractRelationshipWithTx(id types.RelID, txTo types.Instant) error {
	if err := tx.lockActiveCoreWrite(); err != nil {
		return err
	}
	defer tx.unlockActiveCoreWrite()
	at, err := tx.g.resolveCallerTxInstant(txTo)
	if err != nil {
		return err
	}
	defer tx.g.notePastDatedWrite(at) // after the store write (as-of cache)
	return tx.deleteRelationshipAtLocked(id, tombstoneSpec{at: at, retract: true})
}

// UpdateRelationshipWithTx is UpdateRelationship stamping the change with the
// caller's transaction instant: the superseded version's TxTo and the new
// version's TxFrom and UpdatedAt are txFrom. Gates and refusals as
// Rels().UpdateWithTx; an update that changes nothing (nil or empty map,
// values equal to the current ones) is refused with ErrTxOrder after the
// existence check. Snapshot and rollback as UpdateRelationship.
func (tx *GraphTx) UpdateRelationshipWithTx(id types.RelID, updates map[string]any, txFrom types.Instant) (*types.Relationship, error) {
	if err := tx.lockActiveCoreWrite(); err != nil {
		return nil, err
	}
	defer tx.unlockActiveCoreWrite()
	at, err := tx.g.resolveCallerTxInstant(txFrom)
	if err != nil {
		return nil, err
	}
	defer tx.g.notePastDatedWrite(at) // after the store write (as-of cache)
	if err := storepkg.ValidateRelID(id); err != nil {
		return nil, err
	}
	if len(updates) == 0 {
		if _, err := tx.g.getCurrentRelationship(id); err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("%w: an update at t %d with no changes records nothing", ErrTxOrder, at)
	}
	prov, tmp, preparedUpdates, err := tx.g.prepareUpdateProperties(updates, "update relationship")
	if err != nil {
		return nil, err
	}
	tmp.txAt = at
	// Refuse before the snapshot — see updateNodeAt. The seam
	// re-checks under the entity lock.
	current, err := tx.g.getCurrentRelationship(id)
	if err != nil {
		return nil, err
	}
	if err := tx.g.checkRelCallerUpdate(id, current, prov, tmp, preparedUpdates); err != nil {
		return nil, err
	}
	if err := tx.snapshotRelLocked(id.SnowflakeID()); err != nil {
		return nil, err
	}
	r, mutated, err := tx.g.updateRelationshipPreparedInternal(context.Background(), id, prov, tmp, preparedUpdates)
	if err == nil && mutated {
		tx.g.publishEventNow(eventspkg.EventRelUpdate, types.EntityID(id), eventspkg.PriorityNormal)
	}
	return r, err
}

// --- end of the W4 relationship caller-instant block -----------------------

// deletedNodeHistorySnapshot is the history half of a deleted node's rollback
// snapshot (RELHIST P1). On a store that pages history it keeps only the rows
// at or above the current version — one page, empty unless a bounded
// correction left rows above it — and Rollback removes every row from that
// version on and puts them back (restoreNodeHistoryFrom): the rows below are
// never written by a tx (corrections append, a delete or update moves the
// current row in at its own version). Without a pager: the whole chain, or
// the trim point alone where no row is at or above the current version.
func (tx *GraphTx) deletedNodeHistorySnapshot(id types.NodeID, node *types.Node) (deletedNodeSnapshot, error) {
	if above, paged, err := tx.g.snapshotNodeHistoryFrom(id, node.Version()); err != nil {
		return deletedNodeSnapshot{}, err
	} else if paged {
		return deletedNodeSnapshot{historyTrimFrom: node.Version(), useHistoryTrim: true, nodeAbove: above}, nil
	}
	if tx.g.historyTrim == nil {
		history, err := tx.g.copyNodeHistory(id)
		return deletedNodeSnapshot{nodeHistory: history}, err
	}
	if found, err := tx.nodeHistoryAtOrAbove(id, node.Version()); err != nil {
		return deletedNodeSnapshot{}, err
	} else if found {
		history, err := tx.g.copyNodeHistory(id)
		return deletedNodeSnapshot{nodeHistory: history}, err
	}
	return deletedNodeSnapshot{historyTrimFrom: node.Version(), useHistoryTrim: true}, nil
}

// deletedRelHistorySnapshot mirrors deletedNodeHistorySnapshot for
// relationships.
func (tx *GraphTx) deletedRelHistorySnapshot(id types.RelID, rel *types.Relationship) (deletedRelSnapshot, error) {
	above, paged, err := tx.g.snapshotRelHistoryFrom(id, rel.Version())
	if errors.Is(err, storepkg.ErrSlotNotLocal) {
		// A Model-A foreign-incoming stub (ADR-0010): adjacency-only, foreign
		// rel-ID slot, no local history to snapshot for rollback.
		return deletedRelSnapshot{}, nil
	} else if err != nil {
		return deletedRelSnapshot{}, err
	} else if paged {
		return deletedRelSnapshot{historyTrimFrom: rel.Version(), useHistoryTrim: true, above: above}, nil
	}
	if tx.g.historyTrim == nil {
		history, err := tx.g.copyRelHistory(id)
		if errors.Is(err, storepkg.ErrSlotNotLocal) {
			return deletedRelSnapshot{}, nil // the stub, as above
		}
		return deletedRelSnapshot{history: history}, err
	}
	if found, err := tx.relHistoryAtOrAbove(id, rel.Version()); err != nil {
		return deletedRelSnapshot{}, err
	} else if found {
		history, err := tx.g.copyRelHistory(id)
		return deletedRelSnapshot{history: history}, err
	}
	return deletedRelSnapshot{historyTrimFrom: rel.Version(), useHistoryTrim: true}, nil
}

// nodeHistoryAtOrAbove reports whether node id has a history row at version
// or above it. The rollback trim (TrimNodeHistoryFrom(version)) removes every
// row at or above version, so the trim point alone is a sound snapshot only
// when there is none: a row at version would be lost, and so would a cascade
// row above the current version (a bounded SetVersionInterval that left the
// current row in place). Exact across a compaction gap above the
// current row (nodeHasHistoryFrom). Used on a store without a
// history pager; with one the snapshot reads those rows directly
// (snapshotNodeHistoryFrom).
func (tx *GraphTx) nodeHistoryAtOrAbove(id types.NodeID, version uint32) (bool, error) {
	return tx.g.nodeHasHistoryFrom(id, version)
}

// relHistoryAtOrAbove mirrors nodeHistoryAtOrAbove for relationships.
func (tx *GraphTx) relHistoryAtOrAbove(id types.RelID, version uint32) (bool, error) {
	return tx.g.relHasHistoryFrom(id, version)
}

// materializeDeletedNodeHistoryLocked turns a deleted node's trim snapshot
// into the full pre-tx chain before the tx re-imports the ID: the rows below
// the trim point as they are now (the tx wrote none there) plus the copied
// rows at or above it.
func (tx *GraphTx) materializeDeletedNodeHistoryLocked(id types.NodeID) error {
	for i := range tx.deletedNodes {
		snap := &tx.deletedNodes[i]
		if snap.node == nil || snap.node.ID() != id || !snap.useHistoryTrim {
			continue
		}
		history, err := tx.g.copyNodeHistory(id)
		if err != nil {
			return err
		}
		snap.nodeHistory = append(nodeHistoryBeforeVersion(history, snap.historyTrimFrom), snap.nodeAbove...)
		snap.nodeAbove = nil
		snap.useHistoryTrim = false
		return nil
	}
	return nil
}

func (tx *GraphTx) materializeDeletedRelHistoryLocked(id types.RelID) error {
	for i := range tx.deletedRels {
		if err := tx.materializeDeletedRelSnapshotHistoryLocked(&tx.deletedRels[i], id); err != nil {
			return err
		}
	}
	for i := range tx.deletedNodes {
		for j := range tx.deletedNodes[i].rels {
			if err := tx.materializeDeletedRelSnapshotHistoryLocked(&tx.deletedNodes[i].rels[j], id); err != nil {
				return err
			}
		}
	}
	return nil
}

func (tx *GraphTx) materializeDeletedRelSnapshotHistoryLocked(snap *deletedRelSnapshot, id types.RelID) error {
	if snap.rel == nil || snap.rel.ID() != id || !snap.useHistoryTrim {
		return nil
	}
	history, err := tx.g.copyRelHistory(id)
	if err != nil {
		return err
	}
	snap.history = append(relHistoryBeforeVersion(history, snap.historyTrimFrom), snap.above...)
	snap.above = nil
	snap.useHistoryTrim = false
	return nil
}

func nodeHistoryBeforeVersion(history []*types.Node, minVersion uint32) []*types.Node {
	out := history[:0]
	for _, n := range history {
		if n != nil && n.Version() < minVersion {
			out = append(out, n)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func relHistoryBeforeVersion(history []*types.Relationship, minVersion uint32) []*types.Relationship {
	out := history[:0]
	for _, r := range history {
		if r != nil && r.Version() < minVersion {
			out = append(out, r)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// =============================================================================
// Tx — Label mutations
// =============================================================================

// AddNodeLabel adds a label to a node within the transaction.
// Snapshots the pre-mutation state on first mutation so Rollback can restore
// both the node row and label indexes. Idempotent: if the node already has the
// label, returns nil with no snapshot recorded.
// Holds tx.mu for the whole call — see AddNode.
func (tx *GraphTx) AddNodeLabel(id types.NodeID, label string) error {
	if err := tx.lockActiveCoreWrite(); err != nil {
		return err
	}
	defer tx.unlockActiveCoreWrite()
	if err := tx.g.validateName(label); err != nil {
		return err
	}
	if err := storepkg.ValidateNodeID(id); err != nil {
		return err
	}

	current, alreadyPresent, err := tx.preflightAddNodeLabelLocked(id, label)
	if err != nil {
		return err
	}
	if alreadyPresent {
		return nil
	}
	if err := tx.snapshotCurrentNodeLocked(current); err != nil {
		return err
	}

	mutated, err := tx.g.addNodeLabelInternal(context.Background(), id, label)
	if err != nil {
		return err
	}
	if !mutated {
		return nil
	}

	tx.g.publishEventNow(eventspkg.EventNodeUpdate, types.EntityID(id), eventspkg.PriorityNormal)
	return nil
}

// RemoveNodeLabel removes a label from a node within the transaction.
// Snapshots the pre-mutation state on first mutation so Rollback can restore
// both the node row and label indexes. Returns ErrLastLabel if the label is the
// only one on the node.
// Holds tx.mu for the whole call — see AddNode.
func (tx *GraphTx) RemoveNodeLabel(id types.NodeID, label string) error {
	if err := tx.lockActiveCoreWrite(); err != nil {
		return err
	}
	defer tx.unlockActiveCoreWrite()
	if err := tx.g.validateName(label); err != nil {
		return err
	}
	if err := storepkg.ValidateNodeID(id); err != nil {
		return err
	}

	current, err := tx.preflightRemoveNodeLabelLocked(id, label)
	if err != nil {
		return err
	}
	if err := tx.snapshotCurrentNodeLocked(current); err != nil {
		return err
	}

	if err := tx.g.removeNodeLabelInternal(context.Background(), id, label); err != nil {
		return err
	}

	tx.g.publishEventNow(eventspkg.EventNodeUpdate, types.EntityID(id), eventspkg.PriorityNormal)
	return nil
}

func (tx *GraphTx) preflightAddNodeLabelLocked(id types.NodeID, label string) (*types.Node, bool, error) {
	current, err := tx.g.getCurrentNode(id)
	if err != nil {
		return nil, false, err
	}
	if per, err := tx.g.labelChangePerSegment(id, current); err != nil || per {
		return current, false, err // per segment: the kernel decides (whole_axis_label.go)
	}
	tok, known := tx.g.labels.Lookup(label)
	if known && current.HasLabelTokenRaw(tok) {
		return current, true, nil
	}
	if current.LabelTokenCount()+1 > tx.g.validation.MaxLabelsPerNode {
		return nil, false, fmt.Errorf("%w: %d > %d", ErrTooManyLabels, current.LabelTokenCount()+1, tx.g.validation.MaxLabelsPerNode)
	}
	if err := tx.g.rejectClosedNodeMutation(current); err != nil {
		return nil, false, err
	}
	return current, false, nil
}

func (tx *GraphTx) preflightRemoveNodeLabelLocked(id types.NodeID, label string) (*types.Node, error) {
	tok, ok := tx.g.labels.Lookup(label)
	if !ok {
		return nil, ErrLabelNotFound
	}
	current, err := tx.g.getCurrentNode(id)
	if err != nil {
		return nil, err
	}
	if per, err := tx.g.labelChangePerSegment(id, current); err != nil || per {
		return current, err // per segment: the kernel decides (whole_axis_label.go)
	}
	if !current.HasLabelTokenRaw(tok) {
		return nil, ErrLabelNotFound
	}
	if current.LabelTokenCount() == 1 {
		return nil, ErrLastLabel
	}
	if err := tx.g.rejectClosedNodeMutation(current); err != nil {
		return nil, err
	}
	return current, nil
}

// AddRelationshipByIDAtClock is AddRelationshipByID placed at the store's
// clock: the ID is minted now and the row goes to the current shard, even when
// the shard of its valid day is cold, which is then neither opened nor
// written. The caller chooses it (a correction of an old row); the row's
// valid time is unchanged and its valid-time reads find it.
func (tx *GraphTx) AddRelationshipByIDAtClock(typeName string, startID, endID types.NodeID, props map[string]any) (*types.Relationship, error) {
	if err := tx.lockActiveCoreWrite(); err != nil {
		return nil, err
	}
	defer tx.unlockActiveCoreWrite()
	r, err := tx.g.addRelationshipByIDInternal(context.Background(), typeName, startID, endID, props, placeAtClock)
	tx.noteRelCreateResultLocked(r)
	return r, err
}
