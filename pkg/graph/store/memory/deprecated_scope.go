package memory

import (
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/generatedcreate"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// Deprecated: the change log has no scope; this does nothing and goes with the next major.
func (ms *Store) BeginLogScope() error { return nil }

// Deprecated: the change log has no scope; this does nothing and goes with the next major.
func (ms *Store) SetLogDivert(on bool) {}

// Deprecated: the change log has no scope; this does nothing and goes with the next major.
func (ms *Store) CommitLogScope() (uint64, error) { return 0, nil }

// Deprecated: the change log has no scope; this does nothing and goes with the next major.
func (ms *Store) DiscardLogScope() error { return nil }

// Deprecated: the change log has no scope; this does nothing and goes with the next major.
func (ms *Store) BeginScopedLog() (uint64, error) { return 0, nil }

// Deprecated: the change log has no scope; this does nothing and goes with the next major.
func (ms *Store) CommitScopedLog(token uint64) (uint64, error) { return 0, nil }

// Deprecated: the change log has no scope; this does nothing and goes with the next major.
func (ms *Store) DiscardScopedLog(token uint64) error { return nil }

// Deprecated: the change log has no scope; this writes like AddNodeLabelToken and goes with the next major.
func (ms *Store) AddNodeLabelTokenScoped(nid types.NodeID, tok uint16, updatedNode *types.Node, token uint64) error {
	return ms.AddNodeLabelToken(nid, tok, updatedNode)
}

// Deprecated: the change log has no scope; this writes like AddNodeLabelTokenWithHistory and goes with the next major.
func (ms *Store) AddNodeLabelTokenWithHistoryScoped(nid types.NodeID, tok uint16, updatedNode *types.Node, prevVersion uint32, prevState *types.Node, token uint64) error {
	return ms.AddNodeLabelTokenWithHistory(nid, tok, updatedNode, prevVersion, prevState)
}

// Deprecated: the change log has no scope; this writes like RemoveNodeLabelToken and goes with the next major.
func (ms *Store) RemoveNodeLabelTokenScoped(nid types.NodeID, tok uint16, updatedNode *types.Node, token uint64) error {
	return ms.RemoveNodeLabelToken(nid, tok, updatedNode)
}

// Deprecated: the change log has no scope; this writes like RemoveNodeLabelTokenWithHistory and goes with the next major.
func (ms *Store) RemoveNodeLabelTokenWithHistoryScoped(nid types.NodeID, tok uint16, updatedNode *types.Node, prevVersion uint32, prevState *types.Node, token uint64) error {
	return ms.RemoveNodeLabelTokenWithHistory(nid, tok, updatedNode, prevVersion, prevState)
}

// Deprecated: the change log has no scope; this writes like DeleteNodeCascade and goes with the next major.
func (ms *Store) DeleteNodeCascadeScoped(nid types.NodeID, token uint64) error {
	return ms.DeleteNodeCascade(nid)
}

// Deprecated: the change log has no scope; this writes like DeleteNodeWithHistory and goes with the next major.
func (ms *Store) DeleteNodeWithHistoryScoped(nid types.NodeID, prevNodeVersion uint32, nodeTombstone *types.Node, relTombstones []RelTombstone, token uint64) error {
	return ms.DeleteNodeWithHistory(nid, prevNodeVersion, nodeTombstone, relTombstones)
}

// Deprecated: the change log has no scope; this writes like DeleteRelWithHistory and goes with the next major.
func (ms *Store) DeleteRelWithHistoryScoped(rid types.RelID, prevVersion uint32, tombstone *types.Relationship, token uint64) error {
	return ms.DeleteRelWithHistory(rid, prevVersion, tombstone)
}

// Deprecated: the change log has no scope; this writes like DeleteRelationship and goes with the next major.
func (ms *Store) DeleteRelationshipScoped(rid types.RelID, token uint64) error {
	return ms.DeleteRelationship(rid)
}

// Deprecated: the change log has no scope; this writes like PutNode and goes with the next major.
func (ms *Store) PutNodeScoped(n *types.Node, token uint64) error { return ms.PutNode(n) }

// Deprecated: the change log has no scope; this writes like PutNodeVersion and goes with the next major.
func (ms *Store) PutNodeVersionScoped(nid types.NodeID, version uint32, n *types.Node, token uint64) error {
	return ms.PutNodeVersion(nid, version, n)
}

// Deprecated: the change log has no scope; this writes like PutRelVersion and goes with the next major.
func (ms *Store) PutRelVersionScoped(rid types.RelID, version uint32, r *types.Relationship, token uint64) error {
	return ms.PutRelVersion(rid, version, r)
}

// Deprecated: the change log has no scope; this writes like PutRelationship and goes with the next major.
func (ms *Store) PutRelationshipScoped(r *types.Relationship, token uint64) error {
	return ms.PutRelationship(r)
}

// Deprecated: the change log has no scope; this writes like ReplaceNode and goes with the next major.
func (ms *Store) ReplaceNodeScoped(n *types.Node, token uint64) error { return ms.ReplaceNode(n) }

// Deprecated: the change log has no scope; this writes like ReplaceNodeWithHistory and goes with the next major.
func (ms *Store) ReplaceNodeWithHistoryScoped(current *types.Node, prevVersion uint32, prevState *types.Node, token uint64) error {
	return ms.ReplaceNodeWithHistory(current, prevVersion, prevState)
}

// Deprecated: the change log has no scope; this writes like ReplaceRelWithHistory and goes with the next major.
func (ms *Store) ReplaceRelWithHistoryScoped(current *types.Relationship, prevVersion uint32, prevState *types.Relationship, token uint64) error {
	return ms.ReplaceRelWithHistory(current, prevVersion, prevState)
}

// Deprecated: the change log has no scope; this writes like ReplaceRelationship and goes with the next major.
func (ms *Store) ReplaceRelationshipScoped(r *types.Relationship, token uint64) error {
	return ms.ReplaceRelationship(r)
}

// Deprecated: the change log has no scope; this writes like TrimNodeHistoryFrom and goes with the next major.
func (ms *Store) TrimNodeHistoryFromScoped(nid types.NodeID, minVersion uint32, token uint64) error {
	return ms.TrimNodeHistoryFrom(nid, minVersion)
}

// Deprecated: the change log has no scope; this writes like TrimRelHistoryFrom and goes with the next major.
func (ms *Store) TrimRelHistoryFromScoped(rid types.RelID, minVersion uint32, token uint64) error {
	return ms.TrimRelHistoryFrom(rid, minVersion)
}

// Deprecated: the change log has no scope; this writes like TruncateNodeHistory and goes with the next major.
func (ms *Store) TruncateNodeHistoryScoped(nid types.NodeID, keepVersions int, token uint64) error {
	return ms.TruncateNodeHistory(nid, keepVersions)
}

// Deprecated: the change log has no scope; this writes like TruncateRelHistory and goes with the next major.
func (ms *Store) TruncateRelHistoryScoped(rid types.RelID, keepVersions int, token uint64) error {
	return ms.TruncateRelHistory(rid, keepVersions)
}

// Deprecated: the change log has no scope; this writes like UndoRelationshipCreate and goes with the next major.
func (ms *Store) UndoRelationshipCreateScoped(rid types.RelID, token uint64) error {
	return ms.UndoRelationshipCreate(rid)
}

// Deprecated: the change log has no scope; this writes like PutRelationshipGeneratedIDWithEndpointHashes and goes with the next major.
func (ms *Store) PutRelationshipGeneratedIDWithEndpointHashesScoped(r *types.Relationship, token uint64, proof generatedcreate.Proof) (string, string, error) {
	return ms.PutRelationshipGeneratedIDWithEndpointHashes(r, proof)
}
