package badger

import (
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// Deprecated: the change log has no scope; this does nothing and goes with the next major.
func (bs *Store) BeginLogScope() error { return nil }

// Deprecated: the change log has no scope; this does nothing and goes with the next major.
func (bs *Store) SetLogDivert(on bool) {}

// Deprecated: the change log has no scope; this does nothing and goes with the next major.
func (bs *Store) CommitLogScope() (uint64, error) { return 0, nil }

// Deprecated: the change log has no scope; this does nothing and goes with the next major.
func (bs *Store) DiscardLogScope() error { return nil }

// Deprecated: the change log has no scope; this does nothing and goes with the next major.
func (bs *Store) BeginScopedLog() (uint64, error) { return 0, nil }

// Deprecated: the change log has no scope; this does nothing and goes with the next major.
func (bs *Store) CommitScopedLog(token uint64) (uint64, error) { return 0, nil }

// Deprecated: the change log has no scope; this does nothing and goes with the next major.
func (bs *Store) DiscardScopedLog(token uint64) error { return nil }

// Deprecated: the change log has no scope; this does nothing and goes with the next major.
func (bs *Store) EnsureLogScope() (opened bool) { return false }

// Deprecated: the change log has no scope; this writes like AddNodeLabelToken and goes with the next major.
func (bs *Store) AddNodeLabelTokenScoped(nid types.NodeID, tok uint16, updatedNode *types.Node, token uint64) error {
	return bs.AddNodeLabelToken(nid, tok, updatedNode)
}

// Deprecated: the change log has no scope; this writes like AddNodeLabelTokenWithHistory and goes with the next major.
func (bs *Store) AddNodeLabelTokenWithHistoryScoped(nid types.NodeID, tok uint16, updatedNode *types.Node, prevVersion uint32, prevState *types.Node, token uint64) error {
	return bs.AddNodeLabelTokenWithHistory(nid, tok, updatedNode, prevVersion, prevState)
}

// Deprecated: the change log has no scope; this writes like RemoveNodeLabelToken and goes with the next major.
func (bs *Store) RemoveNodeLabelTokenScoped(nid types.NodeID, tok uint16, updatedNode *types.Node, token uint64) error {
	return bs.RemoveNodeLabelToken(nid, tok, updatedNode)
}

// Deprecated: the change log has no scope; this writes like RemoveNodeLabelTokenWithHistory and goes with the next major.
func (bs *Store) RemoveNodeLabelTokenWithHistoryScoped(nid types.NodeID, tok uint16, updatedNode *types.Node, prevVersion uint32, prevState *types.Node, token uint64) error {
	return bs.RemoveNodeLabelTokenWithHistory(nid, tok, updatedNode, prevVersion, prevState)
}

// Deprecated: the change log has no scope; this writes like DeleteNodeCascade and goes with the next major.
func (bs *Store) DeleteNodeCascadeScoped(nid types.NodeID, token uint64) error {
	return bs.DeleteNodeCascade(nid)
}

// Deprecated: the change log has no scope; this writes like DeleteNodeWithHistory and goes with the next major.
func (bs *Store) DeleteNodeWithHistoryScoped(nid types.NodeID, prevNodeVersion uint32, nodeTombstone *types.Node, relTombstones []RelTombstone, token uint64) error {
	return bs.DeleteNodeWithHistory(nid, prevNodeVersion, nodeTombstone, relTombstones)
}

// Deprecated: the change log has no scope; this writes like DeleteRelWithHistory and goes with the next major.
func (bs *Store) DeleteRelWithHistoryScoped(rid types.RelID, prevVersion uint32, tombstone *types.Relationship, token uint64) error {
	return bs.DeleteRelWithHistory(rid, prevVersion, tombstone)
}

// Deprecated: the change log has no scope; this writes like DeleteRelationship and goes with the next major.
func (bs *Store) DeleteRelationshipScoped(rid types.RelID, token uint64) error {
	return bs.DeleteRelationship(rid)
}

// Deprecated: the change log has no scope; this writes like PutNode and goes with the next major.
func (bs *Store) PutNodeScoped(n *types.Node, token uint64) error { return bs.PutNode(n) }

// Deprecated: the change log has no scope; this writes like PutNodeVersion and goes with the next major.
func (bs *Store) PutNodeVersionScoped(nid types.NodeID, version uint32, n *types.Node, token uint64) error {
	return bs.PutNodeVersion(nid, version, n)
}

// Deprecated: the change log has no scope; this writes like PutRelVersion and goes with the next major.
func (bs *Store) PutRelVersionScoped(rid types.RelID, version uint32, r *types.Relationship, token uint64) error {
	return bs.PutRelVersion(rid, version, r)
}

// Deprecated: the change log has no scope; this writes like PutRelationship and goes with the next major.
func (bs *Store) PutRelationshipScoped(r *types.Relationship, token uint64) error {
	return bs.PutRelationship(r)
}

// Deprecated: the change log has no scope; this writes like ReplaceNode and goes with the next major.
func (bs *Store) ReplaceNodeScoped(n *types.Node, token uint64) error { return bs.ReplaceNode(n) }

// Deprecated: the change log has no scope; this writes like ReplaceNodeWithHistory and goes with the next major.
func (bs *Store) ReplaceNodeWithHistoryScoped(current *types.Node, prevVersion uint32, prevState *types.Node, token uint64) error {
	return bs.ReplaceNodeWithHistory(current, prevVersion, prevState)
}

// Deprecated: the change log has no scope; this writes like ReplaceRelWithHistory and goes with the next major.
func (bs *Store) ReplaceRelWithHistoryScoped(current *types.Relationship, prevVersion uint32, prevState *types.Relationship, token uint64) error {
	return bs.ReplaceRelWithHistory(current, prevVersion, prevState)
}

// Deprecated: the change log has no scope; this writes like ReplaceRelationship and goes with the next major.
func (bs *Store) ReplaceRelationshipScoped(r *types.Relationship, token uint64) error {
	return bs.ReplaceRelationship(r)
}

// Deprecated: the change log has no scope; this writes like TrimNodeHistoryFrom and goes with the next major.
func (bs *Store) TrimNodeHistoryFromScoped(nid types.NodeID, minVersion uint32, token uint64) error {
	return bs.TrimNodeHistoryFrom(nid, minVersion)
}

// Deprecated: the change log has no scope; this writes like TrimRelHistoryFrom and goes with the next major.
func (bs *Store) TrimRelHistoryFromScoped(rid types.RelID, minVersion uint32, token uint64) error {
	return bs.TrimRelHistoryFrom(rid, minVersion)
}

// Deprecated: the change log has no scope; this writes like TruncateNodeHistory and goes with the next major.
func (bs *Store) TruncateNodeHistoryScoped(nid types.NodeID, keepVersions int, token uint64) error {
	return bs.TruncateNodeHistory(nid, keepVersions)
}

// Deprecated: the change log has no scope; this writes like TruncateRelHistory and goes with the next major.
func (bs *Store) TruncateRelHistoryScoped(rid types.RelID, keepVersions int, token uint64) error {
	return bs.TruncateRelHistory(rid, keepVersions)
}

// Deprecated: the change log has no scope; this writes like UndoRelationshipCreate and goes with the next major.
func (bs *Store) UndoRelationshipCreateScoped(rid types.RelID, token uint64) error {
	return bs.UndoRelationshipCreate(rid)
}
