package store

import "github.com/data-insights-ai/rho-tkg/v4/pkg/types"

// Deprecated: the change log has no scope; the stores' methods do nothing and the interface goes with the next major.
type TxChangeLogScope interface {
	BeginLogScope() error
	SetLogDivert(on bool)
	CommitLogScope() (uint64, error)
	DiscardLogScope() error
}

// Deprecated: the change log has no scope; the stores' methods do nothing and the interface goes with the next major.
type ScopedTxChangeLog interface {
	BeginScopedLog() (token uint64, err error)
	CommitScopedLog(token uint64) (maxLSN uint64, err error)
	DiscardScopedLog(token uint64) error
}

// Deprecated: the change log has no scope; these write like the plain doors and go with the next major.
type ScopedPutCapability interface {
	PutNodeScoped(n *types.Node, token uint64) error
	PutRelationshipScoped(r *types.Relationship, token uint64) error
}

// Deprecated: the change log has no scope; these write like the plain doors and go with the next major.
type ScopedReplaceCapability interface {
	ReplaceNodeWithHistoryScoped(n *types.Node, prevVersion uint32, prevState *types.Node, token uint64) error
	ReplaceRelWithHistoryScoped(r *types.Relationship, prevVersion uint32, prevState *types.Relationship, token uint64) error
}

// Deprecated: the change log has no scope; these write like the plain doors and go with the next major.
type ScopedDeleteCapability interface {
	DeleteNodeWithHistoryScoped(id types.NodeID, prevNodeVersion uint32, nodeTombstone *types.Node, relTombstones []RelTombstone, token uint64) error
	DeleteRelWithHistoryScoped(id types.RelID, prevVersion uint32, tombstone *types.Relationship, token uint64) error
}

// Deprecated: the change log has no scope; these write like the plain doors and go with the next major.
type ScopedLabelCapability interface {
	AddNodeLabelTokenWithHistoryScoped(id types.NodeID, tok uint16, updatedNode *types.Node, prevVersion uint32, prevState *types.Node, token uint64) error
	RemoveNodeLabelTokenWithHistoryScoped(id types.NodeID, tok uint16, updatedNode *types.Node, prevVersion uint32, prevState *types.Node, token uint64) error
}

// Deprecated: the change log has no scope; these write like the plain doors and go with the next major.
type ScopedCascadeCapability interface {
	PutNodeVersionScoped(id types.NodeID, version uint32, n *types.Node, token uint64) error
	ReplaceNodeScoped(n *types.Node, token uint64) error
	PutRelVersionScoped(id types.RelID, version uint32, r *types.Relationship, token uint64) error
	ReplaceRelationshipScoped(r *types.Relationship, token uint64) error
}

// Deprecated: the change log has no scope; these write like the plain doors and go with the next major.
type ScopedRollbackCapability interface {
	DeleteRelationshipScoped(id types.RelID, token uint64) error
	DeleteNodeCascadeScoped(id types.NodeID, token uint64) error
	TruncateNodeHistoryScoped(id types.NodeID, keepVersions int, token uint64) error
	TruncateRelHistoryScoped(id types.RelID, keepVersions int, token uint64) error
	AddNodeLabelTokenScoped(id types.NodeID, tok uint16, updatedNode *types.Node, token uint64) error
	RemoveNodeLabelTokenScoped(id types.NodeID, tok uint16, updatedNode *types.Node, token uint64) error
	TrimNodeHistoryFromScoped(id types.NodeID, minVersion uint32, token uint64) error
	TrimRelHistoryFromScoped(id types.RelID, minVersion uint32, token uint64) error
}

// Deprecated: the change log has no scope; the interface goes with the next major.
type ScopedTxCapability interface {
	ScopedTxChangeLog
	ScopedPutCapability
	ScopedReplaceCapability
	ScopedDeleteCapability
	ScopedLabelCapability
	ScopedCascadeCapability
	ScopedRollbackCapability
}

// Deprecated: the change log has no scope; this writes like the plain door and goes with the next major.
type ScopedRelCreateUndoCapability interface {
	UndoRelationshipCreateScoped(id types.RelID, token uint64) error
}
