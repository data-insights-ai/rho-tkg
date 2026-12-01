package core

import (
	"reflect"

	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// Undoing a relationship create (a failed create's partial write, a rolled-back
// transaction's or a failed import's created relationship) removes a
// relationship no reader may find, so it goes through the store's
// UndoRelationshipCreate doors, which record no ex-adjacency; a
// store without them is undone by DeleteRelationship (sound: an extra
// candidate per endpoint).

// undoRelationshipCreate removes id whose create is undone.
func (c *Core) undoRelationshipCreate(id types.RelID) error {
	if c.relCreateUndo != nil {
		return c.relCreateUndo.UndoRelationshipCreate(id)
	}
	return c.store.DeleteRelationship(id)
}

// relCreateUndoCapability resolves the undo door. A wrapper that only
// inherits it from an embedded native store does not get it: its own
// DeleteRelationship (a fault or policy hook) stays the undo door.
func relCreateUndoCapability(store storepkg.MandatoryStore) storepkg.RelCreateUndoCapability {
	plain, _ := store.(storepkg.RelCreateUndoCapability)
	if isExactNativeStore(store) {
		return plain
	}
	if plain != nil && embedsNativeCapability(store, reflect.TypeOf((*storepkg.RelCreateUndoCapability)(nil)).Elem(), "UndoRelationshipCreate") {
		plain = nil
	}
	return plain
}
