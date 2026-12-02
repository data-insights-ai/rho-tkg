package core

import (
	"context"
	"fmt"

	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/grapherr"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// ForEachAdjacentByValidStart hands fn the node's live relationships of one
// type whose start on the store's valid axis lies in the closed range starts,
// in the order of (start, ID), descending when asked; fn returning false ends
// the read. With starts.After set the read hands out only the relationships
// after that place in its order, also when its relationship is gone, at the
// same cost wherever the place lies. The rows are the live adjacency's
// (Outgoing / Incoming), with no version filter. The store reads them from an index ordered by start
// (store.AdjacencyByValidStartCapability): under ctx's read budget each entry
// it visits counts as one candidate under the door name
// "ForEachAdjacentByValidStart", and it visits fewer than twice the rows fn
// took plus two, whatever the node's degree. A store without the index is
// refused (ErrAdjacencyByValidStartUnsupported) whatever the type and node; on
// a store with it a node it does not hold is ErrNodeNotFound. fn may read the
// graph; it must not write to it.
func (r *RelOps) ForEachAdjacentByValidStart(ctx context.Context, nodeID types.NodeID, typeName string, incoming bool, starts storepkg.ValidStartRange, descending bool, fn func(*types.Relationship) bool) error {
	const door = "ForEachAdjacentByValidStart"
	c := r.c
	if err := checkCtx(ctx); err != nil {
		return err
	}
	if err := c.checkOpen(); err != nil {
		return err
	}
	if fn == nil {
		return grapherr.ErrNilCallback
	}
	if err := c.validateRelTypeQueryName(typeName); err != nil {
		return err
	}
	if err := storepkg.ValidateNodeID(nodeID); err != nil {
		return err
	}
	if starts.From > starts.To {
		return fmt.Errorf("%w: valid start from %d > to %d", storepkg.ErrInvalidTimeRange, starts.From, starts.To)
	}
	ordered, ok := c.store.(storepkg.AdjacencyByValidStartCapability)
	if !ok || !ordered.KeepsAdjacencyByValidStart() {
		return storepkg.ErrAdjacencyByValidStartUnsupported
	}
	var (
		tok   uint16
		known bool
	)
	if err := c.readUnderRLock(func() error {
		if tok, known = c.lookupRelTypeQueryToken(typeName); known {
			return nil
		}
		return c.validateRequestedNodesExist([]types.NodeID{nodeID})
	}); err != nil || !known {
		return err
	}
	return ordered.ForEachAdjacentRelByValidStart(nodeID, tok, incoming, starts, descending, storepkg.ReadMeterFrom(ctx).Tally(door), fn)
}

// ForEachAdjacentEnd is ForEachAdjacentByValidStart with each relationship
// handed to fn as its ID, its start, the node at its other end and whether it
// is closed (store.AdjacentEnd), in the same order. A store that keeps the
// relationships of a past day apart from the node answers a day it has named
// without opening it (store.AdjacentEndsCapability). Under ctx's read budget
// each entry visited counts as one candidate under the door name
// "ForEachAdjacentEnd". Every other store reads the rows, under the row
// door's name; one without the ordered adjacency is refused as there. An
// unknown type answers nothing. fn may read the graph; it must not write to it.
func (r *RelOps) ForEachAdjacentEnd(ctx context.Context, nodeID types.NodeID, typeName string, incoming bool, starts storepkg.ValidStartRange, descending bool, fn func(storepkg.AdjacentEnd) bool) error {
	const door = "ForEachAdjacentEnd"
	c := r.c
	if err := checkCtx(ctx); err != nil {
		return err
	}
	if err := c.checkOpen(); err != nil {
		return err
	}
	if fn == nil {
		return grapherr.ErrNilCallback
	}
	if err := c.validateRelTypeQueryName(typeName); err != nil {
		return err
	}
	if err := storepkg.ValidateNodeID(nodeID); err != nil {
		return err
	}
	if starts.From > starts.To {
		return fmt.Errorf("%w: valid start from %d > to %d", storepkg.ErrInvalidTimeRange, starts.From, starts.To)
	}
	ends, ok := c.store.(storepkg.AdjacentEndsCapability)
	if !ok || !ends.KeepsAdjacentEnds() {
		// A store that holds a node's relationships with the node reads their rows.
		return r.ForEachAdjacentByValidStart(ctx, nodeID, typeName, incoming, starts, descending, func(rel *types.Relationship) bool {
			return fn(storepkg.AdjacentEndOf(rel, rel.EffectiveValidFrom(), incoming))
		})
	}
	var (
		tok   uint16
		known bool
	)
	if err := c.readUnderRLock(func() error {
		if tok, known = c.lookupRelTypeQueryToken(typeName); known {
			return nil
		}
		return c.validateRequestedNodesExist([]types.NodeID{nodeID})
	}); err != nil || !known {
		return err
	}
	return ends.ForEachAdjacentEnd(nodeID, tok, incoming, starts, descending, storepkg.ReadMeterFrom(ctx).Tally(door), fn)
}
