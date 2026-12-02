package memory

import (
	"fmt"

	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

var _ storecontract.AdjacencyByValidStartCapability = (*Store)(nil)

// adjacentByStartPageMax is the most entries one gather of
// ForEachAdjacentRelByValidStart takes under the store's lock.
const adjacentByStartPageMax = 256

// KeepsAdjacencyByValidStart is store.AdjacencyByValidStartCapability: true
// unless the store has declared segment types, whose sealed rows are not in
// the adjacency.
func (ms *Store) KeepsAdjacencyByValidStart() bool {
	if ms == nil {
		return false
	}
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	return len(ms.segTypes) == 0
}

// ForEachAdjacentRelByValidStart is store.AdjacencyByValidStartCapability: it
// reads the node's ordered adjacency (adjOrder) in gathers of 1, 2, 4, ...
// entries, each under the read lock, and hands their rows to fn outside it, so
// a read fn ends after its first row has visited one entry. The first gather
// seeks to starts.After when it is set. A store with
// declared segment types is refused: a sealed row is not in the adjacency.
func (ms *Store) ForEachAdjacentRelByValidStart(nid types.NodeID, typeToken uint16, incoming bool, starts storecontract.ValidStartRange, descending bool, t *storecontract.ReadTally, fn func(*types.Relationship) bool) error {
	if ms == nil {
		return ErrNilStore
	}
	if typeToken == 0 {
		return fmt.Errorf("%w: a relationship type is required", storecontract.ErrAdjacencyByValidStartUnsupported)
	}
	if err := storecontract.ValidateNodeID(nid); err != nil {
		return err
	}
	var (
		entries []adjEntry
		rows    []*types.Relationship
		after   *adjEntry
	)
	if p := starts.After; p != nil {
		after = &adjEntry{typ: typeToken, start: p.Start, id: p.Rel}
	}
	for page := 1; ; page = min(2*page, adjacentByStartPageMax) {
		ms.mu.RLock()
		if err := ms.checkOpenLocked(); err != nil {
			ms.mu.RUnlock()
			return err
		}
		if _, ok := ms.nodes[nid]; !ok {
			ms.mu.RUnlock()
			return ErrNodeNotFound
		}
		if len(ms.segTypes) > 0 {
			ms.mu.RUnlock()
			return fmt.Errorf("%w: the store has declared segment types", storecontract.ErrAdjacencyByValidStartUnsupported)
		}
		set := ms.outIdx[nid]
		if incoming {
			set = ms.inIdx[nid]
		}
		entries = set.scan(typeToken, starts, descending, after, page, entries[:0])
		if err := t.Candidates(len(entries)); err != nil {
			ms.mu.RUnlock()
			return err
		}
		rows = rows[:0]
		for _, e := range entries {
			if r, ok := ms.rels[e.id]; ok {
				rows = append(rows, r)
			}
		}
		ms.mu.RUnlock()
		for _, r := range rows {
			if !fn(r) {
				return nil
			}
		}
		if len(entries) < page {
			return nil
		}
		last := entries[len(entries)-1]
		after = &last
	}
}
