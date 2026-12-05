package badger

import (
	"sync"
	"sync/atomic"

	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// createLocks let a create hold idxMu shared when it writes no index kept in memory: the gate keeps a flush's
// snapshot and the open images out while such creates run, and the stripe of the new ID makes its duplicate check
// and its write one step against a create of the same ID.
type createLocks struct {
	gate    sync.RWMutex
	stripes [256]sync.Mutex
	shared  atomic.Int64 // creates that held idxMu shared
	alone   atomic.Int64 // creates that held it alone
}

// createsShareable reports whether this store's configuration lets creates share idxMu: labels, adjacency and
// property indexes on disk and no planner statistics.
func (bs *Store) createsShareable() bool {
	return bs.labelOnDisk && bs.adjOnDisk && bs.propIdxOnDisk && bs.plannerStatsOff() && testHookPropIdxAdd == nil
}

// nodeCreateSharedLocked reports whether a create of n writes nothing a shared hold of idxMu does not guard: no
// sidecar built, no in-memory or building index on its labels. Every input changes under idxMu alone only, so the
// answer holds while the caller keeps idxMu shared.
func (bs *Store) nodeCreateSharedLocked(n *types.Node) bool {
	if !bs.createsShareable() || bs.nodeRevs.stripes == nil || bs.labelTxMembers != nil || len(bs.nodePropTx) != 0 ||
		bs.nodeBeliefWatermark != nil || len(bs.hfIndexes) != 0 || len(bs.vectorIndexes) != 0 ||
		len(bs.compositeIndexes) != 0 || len(bs.compositeDiskDefs) != 0 {
		return false
	}
	for i := 0; i < n.LabelTokenCount(); i++ {
		if bs.temporalIndexes[n.LabelTokenRawAt(i)] != nil {
			return false
		}
	}
	for _, def := range bs.propDiskDefs {
		if def.idx.Mutated != nil {
			return false
		}
	}
	return true
}

// relCreateSharedLocked is nodeCreateSharedLocked for a relationship: no sidecar or valid-stamp index built, no
// temporal index on its type, every property index on its type on disk and none being built.
func (bs *Store) relCreateSharedLocked(r *types.Relationship) bool {
	if !bs.createsShareable() || bs.relRevs.stripes == nil || bs.relTypeTxMembers != nil || len(bs.relPropTx) != 0 ||
		bs.relBeliefWatermark != nil || bs.relValidIdx != nil {
		return false
	}
	tok := r.TypeToken().Value()
	if bs.relTypeTemporalIndexes[tok] != nil {
		return false
	}
	for key, idx := range bs.relPropertyIndexes {
		if key.RelTypeToken == tok && !idx.OnDisk() {
			return false
		}
	}
	for _, def := range bs.relDiskDefs {
		if def.key.RelTypeToken == tok && def.idx.Mutated != nil {
			return false
		}
	}
	return true
}

// createHold is a create's hold of idxMu: shared with the gate and the new ID's stripe, or alone (stripe nil).
type createHold struct {
	bs     *Store
	stripe *sync.Mutex
}

// lockNodeCreate takes idxMu for the create of n (nodeCreateSharedLocked).
func (bs *Store) lockNodeCreate(n *types.Node) createHold {
	if bs.createsShareable() {
		bs.idxMu.RLock()
		if bs.nodeCreateSharedLocked(n) {
			return bs.holdShared(int64(n.ID()))
		}
		bs.idxMu.RUnlock()
	}
	return bs.holdAlone()
}

// lockRelCreate takes idxMu for the create of r (relCreateSharedLocked).
func (bs *Store) lockRelCreate(r *types.Relationship) createHold {
	if bs.createsShareable() {
		bs.idxMu.RLock()
		if bs.relCreateSharedLocked(r) {
			return bs.holdShared(int64(r.ID()))
		}
		bs.idxMu.RUnlock()
	}
	return bs.holdAlone()
}

func (bs *Store) holdShared(id int64) createHold {
	bs.creates.gate.RLock()
	st := &bs.creates.stripes[uint64(id)*0x9E3779B97F4A7C15>>56] // #nosec G115 -- a hash, not a conversion of meaning
	st.Lock()
	bs.creates.shared.Add(1)
	return createHold{bs: bs, stripe: st}
}

func (bs *Store) holdAlone() createHold {
	bs.idxMu.Lock()
	bs.creates.alone.Add(1)
	return createHold{bs: bs}
}

func (h createHold) unlock() {
	if h.stripe == nil {
		h.bs.idxMu.Unlock()
		return
	}
	h.stripe.Unlock()
	h.bs.creates.gate.RUnlock()
	h.bs.idxMu.RUnlock()
}

// CreatesByLock returns how many creates held the store's index lock shared and how many alone since the open.
func (bs *Store) CreatesByLock() (shared, alone int64) {
	return bs.creates.shared.Load(), bs.creates.alone.Load()
}
