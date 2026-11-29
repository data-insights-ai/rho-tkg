package badger

import (
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/storeutil"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// Relationship start range (VALIDSTART). The store keeps the span of the
// effective valid starts (storeutil.RelValidFrom on the store's axis) of every
// current and history relationship row it holds, as the rows are written: a
// tiered store seals it with a closed shard's counts and skips the shard for a
// valid-start filter it misses (store.AdjacencyValidStartCapability). It is a
// superset, never narrower than what a read could find, so it only widens: a
// delete narrows nothing.
//
// At open it is known and empty for a store that holds no relationship row
// (RelIDRange), else unknown until the owner seeds it (SeedRelStartRange) with
// the range its last seal recorded. Unknown stays unknown: a row whose start
// the write does not name (no claimed valid-from and no transaction time) or
// whose value does not decode makes it unknown too. No scan computes it.

// relStartRange is the tracked range; known false: unknown. Guarded by wbMu.
type relStartRange struct {
	known, any bool
	lo, hi     types.Instant
}

// widen adds start to r.
func (r *relStartRange) widen(start types.Instant) {
	if !r.known {
		return
	}
	if !r.any || start < r.lo {
		r.lo = start
	}
	if !r.any || start > r.hi {
		r.hi = start
	}
	r.any = true
}

// initRelStartRange sets a writable open's range: known and empty when the
// store holds no relationship row, else unknown (a read-only open leaves it
// unknown unless seeded: it writes nothing).
func (bs *Store) initRelStartRange() {
	_, _, any, err := bs.RelIDRange()
	bs.wbMu.Lock()
	bs.relStarts = relStartRange{known: err == nil && !any}
	bs.wbMu.Unlock()
}

// noteRelStartOp widens the range by the start of the relationship row op
// writes (a current or history row). Called for every op the write batches
// append, with wbMu held.
func (bs *Store) noteRelStartOp(op writeOp) {
	key := op.key
	if !bs.relStarts.known || op.opType == writeOpDelete || len(key) == 0 {
		return
	}
	switch {
	case key[0] == storepkg.KeyRel && len(key) == storepkg.SizeRelKey:
	case key[0] == storepkg.KeyHistRel && len(key) == storepkg.SizeHistKey:
	default:
		return
	}
	tm, err := storepkg.DecodeValidEndValue(op.value, false)
	if err != nil || tm == nil {
		bs.relStarts = relStartRange{}
		return
	}
	switch a := bs.validAxis.Get(); {
	case a.Claimed(tm.ValidFrom):
		bs.relStarts.widen(tm.ValidFrom)
	case tm.TxFrom != 0:
		bs.relStarts.widen(tm.TxFrom)
	default:
		bs.relStarts = relStartRange{}
	}
}

// RelStartRange returns the span [lo, hi] of the effective valid starts of
// every current and history relationship row the store holds, pending writes
// included; any false: none; known false: not known (see the file comment).
func (bs *Store) RelStartRange() (lo, hi types.Instant, any, known bool) {
	bs.wbMu.Lock()
	defer bs.wbMu.Unlock()
	r := bs.relStarts
	return r.lo, r.hi, r.any, r.known
}

// SeedRelStartRange makes the range known from the one the store's owner
// recorded when it last sealed the store's directory (any false: it held no
// relationship row), joined to what the store knows. The owner calls it after
// the open and before any write, only with a seal no write followed.
func (bs *Store) SeedRelStartRange(lo, hi types.Instant, any bool) {
	bs.wbMu.Lock()
	defer bs.wbMu.Unlock()
	seeded := relStartRange{known: true}
	if any {
		seeded.widen(lo)
		seeded.widen(hi)
	}
	if bs.relStarts.known && bs.relStarts.any {
		seeded.widen(bs.relStarts.lo)
		seeded.widen(bs.relStarts.hi)
	}
	bs.relStarts = seeded
}
