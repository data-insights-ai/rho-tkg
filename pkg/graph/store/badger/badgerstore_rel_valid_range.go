package badger

import (
	"maps"

	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/storeutil"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// Relationship valid hull (VALIDSTART, VALIDEND). The store keeps, over every
// current and history relationship row it holds and as the rows are written,
// one hull of their valid times: the span of their effective valid starts
// (storeutil.RelValidFrom on the store's axis) and, per relationship type, the
// latest of their effective valid ends (ValidAxis.End of the stored ValidTo:
// an open row, and a tombstone whose delete wrote its ValidTo, which a pin
// before the delete reads as open, end at types.InfiniteValidTo). A tiered
// store seals it with a closed shard's counts and leaves the shard out of a
// relationship read no row of it can answer. It is a superset of what a read
// at any transaction time could find, so it only widens: a delete or a later
// version narrows nothing.
//
// At open it is known and empty for a writable store that holds no
// relationship row (RelIDRange), else unknown until the owner seeds it
// (SeedRelValidHull) with what its last seal recorded; a read-only open leaves
// it unknown unless seeded (it writes nothing). Unknown stays unknown: a row
// whose value does not decode, or whose start the write does not name (no
// claimed valid-from and no transaction time), makes it unknown. No scan
// computes it.

// RelValidHull is the valid hull of a store's relationship rows (see the file
// comment). Any false: the store holds no relationship row. StartLo..StartHi
// spans the effective valid starts; Ends maps each relationship type token
// the store holds a row of to the latest effective valid end of its rows (a
// type it does not list has none). A tiered catalog records it as it is.
type RelValidHull struct {
	Any     bool                     `json:"any,omitempty"`
	StartLo types.Instant            `json:"start_lo,omitempty"`
	StartHi types.Instant            `json:"start_hi,omitempty"`
	Ends    map[uint16]types.Instant `json:"ends,omitempty"`
}

// Clone is a copy of h that shares no map with it.
func (h RelValidHull) Clone() RelValidHull {
	h.Ends = maps.Clone(h.Ends)
	return h
}

// Equal reports whether h and o hold the same hull.
func (h RelValidHull) Equal(o RelValidHull) bool {
	return h.Any == o.Any && h.StartLo == o.StartLo && h.StartHi == o.StartHi && maps.Equal(h.Ends, o.Ends)
}

// widen adds a row of type tok valid from start to end to h.
func (h *RelValidHull) widen(tok uint16, start, end types.Instant) {
	h.widenStarts(start, start)
	if hi, ok := h.Ends[tok]; ok && hi >= end {
		return
	}
	if h.Ends == nil {
		h.Ends = make(map[uint16]types.Instant)
	}
	h.Ends[tok] = end
}

// widenStarts adds the starts lo..hi to h.
func (h *RelValidHull) widenStarts(lo, hi types.Instant) {
	if !h.Any || lo < h.StartLo {
		h.StartLo = lo
	}
	if !h.Any || hi > h.StartHi {
		h.StartHi = hi
	}
	h.Any = true
}

// join widens h by every row o spans.
func (h *RelValidHull) join(o RelValidHull) {
	if !o.Any {
		return
	}
	h.widenStarts(o.StartLo, o.StartHi)
	for tok, end := range o.Ends {
		h.widen(tok, o.StartLo, end)
	}
}

// relHull is the tracked hull; known false: unknown. Guarded by wbMu.
type relHull struct {
	known bool
	h     RelValidHull
}

// initRelValidHull sets a writable open's hull: known and empty when the
// store holds no relationship row, else unknown.
func (bs *Store) initRelValidHull() {
	_, _, any, err := bs.RelIDRange()
	bs.wbMu.Lock()
	bs.relHull = relHull{known: err == nil && !any}
	bs.wbMu.Unlock()
}

// noteRelValidOp widens the hull by the relationship row op writes (a current
// or history row). Called for every op the write batches append, with wbMu
// held.
func (bs *Store) noteRelValidOp(op writeOp) {
	key := op.key
	if !bs.relHull.known || op.opType == writeOpDelete || len(key) == 0 {
		return
	}
	switch {
	case key[0] == storepkg.KeyRel && len(key) == storepkg.SizeRelKey:
	case key[0] == storepkg.KeyHistRel && len(key) == storepkg.SizeHistKey:
	default:
		return
	}
	tm, tok, err := storepkg.DecodeValidEndRelValue(op.value)
	if err != nil || tm == nil {
		bs.relHull = relHull{}
		return
	}
	a := bs.validAxis.Get()
	var start types.Instant
	switch {
	case a.Claimed(tm.ValidFrom):
		start = tm.ValidFrom
	case tm.TxFrom != 0:
		start = tm.TxFrom
	default:
		bs.relHull = relHull{}
		return
	}
	end := a.End(tm.ValidTo)
	if tm.DeleteWroteValidTo() {
		end = types.InfiniteValidTo // open at a pin before the delete
	}
	bs.relHull.h.widen(tok, start, end)
}

// RelValidHull returns the valid hull of every current and history
// relationship row the store holds, pending writes included; known false: not
// known (see the file comment). The hull is the caller's.
func (bs *Store) RelValidHull() (h RelValidHull, known bool) {
	bs.wbMu.Lock()
	defer bs.wbMu.Unlock()
	return bs.relHull.h.Clone(), bs.relHull.known
}

// SeedRelValidHull makes the hull known from the one the store's owner
// recorded when it last sealed the store's directory, joined to what the
// store knows. The owner calls it after the open and before any write, only
// with a seal no write followed.
func (bs *Store) SeedRelValidHull(h RelValidHull) {
	bs.wbMu.Lock()
	defer bs.wbMu.Unlock()
	seeded := h.Clone()
	if bs.relHull.known {
		seeded.join(bs.relHull.h)
	}
	bs.relHull = relHull{known: true, h: seeded}
}
