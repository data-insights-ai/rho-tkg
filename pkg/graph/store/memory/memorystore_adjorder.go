package memory

import (
	"cmp"
	"iter"
	"math"
	"slices"

	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// adjChunkMax is the most entries one chunk of an adjOrder holds.
const adjChunkMax = 128

// adjEntry is one live relationship in a node's adjacency: its type, its start
// on the store's valid axis (ValidAxis.RelStart of its row) and its ID.
type adjEntry struct {
	start types.Instant
	id    types.RelID
	typ   uint16
}

// compare orders entries by type, then start, then ID.
func (a adjEntry) compare(b adjEntry) int {
	if c := cmp.Compare(a.typ, b.typ); c != 0 {
		return c
	}
	if c := cmp.Compare(a.start, b.start); c != 0 {
		return c
	}
	return cmp.Compare(a.id, b.id)
}

// adjOrder is one node's outgoing or incoming live relationships, kept in the
// order of (type, valid start, ID), so a read of one type, and of one type in
// a range of starts, visits the entries it returns and no other.
//
// The entries lie in chunks of at most adjChunkMax: every entry of a chunk
// sorts before every entry of the next, and no chunk is empty. An insert moves
// at most one chunk's entries; an entry that sorts after a full chunk's last
// (writes in time order, of one type among others too) opens a new chunk or
// cuts the chunk at its place, so the chunks of such writes are full. The
// first chunk grows by append, so a node of three relationships holds three
// entries.
//
// A nil *adjOrder is an empty one for len, count, ids and scan. Guarded by the
// owning Store's mu.
type adjOrder struct {
	chunks [][]adjEntry
	n      int
}

// newAdjOrderOf returns an adjacency holding entries.
func newAdjOrderOf(entries ...adjEntry) *adjOrder {
	s := &adjOrder{}
	for _, e := range entries {
		s.add(e)
	}
	return s
}

// len is the number of entries.
func (s *adjOrder) len() int {
	if s == nil {
		return 0
	}
	return s.n
}

// seek returns the position (chunk, index) of the first entry at or after e,
// or after e when past is set; chunk is len(chunks) when there is none.
func (s *adjOrder) seek(e adjEntry, past bool) (int, int) {
	at := func(x adjEntry) bool { // x lies at or beyond the position sought
		if c := x.compare(e); past {
			return c > 0
		} else {
			return c >= 0
		}
	}
	lo, hi := 0, len(s.chunks)
	for lo < hi {
		m := int(uint(lo+hi) >> 1)
		if c := s.chunks[m]; at(c[len(c)-1]) {
			hi = m
		} else {
			lo = m + 1
		}
	}
	if lo == len(s.chunks) {
		return lo, 0
	}
	c := s.chunks[lo]
	a, b := 0, len(c)
	for a < b {
		m := int(uint(a+b) >> 1)
		if at(c[m]) {
			b = m
		} else {
			a = m + 1
		}
	}
	return lo, a
}

// add inserts e; adding an entry again is a no-op.
func (s *adjOrder) add(e adjEntry) {
	if len(s.chunks) == 0 {
		s.chunks = [][]adjEntry{{e}}
		s.n = 1
		return
	}
	ci, pos := s.seek(e, false)
	switch {
	case ci == len(s.chunks): // after every entry
		if last := s.chunks[ci-1]; len(last) < adjChunkMax {
			s.chunks[ci-1] = append(last, e)
		} else {
			s.chunks = append(s.chunks, []adjEntry{e})
		}
	case s.chunks[ci][pos].compare(e) == 0:
		return
	case pos == 0 && ci > 0 && len(s.chunks[ci-1]) < adjChunkMax: // between two chunks: the earlier one has room
		s.chunks[ci-1] = append(s.chunks[ci-1], e)
	case pos == 0 && ci > 0: // between two chunks, the earlier one full: a chunk of its own, which later entries fill
		s.chunks = slices.Insert(s.chunks, ci, []adjEntry{e})
	case len(s.chunks[ci]) < adjChunkMax:
		s.chunks[ci] = slices.Insert(s.chunks[ci], pos, e)
	case pos == 0: // before the first chunk, which is full
		s.chunks = slices.Insert(s.chunks, ci, []adjEntry{e})
	default: // inside a full chunk: cut it in two, at e's place when that lies in the later half
		c := s.chunks[ci]
		cut := max(len(c)/2, pos)
		right := slices.Clone(c[cut:])
		s.chunks[ci] = slices.Insert(c[:cut], pos, e)
		s.chunks = slices.Insert(s.chunks, ci+1, right)
	}
	s.n++
}

// remove deletes e and reports whether it was there.
func (s *adjOrder) remove(e adjEntry) bool {
	if s == nil {
		return false
	}
	ci, pos := s.seek(e, false)
	if ci == len(s.chunks) || s.chunks[ci][pos].compare(e) != 0 {
		return false
	}
	c := slices.Delete(s.chunks[ci], pos, pos+1)
	s.chunks[ci] = c
	s.n--
	switch {
	case len(c) == 0:
		s.chunks = slices.Delete(s.chunks, ci, ci+1)
		if len(s.chunks) == 0 {
			s.chunks = nil
		}
	case len(c) >= adjChunkMax/4:
	case ci > 0 && len(s.chunks[ci-1])+len(c) <= adjChunkMax*3/4: // a small chunk joins the one before it
		s.chunks[ci-1] = append(s.chunks[ci-1], c...)
		s.chunks = slices.Delete(s.chunks, ci, ci+1)
	case ci+1 < len(s.chunks) && len(c)+len(s.chunks[ci+1]) <= adjChunkMax*3/4: // or takes in the one after it
		s.chunks[ci] = append(c, s.chunks[ci+1]...)
		s.chunks = slices.Delete(s.chunks, ci+1, ci+2)
	}
	return true
}

// removeID deletes the entry of id, whatever its type and start, by a walk of
// the whole adjacency: for an entry whose row is gone.
func (s *adjOrder) removeID(id types.RelID) bool {
	if s == nil {
		return false
	}
	for _, c := range s.chunks {
		for _, e := range c {
			if e.id == id {
				return s.remove(e)
			}
		}
	}
	return false
}

// typeBounds are the least and the greatest entry a type can have.
func typeBounds(typ uint16) (adjEntry, adjEntry) {
	return adjEntry{typ: typ, start: math.MinInt64, id: math.MinInt64}, adjEntry{typ: typ, start: math.MaxInt64, id: math.MaxInt64}
}

// count is the number of entries of typ (0: of every type); it adds chunk
// lengths, it does not walk the entries.
func (s *adjOrder) count(typ uint16) int {
	if s == nil || typ == 0 {
		return s.len()
	}
	lo, hi := typeBounds(typ)
	ci, pos := s.seek(lo, false)
	cj, end := s.seek(hi, true)
	if ci == cj {
		return end - pos
	}
	n := len(s.chunks[ci]) - pos + end
	for _, c := range s.chunks[ci+1 : cj] {
		n += len(c)
	}
	return n
}

// ids yields the ID of every entry of typ (0: of every type), in the order of
// (type, start, ID). The adjacency must not change during the iteration.
func (s *adjOrder) ids(typ uint16) iter.Seq[types.RelID] {
	return func(yield func(types.RelID) bool) {
		if s == nil {
			return
		}
		ci, pos := 0, 0
		if typ != 0 {
			lo, _ := typeBounds(typ)
			ci, pos = s.seek(lo, false)
		}
		for ; ci < len(s.chunks); ci, pos = ci+1, 0 {
			for _, e := range s.chunks[ci][pos:] {
				if typ != 0 && e.typ != typ {
					return
				}
				if !yield(e.id) {
					return
				}
			}
		}
	}
}

// all yields every entry's ID once.
func (s *adjOrder) all() iter.Seq[types.RelID] { return s.ids(0) }

// scan appends to dst at most limit entries of typ whose start lies in starts,
// in the order of (start, ID), descending when asked, beginning past after
// when it is not nil and lies inside the range. It visits the entries it
// appends and no other.
func (s *adjOrder) scan(typ uint16, starts storecontract.ValidStartRange, descending bool, after *adjEntry, limit int, dst []adjEntry) []adjEntry {
	if s == nil || limit <= 0 {
		return dst
	}
	lo, hi := typeBounds(typ)
	lo.start, hi.start = starts.From, starts.To
	if !descending {
		ci, pos := s.seek(lo, false)
		if after != nil && after.compare(lo) >= 0 {
			ci, pos = s.seek(*after, true)
		}
		for ; ci < len(s.chunks); ci, pos = ci+1, 0 {
			for _, e := range s.chunks[ci][pos:] {
				if e.compare(hi) > 0 || limit == 0 {
					return dst
				}
				dst = append(dst, e)
				limit--
			}
		}
		return dst
	}
	// Descending: from the last entry at or before hi (or before after), down to lo.
	ci, pos := s.seek(hi, true)
	if after != nil && after.compare(hi) <= 0 {
		ci, pos = s.seek(*after, false)
	}
	for {
		if pos == 0 {
			if ci == 0 {
				return dst
			}
			ci--
			pos = len(s.chunks[ci])
		}
		pos--
		e := s.chunks[ci][pos]
		if e.compare(lo) < 0 || limit == 0 {
			return dst
		}
		dst = append(dst, e)
		limit--
	}
}

// adjEntryOf is r's entry on axis.
func adjEntryOf(axis types.ValidAxis, r *types.Relationship) adjEntry {
	return adjEntry{typ: r.TypeToken().Value(), start: axis.RelStart(r), id: r.ID()}
}

// addAdjOrderLocked puts r's two legs into the live adjacency.
func (ms *Store) addAdjOrderLocked(r *types.Relationship) {
	e := adjEntryOf(ms.validAxis.Get(), r)
	for _, leg := range []struct {
		idx map[types.NodeID]*adjOrder
		nid types.NodeID
	}{{ms.outIdx, r.StartNodeID()}, {ms.inIdx, r.EndNodeID()}} {
		s := leg.idx[leg.nid]
		if s == nil {
			s = &adjOrder{}
			leg.idx[leg.nid] = s
		}
		s.add(e)
	}
}

// removeAdjOrderLocked takes r's two legs out of the live adjacency and drops
// a node's adjacency once it is empty. r is the row as the store holds it. An
// entry not found under r's start is looked for by its ID.
func (ms *Store) removeAdjOrderLocked(r *types.Relationship) {
	e := adjEntryOf(ms.validAxis.Get(), r)
	for _, leg := range []struct {
		idx map[types.NodeID]*adjOrder
		nid types.NodeID
	}{{ms.outIdx, r.StartNodeID()}, {ms.inIdx, r.EndNodeID()}} {
		s := leg.idx[leg.nid]
		if !s.remove(e) {
			s.removeID(e.id)
		}
		if s != nil && s.n == 0 {
			delete(leg.idx, leg.nid)
		}
	}
}

// moveAdjOrderLocked puts the legs of a replaced row where its new start
// orders them; old is the row replaced, cur the row that takes its place.
func (ms *Store) moveAdjOrderLocked(old, cur *types.Relationship) {
	axis := ms.validAxis.Get()
	was, now := adjEntryOf(axis, old), adjEntryOf(axis, cur)
	if was == now {
		return
	}
	for _, s := range []*adjOrder{ms.outIdx[old.StartNodeID()], ms.inIdx[old.EndNodeID()]} {
		if s.remove(was) {
			s.add(now)
		}
	}
}
