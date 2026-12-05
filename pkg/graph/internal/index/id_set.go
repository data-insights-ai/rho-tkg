package index

import (
	"encoding/binary"
	"iter"
	"math/bits"
	"sync"
)

// IDSet is a set of entity IDs in ascending blocks of a full first ID and coded gaps, under a lock of its own, so
// writers of different IDs may add beside readers; a set from NewIDSetEncoded keeps that form until its first write.
type IDSet struct {
	mu     sync.Mutex
	blocks []idBlock
	n      int
	last   int64       // the largest ID while n > 0 and not encoded
	enc    *encodedIDs // non-nil: the contents, in the image's encoding; blocks is empty
}

// idBlock is a run of ascending IDs: the first in full, then the gaps.
type idBlock struct {
	first int64
	gaps  []byte
}

// idBlockBytes is the gap bytes at which an ascending stream closes a block;
// a block that grows past twice that by inserts splits.
const idBlockBytes = 128

// maxGapLen is the most bytes one gap takes: the escape byte and a full uvarint.
const maxGapLen = 1 + binary.MaxVarintLen64

// appendGap appends gap g > 0 as uvarint((g >> s) << 5 | s) with s its trailing
// zero bits up to 31, or, when that overflows, a 0 byte and uvarint(g).
func appendGap(b []byte, g uint64) []byte {
	s := min(bits.TrailingZeros64(g), 31)
	if v := g >> s; v < 1<<59 {
		return binary.AppendUvarint(b, v<<5|uint64(s)) // #nosec G115 -- s is at most 31
	}
	return binary.AppendUvarint(append(b, 0), g)
}

// readGap decodes the gap at the start of b and returns it with its length.
func readGap(b []byte) (uint64, int) {
	if c := b[0]; c < 0x80 && c != 0 {
		return uint64(c>>5) << (c & 31), 1
	}
	v, k := binary.Uvarint(b)
	if v != 0 {
		return (v >> 5) << (v & 31), k
	}
	g, k := binary.Uvarint(b[1:])
	return g, 1 + k
}

// NewIDSetFrom builds a set from DISTINCT ascending IDs in closed blocks.
func NewIDSetFrom(sorted []int64) IDSet {
	var s IDSet
	s.appendRun(sorted)
	return IDSet{blocks: s.blocks, n: s.n, last: s.last}
}

// appendRun adds the ascending distinct ids, all above every stored ID.
func (s *IDSet) appendRun(ids []int64) {
	for _, id := range ids {
		s.appendAbove(id)
	}
}

// appendAbove adds id above every stored ID: to the last block, or a new block
// once the last holds idBlockBytes of gaps.
func (s *IDSet) appendAbove(id int64) {
	nb := len(s.blocks)
	if nb == 0 {
		s.blocks = append(s.blocks, idBlock{first: id})
	} else {
		b := &s.blocks[nb-1]
		var tmp [maxGapLen]byte
		g := appendGap(tmp[:0], uint64(id-s.last)) // #nosec G115 -- id is above last
		if len(b.gaps)+len(g) > idBlockBytes {
			s.blocks = append(s.blocks, idBlock{first: id, gaps: make([]byte, 0, idBlockBytes)})
		} else {
			b.gaps = append(b.gaps, g...)
		}
	}
	s.last = id
	s.n++
}

// blockOf returns the index of the last block whose first ID is <= id, or -1.
func (s *IDSet) blockOf(id int64) int {
	lo, hi := 0, len(s.blocks)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if s.blocks[mid].first > id {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	return lo - 1
}

// seek returns the block's first ID >= id with the offset and length of the gap before it, or its last ID and
// found false.
func (b *idBlock) seek(id int64) (at int64, off, glen int, found bool) {
	at = b.first
	if at >= id {
		return at, 0, 0, true
	}
	for off < len(b.gaps) {
		g, k := readGap(b.gaps[off:])
		next := at + int64(g) // #nosec G115 -- wraps to the stored ID
		if next >= id {
			return next, off, k, true
		}
		at = next
		off += k
	}
	return at, len(b.gaps), 0, false
}

// lastID returns the block's largest ID.
func (b *idBlock) lastID() int64 {
	id := b.first
	for off := 0; off < len(b.gaps); {
		g, k := readGap(b.gaps[off:])
		id += int64(g) // #nosec G115 -- wraps to the stored ID
		off += k
	}
	return id
}

// Replace makes s hold o's IDs; o is not used afterwards.
func (s *IDSet) Replace(o *IDSet) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.blocks, s.n, s.last, s.enc = o.blocks, o.n, o.last, o.enc
}

// Has reports whether id is in the set.
func (s *IDSet) Has(id int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.enc != nil {
		return s.enc.has(id)
	}
	if s.n == 0 || id > s.last {
		return false
	}
	i := s.blockOf(id)
	if i < 0 {
		return false
	}
	at, _, _, found := s.blocks[i].seek(id)
	return found && at == id
}

// Add adds id and reports whether it was absent.
func (s *IDSet) Add(id int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.thaw()
	if s.n == 0 || id > s.last {
		s.appendAbove(id)
		return true
	}
	i := s.blockOf(id)
	if i < 0 {
		b := &s.blocks[0]
		var tmp [maxGapLen]byte
		g := appendGap(tmp[:0], uint64(b.first-id)) // #nosec G115 -- id is below first
		b.gaps = splice(b.gaps, 0, 0, g)
		b.first = id
		s.n++
		s.splitIfLarge(0)
		return true
	}
	b := &s.blocks[i]
	at, off, glen, found := b.seek(id)
	if found && at == id {
		return false
	}
	var tmp [2 * maxGapLen]byte
	if found { // id lies between the ID before off and at
		prev := at - int64(readGapValue(b.gaps[off:])) // #nosec G115 -- wraps to the stored ID
		g := appendGap(tmp[:0], uint64(id-prev))       // #nosec G115 -- id is above prev
		g = appendGap(g, uint64(at-id))                // #nosec G115 -- at is above id
		b.gaps = splice(b.gaps, off, glen, g)
	} else { // id lies after the block's last ID at
		b.gaps = append(b.gaps, appendGap(tmp[:0], uint64(id-at))...) // #nosec G115 -- id is above at
	}
	s.n++
	s.splitIfLarge(i)
	return true
}

// readGapValue is the gap at the start of b.
func readGapValue(b []byte) uint64 {
	g, _ := readGap(b)
	return g
}

// splice replaces b[off:off+n] with r.
func splice(b []byte, off, n int, r []byte) []byte {
	d := len(r) - n
	if d > 0 {
		b = append(b, r[:d]...)
	}
	copy(b[off+len(r):], b[off+n:len(b)-max(d, 0)])
	copy(b[off:], r)
	if d < 0 {
		b = b[:len(b)+d]
	}
	return b
}

// splitIfLarge splits block i at an ID near its middle once its gaps pass
// twice idBlockBytes; both halves get their own exact allocation.
func (s *IDSet) splitIfLarge(i int) {
	b := &s.blocks[i]
	if len(b.gaps) <= 2*idBlockBytes {
		return
	}
	at, off := b.first, 0
	for off < len(b.gaps)/2 {
		g, k := readGap(b.gaps[off:])
		at += int64(g) // #nosec G115 -- wraps to the stored ID
		off += k
	}
	_, k := readGap(b.gaps[off:])
	g := readGapValue(b.gaps[off:])
	right := idBlock{first: at + int64(g), gaps: append(make([]byte, 0, idBlockBytes), b.gaps[off+k:]...)} // #nosec G115 -- wraps to the stored ID
	b.gaps = append(make([]byte, 0, idBlockBytes), b.gaps[:off]...)
	s.blocks = append(s.blocks, idBlock{})
	copy(s.blocks[i+2:], s.blocks[i+1:])
	s.blocks[i+1] = right
}

// Remove removes id and reports whether it was present.
func (s *IDSet) Remove(id int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.thaw()
	if s.n == 0 || id > s.last {
		return false
	}
	i := s.blockOf(id)
	if i < 0 {
		return false
	}
	b := &s.blocks[i]
	at, off, glen, found := b.seek(id)
	if !found || at != id {
		return false
	}
	s.n--
	switch {
	case glen == 0 && len(b.gaps) == 0: // the block's only ID
		s.blocks = append(s.blocks[:i], s.blocks[i+1:]...)
		if s.n > 0 && i == len(s.blocks) {
			s.last = s.blocks[i-1].lastID()
		}
		return true
	case glen == 0: // the block's first ID: the next becomes first
		g, k := readGap(b.gaps)
		b.first += int64(g) // #nosec G115 -- wraps to the stored ID
		b.gaps = splice(b.gaps, 0, k, nil)
	case off+glen == len(b.gaps): // the block's last ID
		b.gaps = b.gaps[:off]
		if id == s.last {
			s.last = b.lastID()
		}
	default: // the gaps before and after id become one
		g1 := readGapValue(b.gaps[off:])
		g2, k2 := readGap(b.gaps[off+glen:])
		var tmp [maxGapLen]byte
		b.gaps = splice(b.gaps, off, glen+k2, appendGap(tmp[:0], g1+g2))
	}
	s.mergeIfSmall(i)
	return true
}

// mergeIfSmall merges block i into a neighbour once its gaps fall below a quarter of idBlockBytes and the two
// fit under the split size.
func (s *IDSet) mergeIfSmall(i int) {
	b := &s.blocks[i]
	if len(b.gaps) >= idBlockBytes/4 {
		return
	}
	var tmp [maxGapLen]byte
	if i+1 < len(s.blocks) {
		r := &s.blocks[i+1]
		g := appendGap(tmp[:0], uint64(r.first-b.lastID())) // #nosec G115 -- r.first is above the block's last
		if len(b.gaps)+len(g)+len(r.gaps) <= 2*idBlockBytes {
			b.gaps = append(append(b.gaps, g...), r.gaps...)
			s.blocks = append(s.blocks[:i+1], s.blocks[i+2:]...)
			return
		}
	}
	if i > 0 {
		l := &s.blocks[i-1]
		g := appendGap(tmp[:0], uint64(b.first-l.lastID())) // #nosec G115 -- b.first is above the left's last
		if len(l.gaps)+len(g)+len(b.gaps) <= 2*idBlockBytes {
			l.gaps = append(append(l.gaps, g...), b.gaps...)
			s.blocks = append(s.blocks[:i], s.blocks[i+1:]...)
		}
	}
}

// Len returns the number of IDs.
func (s *IDSet) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.enc != nil {
		return s.enc.n
	}
	return s.n
}

// Clone returns a copy in closed blocks.
func (s *IDSet) Clone() IDSet {
	var c IDSet
	s.Ascend(func(id int64) bool { c.appendAbove(id); return true })
	return IDSet{blocks: c.blocks, n: c.n, last: c.last}
}

// All yields every ID in ascending order (Ascend).
func (s *IDSet) All() iter.Seq[int64] {
	return func(yield func(int64) bool) { s.Ascend(yield) }
}

// Encoded reports whether the set is still in the encoded form NewIDSetEncoded
// made (no write has built its blocks).
func (s *IDSet) Encoded() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.enc != nil
}

// Ascend calls fn for every ID in ascending order until fn returns false. It holds the set's lock for one block at
// a time and never while fn runs: an ID added or removed during the walk is seen or not, as a moment before or after.
func (s *IDSet) Ascend(fn func(id int64) bool) {
	s.mu.Lock()
	if e := s.enc; e != nil {
		s.mu.Unlock()
		e.ascend(fn) // the encoded form never changes; a write replaces it
		return
	}
	s.mu.Unlock()
	var ids []int64
	from, started := int64(0), false
	for {
		ids = s.blockFrom(ids[:0], from, started)
		if len(ids) == 0 {
			return
		}
		for _, id := range ids {
			if !fn(id) {
				return
			}
		}
		last := ids[len(ids)-1]
		if last == 1<<63-1 {
			return
		}
		from, started = last+1, true
	}
}

// blockFrom appends to dst the IDs at or above from (every ID when !started) of the first block that holds one; the
// set is not encoded (a set leaves that form at its first write and never returns to it).
func (s *IDSet) blockFrom(dst []int64, from int64, started bool) []int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	bi := 0
	if started {
		bi = max(s.blockOf(from), 0)
	}
	for ; bi < len(s.blocks) && len(dst) == 0; bi++ {
		b := &s.blocks[bi]
		id := b.first
		if !started || id >= from {
			dst = append(dst, id)
		}
		for off := 0; off < len(b.gaps); {
			g, k := readGap(b.gaps[off:])
			id += int64(g) // #nosec G115 -- wraps to the stored ID
			off += k
			if !started || id >= from {
				dst = append(dst, id)
			}
		}
	}
	return dst
}
