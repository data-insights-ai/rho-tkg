package tiered

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/maphash"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	snowflake "github.com/bds421/rho-snowflake-2026"
	badgerv4 "github.com/dgraph-io/badger/v4"

	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/badger"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// The adjacency in the order of valid start (Config.AdjacencyByValidStart).
//
// Every shard is a badger store that keeps a node's relationships in the
// order of (type, start, ID). A relationship held on an event shard that is
// not its endpoint's own shard (a relationship placed by mint) is listed, for
// that endpoint, in the global index under keyspace 'W': (direction, node,
// type, the window of its start, the window of the shard), no value. The
// entry is put before the row, pending and read at once, and the flush of the
// row writes it first, so no committed row lacks it; it is never
// deleted with the row: an entry no row backs (a crash between the two, a
// delete, a moved start, a dropped shard) costs a read one shard visit.
//
// The read merges two streams by (start, ID): the node's own shard, and the
// listed days in order, each day the merge of its shards, each gather clipped
// to the starts of its day. Only the listed shards are opened.

var _ storecontract.AdjacencyByValidStartCapability = (*Store)(nil)

const (
	dayEntryTag       = 'W'
	dayEntryPrefixLen = 1 + 1 + 8 + 2          // tag, direction, node, type
	dayEntrySize      = dayEntryPrefixLen + 16 // day, shard: 28 B
	// dayEntrySlots is the size of the table of entries last written (28 B a
	// slot: about 1 MiB).
	dayEntrySlots = 1 << 15
	// dayEntryPageMax is the most day entries one read of the index takes.
	dayEntryPageMax = 256
	// byStartPageMax is the most entries one gather on a shard takes.
	byStartPageMax = 256
)

// Starts outside [dayFirst, dayLast] are listed under a day before every day
// (math.MinInt64) or after every day (math.MaxInt64): the open start of an
// untimed relationship lies there.
var (
	dayFirst = types.Instant(time.Date(1, 1, 2, 0, 0, 0, 0, time.UTC).UnixMilli())
	dayLast  = types.Instant(time.Date(9999, 12, 30, 0, 0, 0, 0, time.UTC).UnixMilli())
)

func orderedInt64(v int64) uint64 { return uint64(v) ^ (1 << 63) } // #nosec G115 -- sign flip, reversed by unorderedInt64

func unorderedInt64(b uint64) int64 { return int64(b ^ (1 << 63)) } // #nosec G115 -- reverses orderedInt64

func dayEntryPrefix(incoming bool, node snowflake.ID, relType uint16) []byte {
	b := make([]byte, dayEntryPrefixLen, dayEntrySize)
	b[0] = dayEntryTag
	if incoming {
		b[1] = 1
	}
	binary.BigEndian.PutUint64(b[2:], uint64(node)) // #nosec G115 -- an ID's bits round-trip
	binary.BigEndian.PutUint16(b[10:], relType)
	return b
}

func dayEntryKey(prefix []byte, day, shard int64) []byte {
	b := append(make([]byte, 0, dayEntrySize), prefix...)
	b = binary.BigEndian.AppendUint64(b, orderedInt64(day))
	return binary.BigEndian.AppendUint64(b, orderedInt64(shard))
}

// parseDayEntry returns the day and the shard window of a day entry.
func parseDayEntry(k []byte) (day, shard int64, err error) {
	if len(k) != dayEntrySize {
		return 0, 0, fmt.Errorf("graph: global index: malformed day entry %x: %w", k, storecontract.ErrCorruptWire)
	}
	return unorderedInt64(binary.BigEndian.Uint64(k[dayEntryPrefixLen:])), unorderedInt64(binary.BigEndian.Uint64(k[dayEntryPrefixLen+8:])), nil
}

// dayOf is the day a start is listed under: the first instant of its window.
func (ts *Store) dayOf(start types.Instant) int64 {
	switch {
	case start < dayFirst:
		return math.MinInt64
	case start > dayLast:
		return math.MaxInt64
	}
	return shardWindowStart(time.UnixMilli(int64(start)).In(ts.shardLoc), ts.shardWindow).UnixMilli()
}

// daySpan is the closed range of the starts listed under day.
func (ts *Store) daySpan(day int64) (types.Instant, types.Instant) {
	switch day {
	case math.MinInt64:
		return math.MinInt64, dayFirst - 1
	case math.MaxInt64:
		return dayLast + 1, math.MaxInt64
	}
	end := shardWindowEnd(time.UnixMilli(day).In(ts.shardLoc), ts.shardWindow).UnixMilli()
	return max(types.Instant(day), dayFirst), min(types.Instant(end-1), dayLast)
}

// dayEntryTable remembers the day entries last put, so a repeat costs
// nothing: a fixed table, each slot one whole key.
type dayEntryTable struct {
	mu    sync.Mutex
	seed  maphash.Seed
	slots []([dayEntrySize]byte)
}

func (t *dayEntryTable) slot(k []byte) int {
	return int(maphash.Bytes(t.seed, k) % dayEntrySlots)
}

func (t *dayEntryTable) has(k []byte) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.slots != nil && bytes.Equal(t.slots[t.slot(k)][:], k)
}

func (t *dayEntryTable) add(k []byte) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.slots == nil {
		t.seed = maphash.MakeSeed()
		t.slots = make([]([dayEntrySize]byte), dayEntrySlots)
	}
	copy(t.slots[t.slot(k)][:], k)
}

func (t *dayEntryTable) reset() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.slots = nil
}

// The global index lists under keyspace 'T' each (direction, type) that has a
// day entry: the key 'T' direction type, made pending with the first such
// entry and before it, its bit set only after: no batch writes a day entry
// before its type's key, and a batch writes the type keys first. The key 'T'
// alone says the index lists them all; an index made before it did lists
// none, and every direction and type may have days. A read of a direction
// and type without days seeks no day entry.
const dayTypeTag = 'T'

func dayTypeKey(incoming bool, relType uint16) []byte {
	b := []byte{dayTypeTag, 0, 0, 0}
	if incoming {
		b[1] = 1
	}
	binary.BigEndian.PutUint16(b[2:], relType)
	return b
}

// dayTypeSet is the directions and types with a day entry, a bit each, and
// whether the index lists them.
type dayTypeSet struct {
	kept atomic.Bool
	bits [2][1 << 10]atomic.Uint64
}

func dayTypeBit(incoming bool, relType uint16) (int, int, uint64) {
	dir := 0
	if incoming {
		dir = 1
	}
	return dir, int(relType >> 6), 1 << (relType & 63)
}

// may reports whether the direction and type can have a day entry.
func (s *dayTypeSet) may(incoming bool, relType uint16) bool {
	return !s.kept.Load() || s.has(incoming, relType)
}

// has reports whether the bit of the direction and type is set.
func (s *dayTypeSet) has(incoming bool, relType uint16) bool {
	dir, w, b := dayTypeBit(incoming, relType)
	return s.bits[dir][w].Load()&b != 0
}

// add sets the bit of the direction and type.
func (s *dayTypeSet) add(incoming bool, relType uint16) {
	dir, w, b := dayTypeBit(incoming, relType)
	s.bits[dir][w].Or(b)
}

// reset clears every bit (Clear): the index holds no day entry.
func (s *dayTypeSet) reset() {
	for dir := range s.bits {
		for w := range s.bits[dir] {
			s.bits[dir][w].Store(0)
		}
	}
}

// load reads the listed directions and types from idx (nil: none). An index
// without the mark that holds no day entry gets the mark when writable is
// set; one that holds day entries without it is not listed.
func (s *dayTypeSet) load(idx *ownerIndex, writable bool) error {
	s.reset()
	s.kept.Store(false)
	if idx == nil {
		return nil
	}
	var marked, days bool
	err := idx.db.View(func(txn *badgerv4.Txn) error {
		opts := badgerv4.DefaultIteratorOptions
		opts.PrefetchValues = false
		opts.Prefix = []byte{dayTypeTag}
		it := txn.NewIterator(opts)
		for it.Rewind(); it.Valid(); it.Next() {
			k := it.Item().Key()
			switch len(k) {
			case 1:
				marked = true
			case 4:
				s.add(k[1] == 1, binary.BigEndian.Uint16(k[2:]))
			default:
				it.Close()
				return fmt.Errorf("graph: global index: malformed day type %x: %w", k, storecontract.ErrCorruptWire)
			}
		}
		it.Close()
		opts.Prefix = []byte{dayEntryTag}
		it = txn.NewIterator(opts)
		it.Rewind()
		days = it.Valid()
		it.Close()
		return nil
	})
	if err != nil {
		return fmt.Errorf("graph: load the day types: %w", err)
	}
	if !marked && !days && writable {
		if err := idx.db.Update(func(txn *badgerv4.Txn) error { return txn.Set([]byte{dayTypeTag}, nil) }); err != nil {
			return fmt.Errorf("graph: mark the day types: %w", err)
		}
		marked = true
	}
	s.kept.Store(marked)
	return nil
}

// writeDayEntries lists r, held on es (whose store is holder), under the day
// of its start for each endpoint holder does not hold, before r's row is
// written. Nothing when the store keeps no entries. endsOnRef: both ends were
// read on the reference shard, so the day shard holder holds neither.
func (ts *Store) writeDayEntries(r *types.Relationship, es *EventShard, holder *BadgerStore, endsOnRef bool) error {
	if !ts.adjByStart {
		return nil
	}
	day := ts.dayOf(ts.validAxis.Get().RelStart(r))
	shard := dayShardRef(es)
	var keys [][]byte
	for _, leg := range [2]struct {
		incoming bool
		node     snowflake.ID
	}{{false, r.StartNodeID().SnowflakeID()}, {true, r.EndNodeID().SnowflakeID()}} {
		if !endsOnRef && holder.HasNodeID(leg.node) {
			continue
		}
		if k := dayEntryKey(dayEntryPrefix(leg.incoming, leg.node, r.TypeToken().Value()), day, shard); !ts.dayEntries.has(k) {
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		return nil
	}
	var typeKeys [][]byte
	for _, k := range keys {
		if incoming, tok := k[1] == 1, binary.BigEndian.Uint16(k[10:]); !ts.dayTypes.has(incoming, tok) {
			typeKeys = append(typeKeys, dayTypeKey(incoming, tok))
		}
	}
	ts.ownerIdxMu.Lock()
	idx := ts.ownerIdx
	ts.ownerIdxMu.Unlock()
	if idx == nil {
		return fmt.Errorf("%w: the global index is not open", storecontract.ErrAdjacencyByValidStartUnsupported)
	}
	if f := ts.dayEntryFault; f != nil {
		if err := f(); err != nil {
			return err
		}
	}
	idx.pend.putDays(typeKeys, keys) // written and synced before the rows (syncOwnerIndexBeforeRows)
	for _, k := range typeKeys {
		ts.dayTypes.add(k[1] == 1, binary.BigEndian.Uint16(k[2:])) // after its key is pending: no writer skips the key before
	}
	for _, k := range keys {
		ts.dayEntries.add(k)
	}
	return nil
}

// writeDayEntriesOfReplace is writeDayEntries for a replace of r's row on
// holder, the event shard that holds it (nil: the reference shard or the
// archive, which list no day).
func (ts *Store) writeDayEntriesOfReplace(r *types.Relationship, holder *EventShard, store *BadgerStore) error {
	if holder == nil {
		return nil
	}
	return ts.writeDayEntries(r, holder, store, false)
}

// KeepsAdjacencyByValidStart is store.AdjacencyByValidStartCapability:
// whether the store keeps the entries (the reference shard's marker).
func (ts *Store) KeepsAdjacencyByValidStart() bool {
	if ts != nil && ts.streams != nil {
		return ts.home().KeepsAdjacencyByValidStart()
	}
	return ts.adjByStart
}

// ForEachAdjacentRelByValidStart is store.AdjacencyByValidStartCapability:
// the node's own shard and the shards of its listed days, merged by (start,
// ID). Each day entry visited counts one candidate, each closed shard opened
// one shard open before the open. fn runs with no shard checked out.
func (ts *Store) ForEachAdjacentRelByValidStart(nid types.NodeID, typeToken uint16, incoming bool, starts storecontract.ValidStartRange, descending bool, t *storecontract.ReadTally, fn func(*types.Relationship) bool) error {
	if ts != nil && ts.streams != nil {
		return ts.sEachByStart(nid, typeToken, incoming, starts, descending, t, false, func(_ *byStartRead, row badger.AdjacentByStartRow) bool { return fn(row.Rel) })
	}
	if err := ts.checkOpen(); err != nil {
		return err
	}
	if !ts.adjByStart {
		return storecontract.ErrAdjacencyByValidStartUnsupported
	}
	if typeToken == 0 {
		return fmt.Errorf("%w: a relationship type is required", storecontract.ErrAdjacencyByValidStartUnsupported)
	}
	if err := storecontract.ValidateNodeID(nid); err != nil {
		return err
	}
	if starts.From > starts.To {
		return nil
	}
	rd := &byStartRead{ts: ts, nid: nid, tok: typeToken, incoming: incoming, desc: descending, t: t}
	return rd.each(starts, func(row badger.AdjacentByStartRow) bool { return fn(row.Rel) })
}

// each hands fn the read's rows that start in starts, in its order, after
// starts.After when it is set.
func (rd *byStartRead) each(starts storecontract.ValidStartRange, fn func(badger.AdjacentByStartRow) bool) error {
	it := rd.iter(starts)
	if it == nil {
		return nil
	}
	for {
		src, err := it.head()
		if err != nil || src == nil {
			return err
		}
		if !fn(src.pop()) {
			return nil
		}
	}
}

// byStartIter is a read's two sources, the node's own shard and its listed days.
type byStartIter struct {
	rd   *byStartRead
	own  *byStartSource
	days *byStartDays
}

// iter is the read's sources of the rows that start in starts, after
// starts.After when it is set; nil when none can.
func (rd *byStartRead) iter(starts storecontract.ValidStartRange) *byStartIter {
	if p := starts.After; p != nil {
		// No day before the place's holds a row after it.
		if rd.desc {
			starts.To = min(starts.To, p.Start)
		} else {
			starts.From = max(starts.From, p.Start)
		}
		if starts.From > starts.To {
			return nil
		}
	}
	return &byStartIter{rd: rd, own: &byStartSource{starts: starts}, days: &byStartDays{starts: starts, prefix: dayEntryPrefix(rd.incoming, rd.nid.SnowflakeID(), rd.tok)}}
}

// head is the source holding the next row in the read's order, nil when none is left.
func (it *byStartIter) head() (*byStartSource, error) {
	a, err := it.own.head(it.rd)
	if err != nil {
		return nil, err
	}
	b, err := it.days.head(it.rd)
	if err != nil {
		return nil, err
	}
	switch {
	case a == nil:
		return b, nil
	case b != nil && it.rd.before(b.row(), a.row()):
		return b, nil
	}
	return a, nil
}

// byStartRead is one read's node, type, direction, order and tally.
type byStartRead struct {
	ts       *Store
	nid      types.NodeID
	tok      uint16
	incoming bool
	desc     bool
	t        *storecontract.ReadTally
	// named is set by ForEachAdjacentEnd: the entries of the current day that
	// were taken from the index, by relationship.
	named map[types.RelID]storecontract.AdjacentEnd
}

// before reports whether row a comes before row b in the read's order.
func (rd *byStartRead) before(a, b badger.AdjacentByStartRow) bool {
	c := a.Start < b.Start || a.Start == b.Start && a.Rel.ID() < b.Rel.ID()
	return c != rd.desc
}

// byStartSource is one shard's rows of the read inside starts, gathered 1,
// 2, 4, ... at a time; es nil is the node's own shard.
type byStartSource struct {
	es     *EventShard
	starts storecontract.ValidStartRange
	after  *badger.AdjacentByStartPos
	page   int
	rows   []badger.AdjacentByStartRow
	done   bool
}

func (s *byStartSource) row() badger.AdjacentByStartRow { return s.rows[0] }

func (s *byStartSource) pop() badger.AdjacentByStartRow {
	r := s.rows[0]
	s.rows = s.rows[1:]
	return r
}

// head returns s when it has a row left, gathering the next ones when its
// rows ran out; nil when the shard has no more.
func (s *byStartSource) head(rd *byStartRead) (*byStartSource, error) {
	if len(s.rows) == 0 && !s.done {
		s.page = min(max(2*s.page, 1), byStartPageMax)
		store, release, err := s.checkout(rd)
		if err != nil {
			return nil, err
		}
		if store == nil {
			s.done = true
			return nil, nil
		}
		s.rows, s.after, err = store.GatherAdjacentByValidStart(rd.nid, rd.tok, rd.incoming, s.starts, rd.desc, s.after, s.page, rd.t, s.rows[:0])
		release()
		if err != nil {
			return nil, err
		}
		s.done = s.after == nil
	}
	if len(s.rows) == 0 {
		return nil, nil
	}
	return s, nil
}

// checkout pins the source's shard: the node's own, ErrNodeNotFound when it
// does not hold the node, or the listed event shard, its open charged before
// it.
func (s *byStartSource) checkout(rd *byStartRead) (*BadgerStore, func(), error) {
	if s.es != nil {
		return s.es.checkoutBudgeted(rd.ts, rd.t)
	}
	move := rd.ts.lockMoveRead() // route and read see the row on one shard
	store, checkin, err := rd.ts.shardForNodeIDReadOpens(rd.nid, rd.t)
	if err != nil {
		move.unlock()
		return nil, nil, err
	}
	if !rd.ts.isForeign(rd.nid.SnowflakeID()) && !store.HasNodeID(rd.nid.SnowflakeID()) { // as badger, each gather tests the node
		checkin()
		move.unlock()
		return nil, nil, ErrNodeNotFound
	}
	return store, func() {
		checkin()
		move.unlock()
	}, nil
}

// byStartDays is the stream of the node's listed days: the day entries read
// from the global index in the read's order, a day at a time, and the
// current day's shards.
type byStartDays struct {
	starts  storecontract.ValidStartRange
	prefix  []byte
	after   []byte // the last entry read; nil before the first
	page    int
	pending [][2]int64 // entries read and not yet a source: (day, shard)
	end     bool       // the index holds no more entries in the range
	day     int64      // the current day
	cur     []*byStartSource
}

// head returns the current day's source with the first row in the read's
// order, moving on to the next listed day while the current one has none.
func (d *byStartDays) head(rd *byStartRead) (*byStartSource, error) {
	for {
		var best *byStartSource
		for _, s := range d.cur {
			h, err := s.head(rd)
			if err != nil {
				return nil, err
			}
			if h != nil && (best == nil || rd.before(h.row(), best.row())) {
				best = h
			}
		}
		if best != nil {
			return best, nil
		}
		if more, err := d.nextDay(rd); err != nil || !more {
			return nil, err
		}
	}
}

// nextDay makes the sources of the next listed day; false when none is left.
// A day's entries are read to the first entry of another day, kept for the
// next call. An entry whose shard is no longer in the catalog is passed over.
func (d *byStartDays) nextDay(rd *byStartRead) (bool, error) {
	d.cur = d.cur[:0]
	clear(rd.named)
	for {
		if len(d.pending) == 0 {
			if d.end {
				return len(d.cur) > 0, nil
			}
			if err := d.read(rd); err != nil {
				return false, err
			}
			continue
		}
		e := d.pending[0]
		if len(d.cur) > 0 && e[0] != d.day {
			return true, nil
		}
		d.pending = d.pending[1:]
		es := rd.ts.eventShardOfWindow(e[1])
		if es == nil {
			continue
		}
		lo, hi := rd.ts.daySpan(e[0])
		src := &byStartSource{es: es, starts: storecontract.ValidStartRange{From: max(lo, d.starts.From), To: min(hi, d.starts.To), After: d.starts.After}}
		if rd.named != nil && es.currentTier() == TierCold {
			if err := rd.namedSource(d.prefix, e[0], e[1], es, src); err != nil {
				return false, err
			}
		}
		d.cur = append(d.cur, src)
		d.day = e[0]
	}
}

// read takes the next page of day entries (2, 4, ... at most dayEntryPageMax)
// from the global index, its pending entries merged in key order with its
// store's, each counted as one candidate.
func (d *byStartDays) read(rd *byStartRead) error {
	d.page = min(max(2*d.page, 2), dayEntryPageMax)
	if !rd.ts.dayTypes.may(rd.incoming, rd.tok) {
		d.end = true // no relationship of the type was ever held away from its endpoints
		return nil
	}
	rd.ts.ownerIdxMu.Lock()
	idx := rd.ts.ownerIdx
	rd.ts.ownerIdxMu.Unlock()
	if idx == nil {
		d.end = true // no relationship was ever held away from its endpoints
		return nil
	}
	first, last := rd.ts.dayOf(d.starts.From), rd.ts.dayOf(d.starts.To)
	seek := d.after
	if seek == nil {
		seek = dayEntryKey(d.prefix, first, math.MinInt64)
		if rd.desc {
			seek = dayEntryKey(d.prefix, last, math.MaxInt64)
		}
	}
	// ahead reports whether key a comes before key b in the read's order; a key is not ahead of itself.
	ahead := func(a, b []byte) bool {
		if rd.desc {
			return bytes.Compare(a, b) > 0
		}
		return bytes.Compare(a, b) < 0
	}
	// The pending entries are read first, from the read's position on: an
	// entry leaves them only once the store holds it.
	pend := idx.pend.dayKeys(d.prefix)
	if rd.desc {
		slices.Reverse(pend)
	}
	for len(pend) > 0 && (d.after != nil && !ahead(d.after, pend[0]) || d.after == nil && ahead(pend[0], seek)) {
		pend = pend[1:]
	}
	n := 0
	// take adds entry k to the page; false when the page is full or k lies
	// past the read's days.
	take := func(k []byte) (bool, error) {
		day, shard, err := parseDayEntry(k)
		if err != nil {
			return false, err
		}
		if !rd.desc && day > last || rd.desc && day < first {
			d.end = true
			return false, nil
		}
		if n == d.page {
			return false, nil
		}
		if err := rd.t.Candidates(1); err != nil {
			return false, err
		}
		d.pending = append(d.pending, [2]int64{day, shard})
		d.after = append(d.after[:0], k...)
		n++
		return true, nil
	}
	if h := rd.ts.daySeekHook; h != nil {
		h()
	}
	err := idx.read(func(txn *badgerv4.Txn) error {
		opts := badgerv4.DefaultIteratorOptions
		opts.PrefetchValues = false
		opts.Prefix = d.prefix
		opts.Reverse = rd.desc
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Seek(seek); ; it.Next() {
			var k []byte
			if it.Valid() && bytes.HasPrefix(it.Item().Key(), d.prefix) {
				k = it.Item().Key()
				if d.after != nil && bytes.Equal(k, d.after) {
					continue
				}
			}
			for len(pend) > 0 && (k == nil || !ahead(k, pend[0])) {
				p := pend[0]
				pend = pend[1:]
				if k != nil && bytes.Equal(p, k) {
					continue // the store holds it too
				}
				if more, err := take(p); err != nil || !more {
					return err
				}
			}
			if k == nil {
				d.end = true
				return nil
			}
			if more, err := take(k); err != nil || !more {
				return err
			}
		}
	})
	if err != nil {
		return fmt.Errorf("graph: read the days of a node: %w", err)
	}
	return nil
}

// eventShardOfWindow returns the event shard a day entry's shard names
// (dayShardRef): its window's part, nil when the catalog has none.
func (ts *Store) eventShardOfWindow(ref int64) *EventShard {
	ms, part := splitDayShardRef(ref)
	ts.mu.RLock()
	defer ts.mu.RUnlock()
	es := shardWindowFor(ts.shardIndex, time.UnixMilli(ms))
	if es == nil || es.timeStart.UnixMilli() != ms {
		return nil
	}
	return partOfShardLocked(es, part)
}
