package tiered

import (
	"bytes"
	"cmp"
	crand "crypto/rand"
	"encoding/binary"
	"fmt"
	"math"
	"slices"

	snowflake "github.com/bds421/rho-snowflake-2026"
	badgerv4 "github.com/dgraph-io/badger/v4"

	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/badger"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// Named days (ForEachAdjacentEnd).
//
// A day entry says on which day and shard a node has relationships of a
// type; the read opens that shard for the rows. When ForEachAdjacentEnd
// reaches a cold shard through a day entry, it names the node's relationships
// of that day in the global index, keyspace 'X': (direction, node, type,
// start, ID) -> the other end, and marks the day entry with the naming. The
// next read takes the entries and opens no shard.
//
// A mark is trusted while nothing can have changed the rows it was made
// from: it holds this open's number (nameSession) and the shard's writeEpoch,
// which every writable checkout of the cold shard raises once its handle is
// writable, before a row can change, and every change of its tier raises.
// The naming reads the epoch with the handle under the shard's lock and names
// only from a read-only handle, so a writer's raise comes after every epoch a
// mark can hold, also one read while the writer waited for the handle's
// readers. A mark that is not trusted costs the read the shard, as
// without it, and the day is named again. The entries of a naming carry its
// number, so those an earlier naming left are passed over.

var _ storecontract.AdjacentEndsCapability = (*Store)(nil)

const (
	edgeEntryTag  = 'X'
	edgeEntrySize = dayEntryPrefixLen + 16 // start, ID: 28 B
	// edgeEntryValueSize is the other end, the flags, the open's number and
	// the naming's number.
	edgeEntryValueSize = 8 + 1 + 8 + 8
	dayMarkSize        = 8 + 8 + 8 + 4 // the open's number, the shard's writeEpoch, the naming's number, the entries
	// namedDayMax is the most relationships of one node, type and day a
	// naming takes; a day with more is marked as not named.
	namedDayMax     = 64
	dayMarkTooMany  = math.MaxUint32
	edgeEntryClosed = 1 // flag: the relationship's transaction time has ended or it is deleted
)

// newNameSession is a store open's number.
func newNameSession() uint64 {
	var b [8]byte
	_, _ = crand.Read(b[:])
	return binary.BigEndian.Uint64(b[:])
}

// edgeEnd is a pending edge entry.
type edgeEnd struct {
	key   [edgeEntrySize]byte
	value [edgeEntryValueSize]byte
}

func edgeEntryPrefix(incoming bool, node snowflake.ID, relType uint16) []byte {
	b := dayEntryPrefix(incoming, node, relType)
	b[0] = edgeEntryTag
	return b
}

func edgeEntryKey(prefix []byte, start int64, rel uint64) []byte {
	b := append(make([]byte, 0, edgeEntrySize), prefix...)
	b = binary.BigEndian.AppendUint64(b, orderedInt64(start))
	return binary.BigEndian.AppendUint64(b, rel)
}

// parseEdgeEntry returns the relationship an edge entry names and the open
// and naming that wrote it.
func parseEdgeEntry(k, v []byte) (end storecontract.AdjacentEnd, session, gen uint64, err error) {
	if len(k) != edgeEntrySize || len(v) != edgeEntryValueSize {
		return end, 0, 0, fmt.Errorf("graph: global index: malformed edge entry %x: %w", k, storecontract.ErrCorruptWire)
	}
	return storecontract.AdjacentEnd{
		Rel:    types.RelID(binary.BigEndian.Uint64(k[dayEntryPrefixLen+8:])),
		Start:  types.Instant(unorderedInt64(binary.BigEndian.Uint64(k[dayEntryPrefixLen:]))),
		Other:  types.NodeID(binary.BigEndian.Uint64(v)),
		Closed: v[8]&edgeEntryClosed != 0,
	}, binary.BigEndian.Uint64(v[9:]), binary.BigEndian.Uint64(v[17:]), nil
}

func (e *ownerEntries) putEnd(end edgeEnd) {
	if e.ends == nil {
		e.ends = make(map[string][]edgeEnd)
	}
	p := string(end.key[:dayEntryPrefixLen])
	list := e.ends[p]
	i, found := slices.BinarySearchFunc(list, end, func(a, b edgeEnd) int { return bytes.Compare(a.key[:], b.key[:]) })
	if found {
		list[i] = end
		return
	}
	e.ends[p] = slices.Insert(list, i, end)
	e.n++
}

// ends returns the pending edge entries under prefix in key order, the
// newest of a key.
func (p *ownerPending) ends(prefix []byte) []edgeEnd {
	p.mu.RLock()
	defer p.mu.RUnlock()
	var out []edgeEnd
	for _, e := range []*ownerEntries{&p.cur, p.batch} {
		if e != nil {
			out = append(out, e.ends[string(prefix)]...)
		}
	}
	slices.SortStableFunc(out, func(a, b edgeEnd) int { return bytes.Compare(a.key[:], b.key[:]) })
	return slices.CompactFunc(out, func(a, b edgeEnd) bool { return a.key == b.key })
}

// putNaming makes a naming pending: its entries and the mark on its day entry.
func (p *ownerPending) putNaming(ends []edgeEnd, dayKey, mark []byte) {
	p.mu.Lock()
	for _, end := range ends {
		p.cur.putEnd(end)
	}
	p.cur.putClaim(string(dayKey), mark)
	p.mu.Unlock()
}

// size is the number of pending entries not yet in a batch.
func (p *ownerPending) size() int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.cur.n
}

// dayMark is the mark on a day entry.
type dayMark struct {
	session, epoch, gen uint64
	n                   uint32
}

func (m dayMark) bytes() []byte {
	b := binary.BigEndian.AppendUint64(make([]byte, 0, dayMarkSize), m.session)
	b = binary.BigEndian.AppendUint64(b, m.epoch)
	b = binary.BigEndian.AppendUint64(b, m.gen)
	return binary.BigEndian.AppendUint32(b, m.n)
}

// dayMarkOf reads the mark of the day entry key, the pending one first; ok
// false when the entry carries none.
func (idx *ownerIndex) dayMarkOf(key []byte) (m dayMark, ok bool, err error) {
	v, pending := idx.pend.claim(key)
	if !pending {
		err = idx.db.View(func(txn *badgerv4.Txn) error {
			item, err := txn.Get(key)
			if err != nil {
				return err
			}
			v, err = item.ValueCopy(nil)
			return err
		})
		if err != nil && err != badgerv4.ErrKeyNotFound { //nolint:errorlint // badger returns the sentinel itself
			return m, false, fmt.Errorf("graph: read a day entry's mark: %w", err)
		}
	}
	if len(v) != dayMarkSize {
		return m, false, nil
	}
	return dayMark{binary.BigEndian.Uint64(v), binary.BigEndian.Uint64(v[8:]), binary.BigEndian.Uint64(v[16:]), binary.BigEndian.Uint32(v[24:])}, true, nil
}

// KeepsAdjacentEnds is store.AdjacentEndsCapability: the door needs the day
// entries.
func (ts *Store) KeepsAdjacentEnds() bool {
	if ts != nil && ts.streams != nil {
		return ts.home().KeepsAdjacentEnds()
	}
	return ts.adjByStart
}

// ForEachAdjacentEnd is store.AdjacentEndsCapability: the read of
// ForEachAdjacentRelByValidStart, each row as its ID, start and other end,
// with a cold shard's day taken from its edge entries when it is named, and
// named when it is not.
func (ts *Store) ForEachAdjacentEnd(nid types.NodeID, typeToken uint16, incoming bool, starts storecontract.ValidStartRange, descending bool, t *storecontract.ReadTally, fn func(storecontract.AdjacentEnd) bool) error {
	if ts != nil && ts.streams != nil {
		return ts.sEachByStart(nid, typeToken, incoming, starts, descending, t, true, func(rd *byStartRead, row badger.AdjacentByStartRow) bool {
			if end, ok := rd.named[row.Rel.ID()]; ok {
				return fn(end)
			}
			return fn(storecontract.AdjacentEndOf(row.Rel, row.Start, incoming))
		})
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
	rd := &byStartRead{ts: ts, nid: nid, tok: typeToken, incoming: incoming, desc: descending, t: t, named: map[types.RelID]storecontract.AdjacentEnd{}}
	return rd.each(starts, func(row badger.AdjacentByStartRow) bool {
		if end, ok := rd.named[row.Rel.ID()]; ok {
			return fn(end)
		}
		return fn(storecontract.AdjacentEndOf(row.Rel, row.Start, incoming))
	})
}

// namedSource makes src, the source of the day entry (day, shard) on the cold
// shard es, answer from the day's edge entries: those of a trusted mark, or
// those it writes now from the shard's rows. It leaves src as it is when the
// day cannot be named: the shard's handle is writable, or the node has more
// than namedDayMax relationships there.
func (rd *byStartRead) namedSource(prefix []byte, day, shard int64, es *EventShard, src *byStartSource) error {
	ts := rd.ts
	ts.ownerIdxMu.Lock()
	idx := ts.ownerIdx
	ts.ownerIdxMu.Unlock()
	if idx == nil {
		return nil
	}
	dayKey := dayEntryKey(prefix, day, shard)
	lo, hi := ts.daySpan(day)
	span := storecontract.ValidStartRange{From: lo, To: hi}
	edgePrefix := edgeEntryPrefix(rd.incoming, rd.nid.SnowflakeID(), rd.tok)
	if err := rd.t.Candidates(1); err != nil {
		return err
	}
	mark, ok, err := idx.dayMarkOf(dayKey)
	if err != nil {
		return err
	}
	if ok && mark.session == ts.nameSession && mark.epoch != es.writeEpoch.Load() {
		ts.namedDayStale.Add(1)
	}
	if ok && mark.session == ts.nameSession && mark.epoch == es.writeEpoch.Load() {
		if mark.n == dayMarkTooMany {
			ts.namedDayTooMany.Add(1)
			return nil
		}
		ends, err := idx.namedEnds(edgePrefix, span, ts.nameSession, mark.gen, rd.t)
		if err != nil {
			return err
		}
		if len(ends) == int(mark.n) {
			ts.namedDayReads.Add(1)
			rd.load(src, ends)
			return nil
		}
	}
	store, release, err := es.checkoutBudgeted(ts, rd.t)
	if err != nil {
		return err
	}
	defer release()
	if store == nil {
		return nil
	}
	es.shardMu.Lock()
	readOnly, epoch := es.store == store && es.storeRO && es.currentTier() == TierCold, es.writeEpoch.Load()
	es.shardMu.Unlock()
	if !readOnly {
		ts.namedDayWritable.Add(1)
		return nil
	}
	rows, more, err := store.GatherAdjacentByValidStart(rd.nid, rd.tok, rd.incoming, span, false, nil, namedDayMax+1, rd.t, nil)
	if err != nil {
		return err
	}
	if h := ts.nameGatheredHook; h != nil {
		h()
	}
	m := dayMark{session: ts.nameSession, epoch: epoch, gen: ts.nameGen.Add(1), n: dayMarkTooMany}
	if more != nil || len(rows) > namedDayMax {
		ts.namedDayTooMany.Add(1)
		idx.pend.putNaming(nil, dayKey, m.bytes())
		return nil
	}
	m.n = uint32(len(rows)) // #nosec G115 -- at most namedDayMax
	pending := make([]edgeEnd, len(rows))
	ends := make([]storecontract.AdjacentEnd, len(rows))
	for i, row := range rows {
		ends[i] = storecontract.AdjacentEndOf(row.Rel, row.Start, rd.incoming)
		copy(pending[i].key[:], edgeEntryKey(edgePrefix, int64(row.Start), uint64(row.Rel.ID()))) // #nosec G115 -- an ID's bits round-trip
		v := pending[i].value[:0]
		v = binary.BigEndian.AppendUint64(v, uint64(ends[i].Other)) // #nosec G115 -- an ID's bits round-trip
		if ends[i].Closed {
			v = append(v, edgeEntryClosed)
		} else {
			v = append(v, 0)
		}
		v = binary.BigEndian.AppendUint64(v, m.session)
		binary.BigEndian.AppendUint64(v, m.gen)
	}
	idx.pend.putNaming(pending, dayKey, m.bytes())
	ts.namedDays.Add(1)
	if idx.pend.size() >= dayEntrySlots {
		if err := ts.writePending(idx); err != nil {
			return err
		}
	}
	rd.load(src, ends)
	return nil
}

// load gives src the entries of its day that start in its range and come
// after its place, in the read's order, as its only rows.
func (rd *byStartRead) load(src *byStartSource, ends []storecontract.AdjacentEnd) {
	src.rows, src.done = src.rows[:0], true
	for _, e := range ends {
		if e.Start < src.starts.From || e.Start > src.starts.To {
			continue
		}
		if p := src.starts.After; p != nil {
			if c := cmp.Or(cmp.Compare(e.Start, p.Start), cmp.Compare(e.Rel, p.Rel)); c == 0 || (c < 0) != rd.desc {
				continue // at or before the place
			}
		}
		start, end := rd.nid, e.Other
		if rd.incoming {
			start, end = e.Other, rd.nid
		}
		rd.named[e.Rel] = e
		src.rows = append(src.rows, badger.AdjacentByStartRow{Start: e.Start, Rel: types.NewRelationship(e.Rel, rd.tok, start, end)})
	}
	if rd.desc {
		slices.Reverse(src.rows)
	}
}

// namedEnds returns the edge entries under prefix that start in span and
// were written by the naming gen of the open session, in key order, the
// pending entries merged with the store's; each entry visited is one
// candidate.
func (idx *ownerIndex) namedEnds(prefix []byte, span storecontract.ValidStartRange, session, gen uint64, t *storecontract.ReadTally) ([]storecontract.AdjacentEnd, error) {
	lo, hi := edgeEntryKey(prefix, int64(span.From), 0), edgeEntryKey(prefix, int64(span.To), math.MaxUint64)
	var out []storecontract.AdjacentEnd
	take := func(k, v []byte) error {
		if err := t.Candidates(1); err != nil {
			return err
		}
		end, s, g, err := parseEdgeEntry(k, v)
		if err == nil && s == session && g == gen {
			out = append(out, end)
		}
		return err
	}
	pend := idx.pend.ends(prefix)
	for len(pend) > 0 && bytes.Compare(pend[0].key[:], lo) < 0 {
		pend = pend[1:]
	}
	err := idx.db.View(func(txn *badgerv4.Txn) error {
		opts := badgerv4.DefaultIteratorOptions
		opts.Prefix = prefix
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Seek(lo); ; it.Next() {
			var k, v []byte
			if it.Valid() && bytes.Compare(it.Item().Key(), hi) <= 0 {
				k = it.Item().Key()
				var err error
				if v, err = it.Item().ValueCopy(nil); err != nil {
					return err
				}
			}
			for len(pend) > 0 && bytes.Compare(pend[0].key[:], hi) <= 0 && (k == nil || bytes.Compare(pend[0].key[:], k) <= 0) {
				p := pend[0]
				pend = pend[1:]
				if k != nil && bytes.Equal(p.key[:], k) {
					v = p.value[:] // the pending entry is the newer one
					continue
				}
				if err := take(p.key[:], p.value[:]); err != nil {
					return err
				}
			}
			if k == nil {
				return nil
			}
			if err := take(k, v); err != nil {
				return err
			}
		}
	})
	if err != nil {
		return nil, fmt.Errorf("graph: read the edge entries of a node: %w", err)
	}
	return out, nil
}
