package tiered

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"slices"

	snowflake "github.com/bds421/rho-snowflake-2026"
	badgerv4 "github.com/dgraph-io/badger/v4"

	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// Edge entries (Config.EdgeEntryTypes).
//
// A relationship of a listed type that gets a day entry for an endpoint is
// also named for that endpoint in the global index, under keyspace 'X':
// (direction, node, type, start, ID) -> the node at its other end. The entry
// is put with the day entry, before the row. A read of a node's relationships
// of a listed type by start is answered from the entries alone: it opens no
// shard.

var _ storecontract.AdjacentEndsCapability = (*Store)(nil)

const (
	edgeEntryTag  = 'X'
	edgeEntrySize = dayEntryPrefixLen + 16 // start, ID: 28 B
)

// edgeEnd is a pending edge entry: its key and the other end.
type edgeEnd struct {
	key   [edgeEntrySize]byte
	other [8]byte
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

// parseEdgeEntry returns the relationship an edge entry names.
func parseEdgeEntry(k, v []byte) (storecontract.AdjacentEnd, error) {
	if len(k) != edgeEntrySize || len(v) != 8 {
		return storecontract.AdjacentEnd{}, fmt.Errorf("graph: global index: malformed edge entry %x: %w", k, storecontract.ErrCorruptWire)
	}
	return storecontract.AdjacentEnd{
		Rel:   types.RelID(binary.BigEndian.Uint64(k[dayEntryPrefixLen+8:])),
		Start: types.Instant(unorderedInt64(binary.BigEndian.Uint64(k[dayEntryPrefixLen:]))),
		Other: types.NodeID(binary.BigEndian.Uint64(v)),
	}, nil
}

// edgeEntryTyped reports whether relationships of the type get edge entries.
func (ts *Store) edgeEntryTyped(typeToken uint16) bool {
	if len(ts.edgeEntryTypes) == 0 {
		return false
	}
	reg := ts.relTypeNames.Load()
	if reg == nil {
		return false
	}
	_, ok := ts.edgeEntryTypes[reg.Resolve(typeToken)]
	return ok
}

func (e *ownerEntries) putEnd(end edgeEnd) {
	if e.ends == nil {
		e.ends = make(map[string][]edgeEnd)
	}
	p := string(end.key[:dayEntryPrefixLen])
	list := e.ends[p]
	i, found := slices.BinarySearchFunc(list, end, func(a, b edgeEnd) int { return bytes.Compare(a.key[:], b.key[:]) })
	if found {
		return
	}
	e.ends[p] = slices.Insert(list, i, end)
	e.n++
}

// putEnds makes the edge entries pending.
func (p *ownerPending) putEnds(ends []edgeEnd) {
	p.mu.Lock()
	for _, end := range ends {
		p.cur.putEnd(end)
	}
	p.mu.Unlock()
}

// ends returns the pending edge entries under prefix in key order.
func (p *ownerPending) ends(prefix []byte) []edgeEnd {
	p.mu.RLock()
	defer p.mu.RUnlock()
	var out []edgeEnd
	for _, e := range []*ownerEntries{&p.cur, p.batch} {
		if e != nil {
			out = append(out, e.ends[string(prefix)]...)
		}
	}
	slices.SortFunc(out, func(a, b edgeEnd) int { return bytes.Compare(a.key[:], b.key[:]) })
	return slices.CompactFunc(out, func(a, b edgeEnd) bool { return a.key == b.key })
}

// KeepsAdjacentEnds is store.AdjacentEndsCapability: whether relationships of
// the type are named in edge entries.
func (ts *Store) KeepsAdjacentEnds(typeToken uint16) bool {
	return ts.adjByStart && ts.edgeEntryTyped(typeToken)
}

// ForEachAdjacentEnd is store.AdjacentEndsCapability: the node's edge entries
// of the type whose start lies in starts, read from the global index in pages
// of 2, 4, ... at most dayEntryPageMax, each entry one candidate. fn runs
// outside the index's read.
func (ts *Store) ForEachAdjacentEnd(nid types.NodeID, typeToken uint16, incoming bool, starts storecontract.ValidStartRange, descending bool, t *storecontract.ReadTally, fn func(storecontract.AdjacentEnd) bool) error {
	if err := ts.checkOpen(); err != nil {
		return err
	}
	if !ts.KeepsAdjacentEnds(typeToken) {
		return storecontract.ErrAdjacentEndsUnsupported
	}
	if err := storecontract.ValidateNodeID(nid); err != nil {
		return err
	}
	if starts.From > starts.To {
		return nil
	}
	ts.ownerIdxMu.Lock()
	idx := ts.ownerIdx
	ts.ownerIdxMu.Unlock()
	if idx == nil {
		return nil // no relationship was ever held away from its endpoints
	}
	prefix := edgeEntryPrefix(incoming, nid.SnowflakeID(), typeToken)
	var after []byte
	for page := 2; ; page = min(2*page, dayEntryPageMax) {
		ends, more, err := idx.readEnds(prefix, starts, descending, after, page, t)
		if err != nil {
			return err
		}
		for _, e := range ends {
			if !fn(e) {
				return nil
			}
		}
		if !more {
			return nil
		}
		last := ends[len(ends)-1]
		after = edgeEntryKey(prefix, int64(last.Start), uint64(last.Rel)) // #nosec G115 -- an ID's bits round-trip
	}
}

// readEnds takes the next page of edge entries under prefix after the entry
// after (nil: from the range's first), the pending entries merged in key
// order with the store's; more reports a full page.
func (idx *ownerIndex) readEnds(prefix []byte, starts storecontract.ValidStartRange, desc bool, after []byte, page int, t *storecontract.ReadTally) (out []storecontract.AdjacentEnd, more bool, err error) {
	lo, hi := edgeEntryKey(prefix, int64(starts.From), 0), edgeEntryKey(prefix, int64(starts.To), math.MaxUint64)
	seek := after
	if seek == nil {
		seek = lo
		if desc {
			seek = hi
		}
	}
	// ahead reports whether key a comes before key b in the read's order.
	ahead := func(a, b []byte) bool { return (bytes.Compare(a, b) < 0) != desc }
	pend := idx.pend.ends(prefix)
	if desc {
		slices.Reverse(pend)
	}
	for len(pend) > 0 && (after != nil && !ahead(after, pend[0].key[:]) || after == nil && ahead(pend[0].key[:], seek)) {
		pend = pend[1:]
	}
	// take adds the entry to the page; false when the page is full or the
	// entry lies past the range.
	take := func(k, v []byte) (bool, error) {
		if bytes.Compare(k, lo) < 0 || bytes.Compare(k, hi) > 0 {
			return false, nil
		}
		if len(out) == page {
			more = true
			return false, nil
		}
		if err := t.Candidates(1); err != nil {
			return false, err
		}
		end, err := parseEdgeEntry(k, v)
		if err != nil {
			return false, err
		}
		out = append(out, end)
		return true, nil
	}
	err = idx.db.View(func(txn *badgerv4.Txn) error {
		opts := badgerv4.DefaultIteratorOptions
		opts.Prefix = prefix
		opts.Reverse = desc
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Seek(seek); ; it.Next() {
			var k, v []byte
			if it.Valid() && bytes.HasPrefix(it.Item().Key(), prefix) {
				k = it.Item().Key()
				if after != nil && bytes.Equal(k, after) {
					continue
				}
				var err error
				if v, err = it.Item().ValueCopy(nil); err != nil {
					return err
				}
			}
			for len(pend) > 0 && (k == nil || !ahead(k, pend[0].key[:])) {
				p := pend[0]
				pend = pend[1:]
				if k != nil && bytes.Equal(p.key[:], k) {
					continue // the store holds it too
				}
				if ok, err := take(p.key[:], p.other[:]); err != nil || !ok {
					return err
				}
			}
			if k == nil {
				return nil
			}
			if ok, err := take(k, v); err != nil || !ok {
				return err
			}
		}
	})
	if err != nil {
		return nil, false, fmt.Errorf("graph: read the edge entries of a node: %w", err)
	}
	return out, more, nil
}
