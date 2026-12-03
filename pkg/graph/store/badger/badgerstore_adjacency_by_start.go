package badger

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"sort"

	badgerv4 "github.com/dgraph-io/badger/v4"

	indexpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/index"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/storeutil"
	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// The adjacency in the order of valid start (Config.AdjacencyByValidStart).
//
// Each live relationship has two entries beside its OutKey and InKey:
// KeyOutByStart at its start node and KeyInByStart at its end node, keyed
// (node, type, start, ID) with the start of the row on the store's valid axis
// (ValidAxis.RelStart). They are written and deleted in the row's batch, so a
// flush commits a row and its entries together (docs/badger.md section 7 rule
// 1); a replace that moves the start deletes the old pair and sets the new one.
// The write buffer lists them under their (tag, node, type) prefix in key
// order (putPendingLocked), so a read takes its range by binary search. The
// read (ForEachAdjacentRelByValidStart) gathers 1, 2, 4, ... entries, at most
// adjacentByStartPageMax, each gather in one read transaction whose iterator
// has the (tag, node, type) prefix, merged with the buffered entries.

var _ storecontract.AdjacencyByValidStartCapability = (*Store)(nil)

// adjacentByStartPageMax is the most entries one gather takes.
const adjacentByStartPageMax = 256

// openAdjacencyByValidStart decides at open whether the store keeps the
// entries: its marker decides. Without the marker the option on a store that
// holds a relationship row is refused; on one that holds none a writable open
// writes the marker and raises the format marker with it. A marked store's
// format marker is raised when a crash in Clear left it lower. It returns
// whether the store keeps the entries and the format marker on disk.
func openAdjacencyByValidStart(db *badgerv4.DB, option, readOnly bool, formatMarker uint16, tally *storecontract.ReadTally) (bool, uint16, error) {
	const want = storepkg.AdjacencyByValidStartStoreFormatVersion
	var marked, hasRel bool
	err := db.View(func(txn *badgerv4.Txn) error {
		_, err := txn.Get(storepkg.AdjacencyByValidStartKey)
		switch {
		case err == nil:
			marked = true
			return nil
		case !errors.Is(err, badgerv4.ErrKeyNotFound):
			return err
		case !option:
			return nil
		}
		opts := badgerv4.DefaultIteratorOptions
		opts.PrefetchValues = false
		opts.Prefix = []byte{storepkg.KeyRel}
		it := txn.NewIterator(opts)
		defer it.Close()
		it.Rewind()
		hasRel = it.Valid()
		return nil
	})
	if err != nil {
		return false, 0, fmt.Errorf("graph: adjacency by valid start marker: %w", err)
	}
	if !marked && !option {
		return false, formatMarker, nil
	}
	if !marked && hasRel {
		return false, 0, fmt.Errorf("%w: the store holds relationships written without the entries", storecontract.ErrAdjacencyByValidStartUnsupported)
	}
	if readOnly || (marked && formatMarker >= want) {
		return true, formatMarker, nil
	}
	if err := tally.RefuseUnsupported(); err != nil {
		return false, 0, err
	}
	if err := db.Update(func(txn *badgerv4.Txn) error {
		return errors.Join(txn.Set(storepkg.AdjacencyByValidStartKey, []byte{1}),
			txn.Set(storepkg.WireFormatVersionKey, formatMarkerValue(max(formatMarker, want))))
	}); err != nil {
		return false, 0, fmt.Errorf("graph: write the adjacency by valid start marker: %w", err)
	}
	return true, max(formatMarker, want), nil
}

// adjByStartKeys returns the two entries of a relationship starting at start.
func adjByStartKeys(info RelDeleteInfo, start types.Instant) [2][]byte {
	return [2][]byte{
		storepkg.AdjByStartKey(false, info.StartID, info.RelType, start, info.ID),
		storepkg.AdjByStartKey(true, info.EndID, info.RelType, start, info.ID),
	}
}

// adjByStartOps appends to ops r's two entries as op; nothing when the store
// keeps no entries.
func (bs *Store) adjByStartOps(ops []writeOp, op writeOpType, r *types.Relationship) []writeOp {
	if !bs.adjByStart {
		return ops
	}
	for _, k := range adjByStartKeys(relDeleteInfoFromRelationship(r), bs.validAxis.Get().RelStart(r)) {
		ops = append(ops, writeOp{opType: op, key: k})
	}
	return ops
}

// adjByStartMoveOps appends to ops the change of the entries when a replace
// moves the row's start from old's to cur's: the old pair deleted, the new set.
func (bs *Store) adjByStartMoveOps(ops []writeOp, old, cur *types.Relationship) []writeOp {
	if !bs.adjByStart {
		return ops
	}
	axis := bs.validAxis.Get()
	if axis.RelStart(old) == axis.RelStart(cur) {
		return ops
	}
	return bs.adjByStartOps(bs.adjByStartOps(ops, writeOpDelete, old), writeOpSet, cur)
}

// refuseSplitWrite refuses a split relationship write in a store that keeps
// the entries: its incoming half has neither the row nor its start.
func (bs *Store) refuseSplitWrite() error {
	if bs.adjByStart {
		return fmt.Errorf("%w: a split relationship write in a store that keeps the entries", storecontract.ErrAdjacencyByValidStartUnsupported)
	}
	return nil
}

// AdjacentByStartRow is one row a gather hands out: its start on the store's
// valid axis and the frozen row.
type AdjacentByStartRow struct {
	Start types.Instant
	Rel   *types.Relationship
}

// AdjacentByStartPos is the position of the last entry a gather visited; the
// next gather starts after it.
type AdjacentByStartPos struct {
	Start types.Instant
	ID    types.RelID
	// walked is the last buffered entry the read walked: its deletes up to it
	// are counted, the next gather counts only those after it.
	walked string
}

// ForEachAdjacentRelByValidStart is store.AdjacencyByValidStartCapability:
// gathers of 1, 2, 4, ... entries, each with the node tested first, their
// rows handed to fn outside the store's locks. A store without the entries
// refuses it.
func (bs *Store) ForEachAdjacentRelByValidStart(nid types.NodeID, typeToken uint16, incoming bool, starts storecontract.ValidStartRange, descending bool, t *storecontract.ReadTally, fn func(*types.Relationship) bool) error {
	if err := bs.checkOpen(); err != nil {
		return err
	}
	if !bs.adjByStart {
		return storecontract.ErrAdjacencyByValidStartUnsupported
	}
	if typeToken == 0 {
		return fmt.Errorf("%w: a relationship type is required", storecontract.ErrAdjacencyByValidStartUnsupported)
	}
	if err := storecontract.ValidateNodeID(nid); err != nil {
		return err
	}
	var (
		rows  []AdjacentByStartRow
		after *AdjacentByStartPos
		err   error
	)
	for page := 1; ; page = min(2*page, adjacentByStartPageMax) {
		bs.idxMu.RLock()
		if !bs.nodeIDs.Has(int64(nid)) {
			bs.idxMu.RUnlock()
			return ErrNodeNotFound
		}
		rows, after, err = bs.gatherAdjacentByStartLocked(nid, typeToken, incoming, starts, descending, after, page, t, rows[:0])
		bs.idxMu.RUnlock()
		if err != nil {
			return err
		}
		for _, r := range rows {
			if !fn(r.Rel) {
				return nil
			}
		}
		if after == nil {
			return nil
		}
	}
}

// GatherAdjacentByValidStart is one gather of ForEachAdjacentRelByValidStart
// without the node test (a day shard holds edges of nodes that live
// elsewhere): at most limit live entries of the node's relationships of the
// type with a start in starts, after starts.After and after the position after
// (each nil: from the range's start), ascending or descending, their live rows
// appended to dst.
// Each entry visited counts one candidate in t, a buffered delete once per
// read as the buffer's walk reaches it, and each row read from badger its
// stored bytes before the decode. next is the
// position of the last entry taken, nil when the range holds no more.
func (bs *Store) GatherAdjacentByValidStart(nid types.NodeID, typeToken uint16, incoming bool, starts storecontract.ValidStartRange, descending bool, after *AdjacentByStartPos, limit int, t *storecontract.ReadTally, dst []AdjacentByStartRow) (rows []AdjacentByStartRow, next *AdjacentByStartPos, err error) {
	if err := bs.checkOpen(); err != nil {
		return dst, nil, err
	}
	if !bs.adjByStart {
		return dst, nil, storecontract.ErrAdjacencyByValidStartUnsupported
	}
	if typeToken == 0 || limit <= 0 {
		return dst, nil, fmt.Errorf("%w: a relationship type and a positive limit are required", storecontract.ErrAdjacencyByValidStartUnsupported)
	}
	bs.idxMu.RLock()
	defer bs.idxMu.RUnlock()
	return bs.gatherAdjacentByStartLocked(nid, typeToken, incoming, starts, descending, after, limit, t, dst)
}

// adjByStartIterOptsTestHook (tests only) sees the iterator options of a
// gather.
var adjByStartIterOptsTestHook func(badgerv4.IteratorOptions)

// adjByStartEntry is one entry a gather takes: its key and whether the write
// buffer deletes it.
type adjByStartEntry struct {
	key string
	del bool
}

// gatherAdjacentByStartLocked is GatherAdjacentByValidStart under the
// caller's idxMu read lock: the buffered entries of the range first, then one
// read transaction for the committed entries and the rows (docs/badger.md
// section 7 rules 4 and 7).
//
// The answer is the store as of the read lock: every write of a row or an
// entry holds idxMu exclusively, so while the gather runs the store only moves
// ops from the buffer to badger. The buffer, read first, holds every op not
// yet committed when the transaction opens, and its op decides a key both
// hold, so the merged entries are the store's. A row comes from the cache,
// which holds every written row not yet flushed; or, after a miss, from the
// transaction while the cache's flush epoch is unchanged (no row turned clean
// since it opened); or from one opened after the epoch moved.
func (bs *Store) gatherAdjacentByStartLocked(nid types.NodeID, typeToken uint16, incoming bool, starts storecontract.ValidStartRange, descending bool, after *AdjacentByStartPos, limit int, t *storecontract.ReadTally, dst []AdjacentByStartRow) ([]AdjacentByStartRow, *AdjacentByStartPos, error) {
	if starts.From > starts.To || bs.typeLenLocked(typeToken) == 0 {
		return dst, nil, nil // a store without a relationship of the type has no entry of it
	}
	prefix := storepkg.AdjByStartPrefix(incoming, nid.SnowflakeID(), typeToken)
	lo := storepkg.AdjByStartBound(prefix, starts.From, false)
	hi := storepkg.AdjByStartBound(prefix, starts.To, true)
	places := [2]*storecontract.ValidStartPos{starts.After, nil}
	if after != nil {
		places[1] = &storecontract.ValidStartPos{Start: after.Start, Rel: after.ID}
	}
	for _, p := range places {
		if p == nil {
			continue
		}
		// The range narrows to the keys after the place in the read's order.
		k := storepkg.AdjByStartKey(incoming, nid.SnowflakeID(), typeToken, p.Start, p.Rel.SnowflakeID())
		next := keyAfter(k)
		if descending {
			next = keyBefore(k)
		}
		if next == nil || !bytes.HasPrefix(next, prefix) {
			return dst, nil, nil
		}
		if descending && bytes.Compare(next, hi) < 0 {
			hi = next
		} else if !descending && bytes.Compare(next, lo) > 0 {
			lo = next
		}
	}
	if bytes.Compare(lo, hi) > 0 {
		return dst, nil, nil
	}
	var walked string
	if after != nil {
		walked = after.walked
	}
	buffered, walked, err := bs.bufferedAdjByStart(prefix, string(lo), string(hi), descending, limit, walked, t)
	if err != nil {
		return dst, nil, err
	}
	// first reports whether key a comes before key b in the read's order.
	first := func(a, b string) bool {
		if descending {
			return a > b
		}
		return a < b
	}

	var taken []adjByStartEntry
	visit := func(e adjByStartEntry) error {
		if e.del {
			return nil // counted by the buffer's walk
		}
		if err := t.Candidates(1); err != nil {
			return err
		}
		taken = append(taken, e)
		return nil
	}
	epoch := bs.relCache.FlushEpoch() // before the transaction opens: see LoadCleanAt
	err = bs.viewCommitted(func(txn *badgerv4.Txn) error {
		opts := badgerv4.DefaultIteratorOptions
		opts.PrefetchValues = false
		opts.Prefix = prefix // ends badger's skip of deleted entries at the type's run (rule 12)
		opts.Reverse = descending
		if adjByStartIterOptsTestHook != nil {
			adjByStartIterOptsTestHook(opts)
		}
		it := txn.NewIterator(opts)
		bi := 0
		var err error
		seek := lo
		if descending {
			seek = hi
		}
		for it.Seek(seek); it.Valid() && len(taken) < limit && err == nil; it.Next() {
			noteIndexEntryVisited()
			k := string(it.Item().Key())
			if k < string(lo) || k > string(hi) {
				break
			}
			for bi < len(buffered) && first(buffered[bi].key, k) && len(taken) < limit && err == nil {
				err = visit(buffered[bi])
				bi++
			}
			if len(taken) == limit || err != nil {
				break
			}
			if bi < len(buffered) && buffered[bi].key == k {
				err = visit(buffered[bi]) // the newer buffered op decides
				bi++
				continue
			}
			err = visit(adjByStartEntry{key: k})
		}
		it.Close()
		for ; bi < len(buffered) && len(taken) < limit && err == nil; bi++ {
			err = visit(buffered[bi])
		}
		if err != nil {
			return err
		}
		return bs.adjByStartRowsLocked(txn, taken, epoch, t, &dst)
	})
	if err != nil {
		return dst, nil, walkError("adjacency by valid start read", err)
	}
	if len(taken) < limit {
		return dst, nil, nil
	}
	last := []byte(taken[len(taken)-1].key)
	return dst, &AdjacentByStartPos{Start: storepkg.AdjByStartOfKey(last), ID: types.RelID(storepkg.ParseRelIDFromAdjKey(last)), walked: walked}, nil
}

// adjByStartRowsLocked appends to dst the live row of each taken entry whose
// start is the entry's: from the entity cache, else from txn while the cache's
// flush epoch is still epoch, else from a transaction opened after the epoch
// moved (scanSnapshot's rule: one per move, not one per row). A row read so is
// the relationship's latest; one that is missing belongs to a relationship no
// longer live, passed over, or to a live one, which is corruption. Caller holds
// idxMu.
func (bs *Store) adjByStartRowsLocked(txn *badgerv4.Txn, taken []adjByStartEntry, epoch uint64, t *storecontract.ReadTally, dst *[]AdjacentByStartRow) error {
	axis := bs.validAxis.Get()
	var fresh *scanSnapshot
	defer func() {
		if fresh != nil {
			fresh.close()
		}
	}()
	for _, e := range taken {
		key := []byte(e.key)
		sid := storepkg.ParseRelIDFromAdjKey(key)
		id := types.RelID(sid)
		r, status := bs.relCache.Get(sid)
		switch status {
		case indexpkg.CacheDeleted:
			continue
		case indexpkg.CacheHit:
		default:
			rows, pinned := txn, epoch
			if bs.relCache.FlushEpoch() != epoch { // read after the miss
				if fresh == nil {
					fresh = newScanSnapshot(bs, bs.relCache.FlushEpoch)
				}
				rows, pinned = fresh.txnAfterMiss(), fresh.pinned
			}
			var err error
			r, err = bs.adjByStartRow(rows, id, t)
			if errors.Is(err, badgerv4.ErrKeyNotFound) {
				if err := bs.relRowMissingLocked(id, bs.liveRelRevLocked(id)); !errors.Is(err, ErrRelNotFound) {
					return err
				}
				continue
			}
			if err != nil {
				return err
			}
			bs.relCache.LoadCleanAt(sid, r, pinned)
		}
		if start := storepkg.AdjByStartOfKey(key); axis.RelStart(r) == start {
			*dst = append(*dst, AdjacentByStartRow{Start: start, Rel: r})
		}
	}
	return nil
}

// adjByStartRow reads and decodes relationship id's row in txn, counted in t
// before its decode; badger's ErrKeyNotFound when txn holds none.
func (bs *Store) adjByStartRow(txn *badgerv4.Txn, id types.RelID, t *storecontract.ReadTally) (*types.Relationship, error) {
	item, err := txn.Get(storepkg.RelKey(id.SnowflakeID()))
	if err != nil {
		return nil, err
	}
	var r *types.Relationship
	if err := item.Value(func(val []byte) error {
		if err := t.Decoded(len(val)); err != nil {
			return err
		}
		var w storepkg.RelWire
		if err := storepkg.SafeUnmarshal(val, &w); err != nil {
			return fmt.Errorf("graph: unmarshal relationship: %w", err)
		}
		decoded, err := bs.decodeRelWireForKey(w, id.SnowflakeID())
		if err != nil {
			return fmt.Errorf("graph: decode relationship: %w", err)
		}
		r = decoded
		return nil
	}); err != nil {
		return nil, err
	}
	r.Freeze() // shared between the cache and fn
	return r, nil
}

// bufferedAdjByStart returns the write buffer's entries under prefix in
// [lo, hi], in the read's order, the newer buffer's op per key, up to the
// one that makes limit sets (every buffered entry before it, deletes too).
// Each delete after walked (the read's last walk; "" none) is counted in t as
// it is walked, so a walk over many deletes stops at the meter's limit; a set
// is counted when the merge takes it. It returns the last entry walked.
func (bs *Store) bufferedAdjByStart(prefix []byte, lo, hi string, descending bool, limit int, walked string, t *storecontract.ReadTally) ([]adjByStartEntry, string, error) {
	bs.wbMu.Lock()
	defer bs.wbMu.Unlock()
	lists := [2][]string{bs.flushingByPrefix[string(prefix)], bs.pendingByPrefix[string(prefix)]}
	maps := [2]map[string]writeOp{bs.flushing, bs.pending}
	var pos, end [2]int
	for i, l := range lists {
		a, b := sort.SearchStrings(l, lo), sort.SearchStrings(l, hi+"\x00")
		pos[i], end[i] = a, b
		if descending {
			pos[i], end[i] = b-1, a-1
		}
	}
	step := 1
	if descending {
		step = -1
	}
	var out []adjByStartEntry
	sets := 0
	for sets < limit {
		pick := -1
		for i, l := range lists {
			if pos[i] == end[i] {
				continue
			}
			if pick < 0 || (l[pos[i]] < lists[pick][pos[pick]]) != descending || l[pos[i]] == lists[pick][pos[pick]] {
				pick = i // on an equal key the pending list, visited last, wins
			}
		}
		if pick < 0 {
			break
		}
		k := lists[pick][pos[pick]]
		for i, l := range lists {
			if pos[i] != end[i] && l[pos[i]] == k {
				pos[i] += step
			}
		}
		notePendingKeyVisited()
		del := maps[pick][k].opType == writeOpDelete
		switch {
		case !del:
			sets++
		case walked == "" || !descending && k > walked || descending && k < walked:
			if err := t.Candidates(1); err != nil {
				return nil, "", err
			}
			walked = k
		}
		out = append(out, adjByStartEntry{key: k, del: del})
	}
	return out, walked, nil
}

// insertListedSorted puts k into the sorted list l at its place.
func insertListedSorted(l []string, k string) []string {
	i, found := slices.BinarySearch(l, k)
	if found {
		return l
	}
	return slices.Insert(l, i, k)
}

// keyAfter returns the smallest key of k's length above k, nil when none.
func keyAfter(k []byte) []byte {
	b := slices.Clone(k)
	for i := len(b) - 1; i >= 0; i-- {
		if b[i]++; b[i] != 0 {
			return b
		}
	}
	return nil
}

// keyBefore returns the largest key of k's length below k, nil when none.
func keyBefore(k []byte) []byte {
	b := slices.Clone(k)
	for i := len(b) - 1; i >= 0; i-- {
		if b[i]--; b[i] != 0xff {
			return b
		}
	}
	return nil
}

// adjByStartKeyMatches reports whether a by-start key is the entry info's row,
// starting at start, needs.
func adjByStartKeyMatches(key []byte, info RelDeleteInfo, start types.Instant) bool {
	want := adjByStartKeys(info, start)
	return bytes.Equal(key, want[0]) || bytes.Equal(key, want[1])
}

// KeepsAdjacencyByValidStart is store.AdjacencyByValidStartCapability: whether
// the store keeps the by-start entries (its marker at open).
func (bs *Store) KeepsAdjacencyByValidStart() bool { return bs.adjByStart }
