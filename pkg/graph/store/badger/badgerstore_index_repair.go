package badger

import (
	"errors"
	"fmt"

	badgerv4 "github.com/dgraph-io/badger/v4"

	indexpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/index"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/storeutil"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// Index-key repair at a full rebuild (review of v4.51.3).
//
// A crash inside a flush that badger split into several transactions can leave
// label, type, outgoing or incoming keys that disagree with the rows: a key of
// a change whose row did not land, or a row whose key did not. The full rebuild
// takes the rows as the truth and skips such keys (or adds the row's entry
// without its key). A clean reopen, however, trusts every key of a live
// entity, so an unrepaired key would turn into an answer after the next clean
// Close. A writable rebuild therefore rewrites the keys to match the rows:
// it deletes every key it skipped because the row disagrees or does not exist,
// and writes every key a decoded row needs and the keyspace lacks. A read-only
// rebuild cannot write and never writes an image; a writable one whose repair
// fails writes no image either (openImageSuppressed), so the next open
// rebuilds and repairs again.
//
// Keys of rows that fail to decode stay as they are (the corruption contract:
// skipped, counted, never invented), and so do incoming keys without a local
// relationship row (a tiered cross-shard leg) and outgoing keys whose start
// node lives on another shard.

// keyRepair collects the repair writes of one full rebuild.
type keyRepair struct {
	ops []writeOp
	// accepted counts the keys that matched a decoded row, per keyspace;
	// expected counts the keys the decoded rows need. A shortfall means some
	// key is missing and triggers one more pass over that keyspace.
	acceptedLabels, expectedLabels int
	acceptedTypes, acceptedOut     int
	acceptedIn, expectedIn         int
}

func (kr *keyRepair) drop(key []byte) {
	kr.ops = append(kr.ops, writeOp{opType: writeOpDelete, key: append([]byte(nil), key...)})
}

// addMissing writes every key of want that the prefix keyspace lacks.
func (kr *keyRepair) addMissing(txn *badgerv4.Txn, prefix byte, want map[string]struct{}) {
	opts := badgerv4.DefaultIteratorOptions
	opts.PrefetchValues = false
	it := txn.NewIterator(opts)
	defer it.Close()
	p := []byte{prefix}
	if openWalkTestHook != nil {
		openWalkTestHook(prefix)
	}
	for it.Seek(p); it.ValidForPrefix(p) && len(want) > 0; it.Next() {
		delete(want, string(it.Item().Key()))
	}
	for k := range want {
		kr.ops = append(kr.ops, writeOp{opType: writeOpSet, key: []byte(k)})
	}
}

// addMissingKeys runs the extra passes for the keyspaces with a shortfall.
// Caller is inside the rebuild's View, after the four key scans.
func (kr *keyRepair) addMissingKeys(txn *badgerv4.Txn, labels map[types.NodeID]map[uint16]struct{},
	rels map[types.RelID]RelDeleteInfo, inKeyHere func(RelDeleteInfo) bool) {
	if kr.acceptedLabels < kr.expectedLabels {
		want := make(map[string]struct{})
		for nid, toks := range labels {
			for tok := range toks {
				want[string(storepkg.LabelIndexKey(tok, nid.SnowflakeID()))] = struct{}{}
			}
		}
		kr.addMissing(txn, storepkg.KeyLabel, want)
	}
	if kr.acceptedTypes < len(rels) {
		want := make(map[string]struct{}, len(rels))
		for _, info := range rels {
			want[string(storepkg.RelTypeIndexKey(info.RelType, info.ID))] = struct{}{}
		}
		kr.addMissing(txn, storepkg.KeyRelType, want)
	}
	if kr.acceptedOut < len(rels) {
		want := make(map[string]struct{}, len(rels))
		for _, info := range rels {
			want[string(storepkg.OutKey(info.StartID, info.RelType, info.EndID, info.ID))] = struct{}{}
		}
		kr.addMissing(txn, storepkg.KeyOut, want)
	}
	if kr.acceptedIn < kr.expectedIn {
		want := make(map[string]struct{})
		for _, info := range rels {
			if inKeyHere(info) { // a local end, or a co-located rel (tiered mint shard)
				want[string(storepkg.InKey(info.EndID, info.RelType, info.StartID, info.ID))] = struct{}{}
			}
		}
		kr.addMissing(txn, storepkg.KeyIn, want)
	}
}

// acceptAdjacencyKeys counts the outgoing and incoming keys of the decoded
// rels that exist, by point reads: a delta open with the adjacency index on
// disk runs no adjacency walk (OPENIMAGE), and addMissingKeys must see the
// keys the touched rels already have.
func (kr *keyRepair) acceptAdjacencyKeys(txn *badgerv4.Txn, rels map[types.RelID]RelDeleteInfo, inKeyHere func(RelDeleteInfo) bool) error {
	has := func(key []byte) (bool, error) {
		_, err := txn.Get(key)
		if errors.Is(err, badgerv4.ErrKeyNotFound) {
			return false, nil
		}
		return err == nil, err
	}
	for _, info := range rels {
		ok, err := has(storepkg.OutKey(info.StartID, info.RelType, info.EndID, info.ID))
		if err != nil {
			return err
		}
		if ok {
			kr.acceptedOut++
		}
		if !inKeyHere(info) {
			continue
		}
		kr.expectedIn++
		if ok, err = has(storepkg.InKey(info.EndID, info.RelType, info.StartID, info.ID)); err != nil {
			return err
		}
		if ok {
			kr.acceptedIn++
		}
	}
	return nil
}

// repairAdjByStart checks the by-start entries against the decoded rows: a
// full rebuild walks both keyspaces and writes the entries its rows lack; a
// delta open reads the entries newer than its image and the touched rows'
// entries by point reads. An entry whose row disagrees or is gone is deleted;
// an undecodable row keeps its entries. A trusted image vouches for them.
// starts holds each decoded row's valid start.
func (kr *keyRepair) repairAdjByStart(txn *badgerv4.Txn, img *openImage, rels map[types.RelID]RelDeleteInfo, starts map[types.RelID]types.Instant, local *indexpkg.IDSet) error {
	if img != nil && !img.delta() {
		return nil
	}
	accepted := 0
	check := func(key []byte) {
		rid := types.RelID(storepkg.ParseRelIDFromAdjKey(key))
		info, decoded := rels[rid]
		switch {
		case !decoded && local.Has(int64(rid)):
		case !decoded || !adjByStartKeyMatches(key, info, starts[rid]):
			kr.drop(key)
		default:
			accepted++
		}
	}
	if img == nil {
		opts := badgerv4.DefaultIteratorOptions
		opts.PrefetchValues = false
		for _, tag := range []byte{storepkg.KeyOutByStart, storepkg.KeyInByStart} {
			opts.Prefix = []byte{tag}
			it := txn.NewIterator(opts)
			for it.Rewind(); it.Valid(); it.Next() {
				check(it.Item().Key())
			}
			it.Close()
		}
		if accepted < 2*len(rels) {
			want := [2]map[string]struct{}{{}, {}}
			for rid, info := range rels {
				for i, k := range adjByStartKeys(info, starts[rid]) {
					want[i][string(k)] = struct{}{}
				}
			}
			kr.addMissing(txn, storepkg.KeyOutByStart, want[0])
			kr.addMissing(txn, storepkg.KeyInByStart, want[1])
		}
		return nil
	}
	has := func(key []byte) (bool, error) {
		_, err := txn.Get(key)
		if errors.Is(err, badgerv4.ErrKeyNotFound) {
			return false, nil
		}
		return err == nil, err
	}
	for k := range img.touchedByStart {
		ok, err := has([]byte(k))
		if err != nil {
			return err
		}
		if ok {
			check([]byte(k))
		}
	}
	for rid, info := range rels {
		for _, k := range adjByStartKeys(info, starts[rid]) {
			ok, err := has(k)
			if err != nil {
				return err
			}
			if !ok {
				kr.ops = append(kr.ops, writeOp{opType: writeOpSet, key: k})
			}
		}
	}
	return nil
}

// commit writes the repair. A read-only store cannot: it has rebuilt its RAM
// state from the rows and writes no image, so nothing trusts the keys.
func (bs *Store) commitKeyRepair(kr *keyRepair) {
	if len(kr.ops) == 0 || bs.readOnly || bs.inMemory {
		return
	}
	if err := bs.writeKeyRepair(kr.ops); err != nil {
		bs.openImageSuppressed.Store(true) // the next open must rebuild and repair again
		if bs.logger != nil {
			bs.logger.Warningf("graph: index-key repair at open failed, no open image this session: %v", err)
		}
		return
	}
	if bs.logger != nil {
		bs.logger.Warningf("graph: open repaired %d index keys that disagreed with their rows", len(kr.ops))
	}
}

func (bs *Store) writeKeyRepair(ops []writeOp) error {
	wb := bs.db.NewWriteBatch()
	defer wb.Cancel()
	for _, op := range ops {
		var err error
		if op.opType == writeOpDelete {
			err = wb.Delete(op.key)
		} else {
			err = wb.Set(op.key, op.value)
		}
		if err != nil {
			return fmt.Errorf("graph: index-key repair: %w", err)
		}
	}
	if keyRepairFaultForTest != nil {
		return keyRepairFaultForTest()
	}
	return wb.Flush()
}

// keyRepairFaultForTest, when set, fails the repair commit (tests only).
var keyRepairFaultForTest func() error
