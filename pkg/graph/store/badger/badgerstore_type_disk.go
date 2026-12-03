package badger

import (
	"encoding/binary"
	"errors"
	"slices"

	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/storeutil"
	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
	badgerv4 "github.com/dgraph-io/badger/v4"
)

// The relationship-type index on disk. A store whose adjacency is on disk
// (Config.AdjacencyIndexOnDisk) keeps no ID set per type in RAM: the type keys
// (KeyRelType + token + relID) are written with the rows in one flush batch,
// reads walk them in ID order with the write buffer overlaid, and typeCounts
// holds the one count per type. RAM then grows with the types, not with the
// relationships.

// typeScanPage is how many members a streaming type scan reads from the keys
// under one hold of the index lock.
const typeScanPage = 256

// typeOnDisk reports whether the type index lives on disk (fixed at open).
func (bs *Store) typeOnDisk() bool { return bs.adjOnDisk }

// relTypeKeyPrefix is the 3-byte prefix of tok's type keys.
func relTypeKeyPrefix(tok uint16) []byte {
	b := make([]byte, 3, storepkg.SizeRelTypeIdx)
	b[0] = storepkg.KeyRelType
	binary.BigEndian.PutUint16(b[1:], tok)
	return b
}

// typeKeyLiveLocked reports whether rid's type key under tok is live: set in
// the write buffer, or committed and not deleted there. Caller holds idxMu.
func (bs *Store) typeKeyLiveLocked(tok uint16, rid types.RelID) (bool, error) {
	key := storepkg.RelTypeIndexKey(tok, rid.SnowflakeID())
	if op, ok := bs.lookupPending(string(key)); ok {
		return op.opType == writeOpSet, nil
	}
	found := false
	err := bs.view(func(txn *badgerv4.Txn) error {
		_, err := txn.Get(key)
		if errors.Is(err, badgerv4.ErrKeyNotFound) {
			return nil
		}
		found = err == nil
		return err
	})
	if err != nil {
		return false, walkError("type key lookup", err)
	}
	return found, nil
}

// typeIDsPageLocked returns tok's members above after, ascending, at most
// limit of them (0: all), read from the type keys with the write buffer
// overlaid. A page shorter than limit is the last. t counts each entry the
// walk examines before it is taken and each ID before it is copied; a nil t
// counts nothing. Caller holds idxMu.
func (bs *Store) typeIDsPageLocked(tok uint16, after types.RelID, limit int, t *storecontract.ReadTally) ([]types.RelID, error) {
	prefix := relTypeKeyPrefix(tok)
	var adds, dels map[types.RelID]struct{}
	var pendingErr error
	bs.walkPendingPrefixes([][]byte{prefix}, func(k string, op writeOp) bool {
		if pendingErr = t.Candidates(1); pendingErr != nil {
			return false
		}
		if len(k) != storepkg.SizeRelTypeIdx {
			return true
		}
		rid := types.RelID(storepkg.ParseIDFromKey([]byte(k), 3))
		if rid <= after {
			return true
		}
		if pendingErr = t.Buffer(24); pendingErr != nil {
			return false
		}
		if op.opType == writeOpSet {
			if adds == nil {
				adds = make(map[types.RelID]struct{})
			}
			adds[rid] = struct{}{}
			delete(dels, rid)
		} else {
			if dels == nil {
				dels = make(map[types.RelID]struct{})
			}
			dels[rid] = struct{}{}
			delete(adds, rid)
		}
		return true
	})
	if pendingErr != nil {
		return nil, pendingErr
	}

	var ids []types.RelID
	full := false
	err := bs.view(func(txn *badgerv4.Txn) error {
		opts := badgerv4.DefaultIteratorOptions
		opts.PrefetchValues = false
		opts.Prefix = prefix
		it := txn.NewIterator(opts)
		defer it.Close()
		seek := prefix
		if after > 0 {
			seek = binary.BigEndian.AppendUint64(slices.Clip(prefix), uint64(after.SnowflakeID())+1) // #nosec G115 -- positive snowflake IDs
		}
		for it.Seek(seek); it.ValidForPrefix(prefix); it.Next() {
			noteIndexEntryVisited()
			if err := t.Candidates(1); err != nil {
				return err
			}
			key := it.Item().Key()
			if len(key) != storepkg.SizeRelTypeIdx {
				continue
			}
			rid := types.RelID(storepkg.ParseIDFromKey(key, 3))
			if _, del := dels[rid]; del {
				continue
			}
			delete(adds, rid) // committed and buffered: taken once
			if err := t.Buffer(8); err != nil {
				return err
			}
			noteCurrentMemberCopied()
			ids = append(ids, rid)
			if limit > 0 && len(ids) == limit {
				full = true
				return nil
			}
		}
		return nil
	})
	if err != nil {
		return nil, walkError("type index scan", err)
	}
	for rid := range adds {
		if full && rid > ids[len(ids)-1] {
			continue // the next page takes it
		}
		if err := t.Buffer(8); err != nil {
			return nil, err
		}
		noteCurrentMemberCopied()
		ids = append(ids, rid)
	}
	slices.Sort(ids)
	if limit > 0 && len(ids) > limit {
		ids = ids[:limit]
	}
	return ids, nil
}
