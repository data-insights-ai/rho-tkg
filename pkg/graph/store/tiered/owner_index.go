package tiered

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/maphash"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"

	storeutil "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/storeutil"
	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/badger"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
	badgerv4 "github.com/dgraph-io/badger/v4"
)

// The owner index (SHARD step 10, UNIQIDX; ADR-0012 "Global index"): for a
// declared (label, key) of a label whose rows live on event shards, the ID
// that claimed each value, in one badger under DataDir/index on the hot
// volume, so a unique check or a keyed lookup reads one key instead of every
// shard. It holds keys and IDs only, never rows. A claim is put before its
// row, pending until the flush of that row writes it, and every reader checks
// the row, so a claim the row does not back (a crash between the two, a
// rollback, a later change, a delete, a dropped shard) is ignored, and no
// claim is ever missing. The index opens at New
// when its directory exists and at the first declaration otherwise.
//
// Keys: 'D' label key -> "" (a declaration); 'R' label key -> "" (seeded
// from the rows that existed at the declaration: lookups may trust it);
// 'U' label len(key) key value -> the owner's ID (8 bytes, big-endian);
// 'W' the days of a node and 'T' the directions and types that have them
// (tieredstore_adjacency_by_start.go); 'X' the edge entries of a node
// (tieredstore_edge_entries.go).
const ownerIndexDir = "index"

// ErrUniqueOwnerIndexNotDeclared is returned for a claim on a (label, key)
// without an owner index.
var ErrUniqueOwnerIndexNotDeclared = errors.New("graph: no owner index is declared for this label and key")

type ownerIndex struct {
	mu       sync.RWMutex
	db       *badgerv4.DB
	give     func()    // gives the handle's memtables back to Config.WriteBuffers
	giveOnce sync.Once // a second close gives nothing back
	declared map[ownerDecl]struct{}
	ready    map[ownerDecl]struct{}
	// Claims and day entries are not written one by one: they wait in pend,
	// which every read of the index reads first, and a shard's flush writes
	// them as one batch and syncs the index before its rows
	// (syncOwnerIndexBeforeRows). syncMu orders that batch and sync with the
	// dirty mark, so no flush skips a write or sync another one has not
	// finished. Lock order: ownerIdxMu, mu, syncMu, the pending stripes in order.
	syncMu sync.Mutex
	dirty  atomic.Bool
	pend   ownerPending
	// leaseSync is set with a valid-time lease put pending (putLease) and taken with the batch that writes it: that
	// batch's writer syncs, or sets it again.
	leaseSync atomic.Bool
	// view is the index's committed read transaction: a batch installs a new one before its entries leave pend, so
	// a read that misses pend finds them here; nil while a direct write runs. Guarded by viewMu.
	viewMu sync.Mutex
	view   *ownerView
}

// ownerView is one committed read transaction of the index and the number of its users.
type ownerView struct {
	txn  *badgerv4.Txn
	refs atomic.Int32
}

// read runs fn on the index's committed view, else in a new read transaction.
func (idx *ownerIndex) read(fn func(txn *badgerv4.Txn) error) error {
	idx.viewMu.Lock()
	v := idx.view
	if v == nil {
		idx.viewMu.Unlock()
		return idx.db.View(fn)
	}
	v.refs.Add(1)
	idx.viewMu.Unlock()
	defer idx.release(v)
	return fn(v.txn)
}

// renew installs a view opened after every commit so far.
func (idx *ownerIndex) renew() {
	v := &ownerView{txn: idx.db.NewTransaction(false)}
	v.refs.Store(1)
	idx.viewMu.Lock()
	old := idx.view
	idx.view = v
	idx.viewMu.Unlock()
	idx.release(old)
}

// stale removes the view, so reads open their own transaction until the next renew.
func (idx *ownerIndex) stale() {
	idx.viewMu.Lock()
	old := idx.view
	idx.view = nil
	idx.viewMu.Unlock()
	idx.release(old)
}

// release gives up one reference; the last one ends the view's transaction while the database is open. viewMu
// keeps the database from closing between the check and the discard.
func (idx *ownerIndex) release(v *ownerView) {
	if v == nil || v.refs.Add(-1) != 0 {
		return
	}
	idx.viewMu.Lock()
	defer idx.viewMu.Unlock()
	if !idx.db.IsClosed() {
		v.txn.Discard()
	}
}

// close drops the view and closes the database under viewMu, so no last release discards beside the close.
func (idx *ownerIndex) close() error {
	idx.stale()
	idx.viewMu.Lock()
	defer idx.viewMu.Unlock()
	err := idx.db.Close()
	idx.giveOnce.Do(idx.give)
	return err
}

// ownerPending holds the index's entries not yet written, in stripes by key (a claim) or by prefix (a node's day
// and edge entries), so writers on different keys take different locks. In a stripe cur takes new entries; batch
// is the set a batch is writing, nil between batches. An entry leaves both only after its batch is written, so a
// reader that finds it in neither finds it in the store. A batch takes every stripe's cur under all their locks.
type ownerPending struct {
	stripes [pendStripes]pendStripe
	seed    maphash.Seed
	puts    atomic.Uint64 // the puts so far, each counted after its entries; a batch writes every put counted when it takes cur
	n       atomic.Int64  // the entries in cur over all stripes
	ahead   chan struct{} // woken when cur holds keyAheadEntries (the index's flusher writes them ahead)
}

// pendStripes is the stripes of the pending entries.
const pendStripes = 64

type pendStripe struct {
	mu    sync.Mutex // a plain lock: under writers a read-write lock was measured slower
	cur   ownerEntries
	batch *ownerEntries
	_     [64]byte // a stripe per cache line
}

func newOwnerPending() ownerPending { return ownerPending{seed: maphash.MakeSeed()} }

// stripe is the stripe of a claim's key or an entry's prefix.
func (p *ownerPending) stripe(k string) *pendStripe {
	return &p.stripes[maphash.String(p.seed, k)%pendStripes]
}

// putDone counts a put whose entries are in cur and wakes the index's flusher once cur holds enough entries.
func (p *ownerPending) putDone(added int) {
	n := p.n.Add(int64(added))
	p.puts.Add(1)
	if p.ahead != nil && n >= keyAheadEntries {
		select {
		case p.ahead <- struct{}{}:
		default:
		}
	}
}

// count is the puts so far.
func (p *ownerPending) count() uint64 { return p.puts.Load() }

// lockAll locks every stripe, in order; unlockAll releases them.
func (p *ownerPending) lockAll() {
	for i := range p.stripes {
		p.stripes[i].mu.Lock()
	}
}

func (p *ownerPending) unlockAll() {
	for i := range p.stripes {
		p.stripes[i].mu.Unlock()
	}
}

// putClaimEntry puts a claim into its stripe's cur and returns the entries it added.
func (p *ownerPending) putClaimEntry(k string, v []byte) int {
	st := p.stripe(k)
	st.mu.Lock()
	n := st.cur.n
	st.cur.putClaim(k, v)
	n = st.cur.n - n
	st.mu.Unlock()
	return n
}

// ownerEntries is a set of index entries: claims by key, and day entries by
// their prefix (direction, node, type), each prefix's (day, shard) suffixes
// in key order, so a node's days are a range.
type ownerEntries struct {
	claims map[string][]byte
	days   map[string][][dayEntrySize - dayEntryPrefixLen]byte
	ends   map[string][]edgeEnd // edge entries by their prefix, in key order
	n      int
}

func (e *ownerEntries) putClaim(k string, v []byte) {
	if e.claims == nil {
		e.claims = make(map[string][]byte)
	}
	if _, ok := e.claims[k]; !ok {
		e.n++
	}
	e.claims[k] = v
}

func (e *ownerEntries) putDay(k []byte) {
	if e.days == nil {
		e.days = make(map[string][][dayEntrySize - dayEntryPrefixLen]byte)
	}
	var sfx [dayEntrySize - dayEntryPrefixLen]byte
	copy(sfx[:], k[dayEntryPrefixLen:])
	p := string(k[:dayEntryPrefixLen])
	list := e.days[p]
	i, found := slices.BinarySearchFunc(list, sfx, func(a, b [dayEntrySize - dayEntryPrefixLen]byte) int { return bytes.Compare(a[:], b[:]) })
	if found {
		return
	}
	e.days[p] = slices.Insert(list, i, sfx)
	e.n++
}

// mergeOlder adds the entries of older that e does not hold: a claim put
// since stays the newer one.
func (e *ownerEntries) mergeOlder(older *ownerEntries) {
	for k, v := range older.claims {
		if _, ok := e.claims[k]; !ok {
			e.putClaim(k, v)
		}
	}
	for p, list := range older.days {
		for _, sfx := range list {
			e.putDay(append([]byte(p), sfx[:]...))
		}
	}
	for _, list := range older.ends {
		for _, end := range list {
			e.putEnd(end)
		}
	}
}

// putClaim makes the claim k -> v pending.
func (p *ownerPending) putClaim(k []byte, v []byte) {
	p.putDone(p.putClaimEntry(string(k), v))
}

// putDays makes the type keys typeKeys and the day entries keys pending, the
// type keys first, so no batch takes a day entry without them.
func (p *ownerPending) putDays(typeKeys, keys [][]byte) {
	added := 0
	for _, k := range typeKeys {
		added += p.putClaimEntry(string(k), nil)
	}
	for _, k := range keys {
		st := p.stripe(string(k[:dayEntryPrefixLen]))
		st.mu.Lock()
		n := st.cur.n
		st.cur.putDay(k)
		added += st.cur.n - n
		st.mu.Unlock()
	}
	p.putDone(added)
}

// claim returns the pending claim of k, the newest first.
func (p *ownerPending) claim(k []byte) ([]byte, bool) {
	st := p.stripe(string(k))
	st.mu.Lock()
	defer st.mu.Unlock()
	if v, ok := st.cur.claims[string(k)]; ok {
		return v, true
	}
	if st.batch != nil {
		v, ok := st.batch.claims[string(k)]
		return v, ok
	}
	return nil, false
}

// dayKeys returns the pending day entries under prefix as whole keys, in key
// order.
func (p *ownerPending) dayKeys(prefix []byte) [][]byte {
	st := p.stripe(string(prefix))
	st.mu.Lock()
	defer st.mu.Unlock()
	var out [][]byte
	for _, e := range []*ownerEntries{&st.cur, st.batch} {
		if e == nil {
			continue
		}
		for _, sfx := range e.days[string(prefix)] {
			out = append(out, append(slices.Clip(prefix), sfx[:]...))
		}
	}
	slices.SortFunc(out, bytes.Compare)
	return slices.CompactFunc(out, bytes.Equal)
}

// writePendingLocked writes the pending entries as one write batch and marks
// the index dirty; on a failure they stay pending. A lease it writes stays to
// be synced (leaseSync). Caller holds idx.syncMu.
func (ts *Store) writePendingLocked(idx *ownerIndex) error {
	_, lease, err := ts.writePendingCounted(idx, nil)
	if lease {
		idx.leaseSync.Store(true)
	}
	return err
}

// writePendingCounted is writePendingLocked and returns the puts it covers (every put counted up to it is written)
// and whether a valid-time lease written now or before waits for a sync, which the caller then owes; took, when
// set, learns both once the entries are taken. Caller holds idx.syncMu.
func (ts *Store) writePendingCounted(idx *ownerIndex, took func(puts uint64, lease bool)) (uint64, bool, error) {
	p := &idx.pend
	p.lockAll()
	puts, lease := p.puts.Load(), idx.leaseSync.Swap(false)
	if p.n.Load() == 0 {
		p.unlockAll()
		if took != nil {
			took(puts, lease)
		}
		return puts, lease, nil
	}
	var batches [pendStripes]ownerEntries
	taken := 0
	for i := range p.stripes {
		st := &p.stripes[i]
		batches[i] = st.cur
		st.cur = ownerEntries{}
		st.batch = &batches[i]
		taken += batches[i].n
	}
	p.n.Add(-int64(taken))
	p.unlockAll()
	if took != nil {
		took(puts, lease)
	}
	err := idx.writeEntries(batches[:])
	if err == nil {
		idx.renew() // before the entries leave pend
	}
	for i := range p.stripes {
		st := &p.stripes[i]
		st.mu.Lock()
		st.batch = nil
		if err != nil {
			n := st.cur.n
			st.cur.mergeOlder(&batches[i])
			p.n.Add(int64(st.cur.n - n))
		}
		st.mu.Unlock()
	}
	if err != nil {
		if lease {
			idx.leaseSync.Store(true)
		}
		return 0, false, fmt.Errorf("graph: write the global index: %w", err)
	}
	idx.dirty.Store(true)
	ts.ownerIdxBatches.Add(1)
	return puts, lease, nil
}

// putLease makes a valid-time lease pending, to be synced with the batch that writes it.
func (idx *ownerIndex) putLease(k, v []byte) {
	p := &idx.pend
	st := p.stripe(string(k))
	st.mu.Lock()
	n := st.cur.n
	st.cur.putClaim(string(k), v)
	idx.leaseSync.Store(true)
	n = st.cur.n - n
	st.mu.Unlock()
	p.putDone(n)
}

// writePending is writePendingLocked under idx.syncMu.
func (ts *Store) writePending(idx *ownerIndex) error {
	idx.syncMu.Lock()
	defer idx.syncMu.Unlock()
	return ts.writePendingLocked(idx)
}

// writeEntries writes the sets es to the index's store in one write batch.
func (idx *ownerIndex) writeEntries(es []ownerEntries) error {
	wb := idx.db.NewWriteBatch()
	defer wb.Cancel()
	for _, e := range es {
		for k, v := range e.claims { // the type keys before the day entries
			if err := wb.Set([]byte(k), v); err != nil {
				return err
			}
		}
	}
	for _, e := range es {
		for p, list := range e.days {
			for _, sfx := range list {
				if err := wb.Set(append([]byte(p), sfx[:]...), nil); err != nil {
					return err
				}
			}
		}
		for _, list := range e.ends {
			for _, end := range list {
				if err := wb.Set(end.key[:], end.value[:]); err != nil {
					return err
				}
			}
		}
	}
	return wb.Flush()
}

type ownerDecl struct {
	label uint16
	key   string
}

func ownerDeclKey(label uint16, key string) []byte { return ownerMarkKey('D', label, key) }

func ownerReadyKey(label uint16, key string) []byte { return ownerMarkKey('R', label, key) }

func ownerMarkKey(tag byte, label uint16, key string) []byte {
	b := binary.BigEndian.AppendUint16([]byte{tag}, label)
	return append(b, key...)
}

func ownerPrefix(label uint16, key string) []byte {
	b := binary.BigEndian.AppendUint16([]byte{'U'}, label)
	b = binary.BigEndian.AppendUint16(b, uint16(len(key))) // #nosec G115 -- property keys are bounded far below 64 KiB
	return append(b, key...)
}

func ownerKey(label uint16, key, valueKey string) []byte {
	return append(ownerPrefix(label, key), valueKey...)
}

// openOwnerIndex opens (creating when create is set) the owner index with the
// shards' badger options and loads its declarations; nil, nil when it does
// not exist and create is not set.
func (ts *Store) openOwnerIndex(create bool) (*ownerIndex, error) {
	cfg := ts.badgerCfg(ownerIndexDir, false)
	cfg.SyncWrites = false // claims are synced before the rows they back (syncOwnerIndexBeforeRows)
	if !ts.inMemory {
		cfg.Dir = filepath.Join(ts.dataDir, ownerIndexDir)
		if _, err := os.Stat(cfg.Dir); errors.Is(err, fs.ErrNotExist) && !create {
			return nil, nil
		} else if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("graph: owner index: %w", err)
		}
	}
	cfg.OnCloseCaches = nil // a raw badger handle: its counters are not in StorageStats
	ts.sizeBlockCache(&cfg, ownerIndexDir)
	if err := badger.ValidateBlockCache(cfg); err != nil {
		return nil, fmt.Errorf("graph: open owner index: %w", err)
	}
	db, give, err := badger.OpenDBWithin(cfg)
	if err != nil {
		return nil, fmt.Errorf("graph: open owner index: %w", err)
	}
	idx := &ownerIndex{db: db, give: give, declared: make(map[ownerDecl]struct{}), ready: make(map[ownerDecl]struct{}), pend: newOwnerPending()}
	idx.pend.ahead = ts.keys.ahead
	err = db.View(func(txn *badgerv4.Txn) error {
		for tag, into := range map[byte]map[ownerDecl]struct{}{'D': idx.declared, 'R': idx.ready} {
			opts := badgerv4.DefaultIteratorOptions
			opts.PrefetchValues = false
			opts.Prefix = []byte{tag}
			it := txn.NewIterator(opts)
			for it.Rewind(); it.Valid(); it.Next() {
				k := it.Item().Key()
				if len(k) < 3 {
					it.Close()
					return fmt.Errorf("graph: owner index: malformed mark key %x", k)
				}
				into[ownerDecl{binary.BigEndian.Uint16(k[1:3]), string(k[3:])}] = struct{}{}
			}
			it.Close()
		}
		return nil
	})
	if err != nil {
		_ = db.Close()
		give()
		return nil, fmt.Errorf("graph: load owner index: %w", err)
	}
	idx.renew()
	return idx, nil
}

// ownerIndexLocked returns the open owner index, opening (creating) it when
// create is set. Caller holds ts.ownerIdxMu.
func (ts *Store) ownerIndexLocked(create bool) (*ownerIndex, error) {
	if ts.ownerIdx != nil || !create {
		return ts.ownerIdx, nil
	}
	idx, err := ts.openOwnerIndex(true)
	if err != nil {
		return nil, err
	}
	ts.ownerIdx = idx
	return idx, nil
}

// DeclareUniqueOwnerIndex declares the owner index of (label, key);
// idempotent. Claims follow with PutUniqueOwner.
func (ts *Store) DeclareUniqueOwnerIndex(label uint16, key string) error {
	if err := ts.checkOpen(); err != nil {
		return err
	}
	if !ts.UniqueOwnerIndexDeclared(label, key) {
		// A release before UNIQUELOOK writes reference-label rows without
		// claiming them, so a later open trusting the ready index would miss
		// their holders: the reference shard's marker goes to 16 first, so
		// such a release refuses the store. One-way. Raised before
		// ownerIdxMu: the durable meta flush runs syncOwnerIndexBeforeRows,
		// which takes it. The marker is a fact of this store's files, so it writes no change record.
		if err := ts.refShard.MetaSetLocalDurableRaising(storeutil.OwnerIndexMarkerMeta, []byte{1}, storeutil.UniqueOwnerStoreFormatVersion); err != nil {
			return fmt.Errorf("graph: declare owner index: format marker: %w", err)
		}
	}
	ts.ownerIdxMu.Lock()
	defer ts.ownerIdxMu.Unlock()
	idx, err := ts.ownerIndexLocked(true)
	if err != nil {
		return err
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if _, ok := idx.declared[ownerDecl{label, key}]; ok {
		return nil
	}
	if err := ts.writePending(idx); err != nil {
		return err
	}
	if err := idx.db.Update(func(txn *badgerv4.Txn) error { return txn.Set(ownerDeclKey(label, key), nil) }); err != nil {
		return fmt.Errorf("graph: declare owner index: %w", err)
	}
	if err := idx.sync(); err != nil {
		return err
	}
	idx.declared[ownerDecl{label, key}] = struct{}{}
	return nil
}

// DropUniqueOwnerIndex removes the declaration of (label, key) and its claims.
func (ts *Store) DropUniqueOwnerIndex(label uint16, key string) error {
	if err := ts.checkOpen(); err != nil {
		return err
	}
	ts.ownerIdxMu.Lock()
	defer ts.ownerIdxMu.Unlock()
	idx := ts.ownerIdx
	if idx == nil {
		return nil
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if err := ts.writePending(idx); err != nil {
		return err
	}
	if err := idx.db.Update(func(txn *badgerv4.Txn) error {
		if err := txn.Delete(ownerReadyKey(label, key)); err != nil {
			return err
		}
		return txn.Delete(ownerDeclKey(label, key))
	}); err != nil {
		return fmt.Errorf("graph: drop owner index: %w", err)
	}
	delete(idx.ready, ownerDecl{label, key})
	delete(idx.declared, ownerDecl{label, key})
	idx.syncMu.Lock() // no batch installs a view between these two
	defer idx.syncMu.Unlock()
	idx.stale()
	defer idx.renew()
	if err := idx.db.DropPrefix(ownerPrefix(label, key)); err != nil {
		return fmt.Errorf("graph: drop owner index claims: %w", err)
	}
	return nil
}

// UniqueOwnerIndexDeclared reports whether (label, key) has an owner index.
func (ts *Store) UniqueOwnerIndexDeclared(label uint16, key string) bool {
	ts.ownerIdxMu.Lock()
	idx := ts.ownerIdx
	ts.ownerIdxMu.Unlock()
	if idx == nil {
		return false
	}
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	_, ok := idx.declared[ownerDecl{label, key}]
	return ok
}

// PutUniqueOwner records id as the claimant of valueKey under (label, key),
// replacing an earlier claim. The claim is pending and read at once; the
// flush of the row it backs writes it first, durable as the row is
// (syncOwnerIndexBeforeRows). The caller puts it before the row.
func (ts *Store) PutUniqueOwner(label uint16, key, valueKey string, id types.NodeID) error {
	if err := ts.checkOpen(); err != nil {
		return err
	}
	idx, err := ts.declaredOwnerIndex(label, key)
	if err != nil {
		return err
	}
	idx.pend.putClaim(ownerKey(label, key, valueKey), binary.BigEndian.AppendUint64(nil, uint64(id))) // #nosec G115 -- an ID's bits round-trip
	return nil
}

// SeedUniqueOwner records id as the claimant of valueKey under (label, key)
// only when no claim exists: the seeding of a new declaration from the rows,
// beside writers whose claims (PutUniqueOwner) are newer and win.
func (ts *Store) SeedUniqueOwner(label uint16, key, valueKey string, id types.NodeID) error {
	if err := ts.checkOpen(); err != nil {
		return err
	}
	idx, err := ts.declaredOwnerIndex(label, key)
	if err != nil {
		return err
	}
	k := ownerKey(label, key, valueKey)
	v := binary.BigEndian.AppendUint64(nil, uint64(id)) // #nosec G115 -- an ID's bits round-trip
	// Under syncMu no batch writes between the check and the set, and a
	// writer's claim pending meanwhile is written after the seed and wins.
	idx.syncMu.Lock()
	defer idx.syncMu.Unlock()
	if err := ts.writePendingLocked(idx); err != nil {
		return err
	}
	idx.stale()
	defer idx.renew()
	err = idx.db.Update(func(txn *badgerv4.Txn) error {
		if _, err := txn.Get(k); err == nil {
			return nil
		} else if !errors.Is(err, badgerv4.ErrKeyNotFound) {
			return err
		}
		return txn.Set(k, v)
	})
	if errors.Is(err, badgerv4.ErrConflict) {
		return nil // a writer claimed it meanwhile: its claim is the newer one
	}
	if err != nil {
		return fmt.Errorf("graph: seed owner: %w", err)
	}
	idx.dirty.Store(true)
	return nil
}

// MarkUniqueOwnerIndexReady records that (label, key)'s index holds a claim
// for every row that existed at its declaration (writers claim from the
// declaration on), so lookups may answer from it.
func (ts *Store) MarkUniqueOwnerIndexReady(label uint16, key string) error {
	if err := ts.checkOpen(); err != nil {
		return err
	}
	idx, err := ts.declaredOwnerIndex(label, key)
	if err != nil {
		return err
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if err := ts.writePending(idx); err != nil {
		return err
	}
	if err := idx.db.Update(func(txn *badgerv4.Txn) error { return txn.Set(ownerReadyKey(label, key), nil) }); err != nil {
		return fmt.Errorf("graph: mark owner index ready: %w", err)
	}
	if err := idx.sync(); err != nil {
		return err
	}
	idx.ready[ownerDecl{label, key}] = struct{}{}
	return nil
}

// UniqueOwnerIndexReady reports whether (label, key)'s index may answer
// lookups (MarkUniqueOwnerIndexReady).
func (ts *Store) UniqueOwnerIndexReady(label uint16, key string) bool {
	ts.ownerIdxMu.Lock()
	idx := ts.ownerIdx
	ts.ownerIdxMu.Unlock()
	if idx == nil {
		return false
	}
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	_, ok := idx.ready[ownerDecl{label, key}]
	return ok
}

// UniqueOwner returns the last claimant of valueKey under (label, key); the
// caller checks that its row holds the value.
func (ts *Store) UniqueOwner(label uint16, key, valueKey string) (types.NodeID, bool, error) {
	if err := ts.checkOpen(); err != nil {
		return 0, false, err
	}
	idx, err := ts.declaredOwnerIndex(label, key)
	if err != nil {
		return 0, false, err
	}
	k := ownerKey(label, key, valueKey)
	if v, ok := idx.pend.claim(k); ok {
		return types.NodeID(binary.BigEndian.Uint64(v)), true, nil // #nosec G115 -- an ID's bits round-trip
	}
	var id types.NodeID
	found := false
	err = idx.read(func(txn *badgerv4.Txn) error {
		item, err := txn.Get(k)
		if errors.Is(err, badgerv4.ErrKeyNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		return item.Value(func(v []byte) error {
			if len(v) != 8 {
				return fmt.Errorf("graph: owner index: malformed claim of %d bytes", len(v))
			}
			id, found = types.NodeID(binary.BigEndian.Uint64(v)), true // #nosec G115 -- an ID's bits round-trip
			return nil
		})
	})
	if err != nil {
		return 0, false, fmt.Errorf("graph: read owner: %w", err)
	}
	return id, found, nil
}

// declaredOwnerIndex is the open owner index when (label, key) is declared.
func (ts *Store) declaredOwnerIndex(label uint16, key string) (*ownerIndex, error) {
	ts.ownerIdxMu.Lock()
	idx := ts.ownerIdx
	ts.ownerIdxMu.Unlock()
	if idx != nil {
		idx.mu.RLock()
		_, ok := idx.declared[ownerDecl{label, key}]
		idx.mu.RUnlock()
		if ok {
			return idx, nil
		}
	}
	return nil, fmt.Errorf("%w: label %d key %q", ErrUniqueOwnerIndexNotDeclared, label, key)
}

// clearOwnerIndex removes every declaration and claim (Clear).
func (ts *Store) clearOwnerIndex() error {
	ts.ownerIdxMu.Lock()
	defer ts.ownerIdxMu.Unlock()
	idx := ts.ownerIdx
	if idx == nil {
		return nil
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if err := ts.writePending(idx); err != nil {
		return err
	}
	idx.syncMu.Lock() // no batch installs a view between these two
	defer idx.syncMu.Unlock()
	idx.stale()
	defer idx.renew()
	if err := idx.db.DropPrefix([]byte{'U'}, []byte{'R'}, []byte{'D'}, []byte{dayEntryTag}, []byte{edgeEntryTag}); err != nil {
		return fmt.Errorf("graph: clear owner index: %w", err)
	}
	ts.dayEntries.reset()
	ts.dayTypes.reset() // the marker stays: the index holds no day entry
	idx.declared = make(map[ownerDecl]struct{})
	idx.ready = make(map[ownerDecl]struct{})
	return nil
}

// sync makes every write so far durable (a no-op in memory).
func (idx *ownerIndex) sync() error {
	idx.syncMu.Lock()
	defer idx.syncMu.Unlock()
	idx.dirty.Store(false)
	if err := idx.db.Sync(); err != nil {
		idx.dirty.Store(true)
		return fmt.Errorf("graph: sync owner index: %w", err)
	}
	return nil
}

// syncOwnerIndexBeforeRows is every non-reference shard's Config.BeforeFlushRows
// and the first step of the reference shard's: before every flush of rows it
// writes the pending entries as one batch, which include the claims and day
// entries of those rows (an entry is put before its row enters the flush's
// snapshot), so no row reaches the disk ahead of its entries. Before a flush
// whose rows become durable (SyncWrites, DurableFlush) it syncs the index. A
// store that keeps the day entries syncs before every flush: an unsynced
// flush's rows can reach the disk before a power loss, and a row kept without
// its day entry would be missing from the by-start read, which nothing
// rebuilds. A failed batch keeps its entries pending and fails the flush.
func (ts *Store) syncOwnerIndexBeforeRows(durable bool) error {
	if h := ts.flushRowsHook; h != nil {
		h()
	}
	if err := ts.savePendingRegistries(); err != nil {
		return fmt.Errorf("graph: save registries before rows: %w", err)
	}
	ts.ownerIdxMu.Lock()
	idx := ts.ownerIdx
	ts.ownerIdxMu.Unlock()
	if idx == nil {
		return nil
	}
	idx.syncMu.Lock()
	defer idx.syncMu.Unlock()
	if err := ts.writePendingLocked(idx); err != nil {
		return err
	}
	if !durable && !ts.adjByStart && !idx.leaseSync.Swap(false) {
		return nil
	}
	if !idx.dirty.Swap(false) {
		return nil
	}
	if err := idx.db.Sync(); err != nil {
		idx.dirty.Store(true)
		return fmt.Errorf("graph: sync owner index: %w", err)
	}
	ts.ownerIdxSyncs.Add(1)
	return nil
}

// closeOwnerIndex closes the owner index (Close).
func (ts *Store) closeOwnerIndex() error {
	ts.ownerIdxMu.Lock()
	defer ts.ownerIdxMu.Unlock()
	if ts.ownerIdx == nil {
		return nil
	}
	err := ts.writePending(ts.ownerIdx)
	err = errors.Join(err, ts.ownerIdx.close())
	ts.ownerIdx = nil
	return err
}

var _ storecontract.UniqueOwnerIndexCapability = (*Store)(nil)
