package tiered

import (
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	registrypkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/registry"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/badger"
)

// Flushers of a writable store. Every writable shard, each part of a day and the reference shard, flushes on its
// own goroutine when its buffer fills or every FlushInterval (badger.Config.FlushInBackground); no writer flushes.
// Before a shard writes its rows, the key-index entries and the registry names those rows need are written, and
// synced where a row could reach the disk before them (keysBeforeRows). One goroutine writes the key index: ahead,
// whenever keyAheadEntries wait, and once for every shard that waits, with one sync for all of them. The reference
// shard writes its rows after every other shard's rows buffered before them (flushRowShardsBeforeReference).

// keyAheadEntries is how many pending key-index entries wake the index's flusher to write them ahead of the rows.
const keyAheadEntries = 4096

// indexFlusher is the key index's flusher.
type indexFlusher struct {
	on    bool          // a writable store: its shards flush in the background and wait here before their rows
	kick  chan struct{} // a shard waits for its entries
	ahead chan struct{} // keyAheadEntries wait (ownerPending.ahead)
	stop  chan struct{}
	done  chan struct{}

	mu       sync.Mutex
	running  bool          // the goroutine runs; a shard waits only then
	next     chan struct{} // closed when the next round to start has ended
	started  uint64        // rounds started
	wantSync bool          // a shard that waits needs its entries synced
	written  uint64        // key-index puts up to this count are written
	synced   uint64        // and synced
	saved    uint64        // registry changes up to this count are saved
	err      error         // the last failed round's error
	errRound uint64        // that round's number
	// The round that runs: closed when it ends, nil between rounds; once it took the pending entries, the puts and
	// registry changes it writes and whether it syncs them. A shard those cover waits for it, not for the next.
	flight      chan struct{}
	flightTook  bool
	flightPuts  uint64
	flightNames uint64
	flightSync  bool

	// names counts the registry changes a writer made (deferRegistries, SavePropertyKeyRegistry); a round saves
	// them before it writes the key index.
	names      atomic.Uint64
	regMu      sync.Mutex
	regPending *registryNames
	keysDirty  atomic.Bool
}

type registryNames struct{ labels, relTypes []string }

func newIndexFlusher(on bool) indexFlusher {
	if !on {
		return indexFlusher{}
	}
	return indexFlusher{on: true, kick: make(chan struct{}, 1), ahead: make(chan struct{}, 1), next: make(chan struct{})}
}

// startFlushers starts the key index's flusher; shards opened before it write the key index themselves
// (keysBeforeRows).
func (ts *Store) startFlushers() {
	f := &ts.keys
	if !f.on {
		return
	}
	f.stop = make(chan struct{})
	f.done = make(chan struct{})
	f.mu.Lock()
	f.running = true
	f.mu.Unlock()
	go ts.indexFlushLoop()
}

// stopFlushers ends the key index's flusher after its round and wakes every shard that waits; they then write the
// key index themselves.
func (ts *Store) stopFlushers() {
	f := &ts.keys
	f.mu.Lock()
	if !f.running {
		f.mu.Unlock()
		return
	}
	f.running = false
	f.mu.Unlock()
	close(f.stop)
	<-f.done
	f.mu.Lock()
	close(f.next)
	f.next = make(chan struct{})
	f.mu.Unlock()
}

func (ts *Store) indexFlushLoop() {
	f := &ts.keys
	defer close(f.done)
	every := ts.flushInt
	if every <= 0 {
		every = badger.DefaultFlushInterval
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-f.stop:
			return
		case <-t.C:
		case <-f.kick:
		case <-f.ahead:
		}
		ts.indexRound()
	}
}

// indexRound saves the registry names a writer changed, writes the pending key-index entries and syncs them when a
// waiting shard or a valid-time lease needs it; then it wakes the shards that wait for it.
func (ts *Store) indexRound() {
	f := &ts.keys
	f.mu.Lock()
	f.started++
	n, done, wantSync := f.started, f.next, f.wantSync
	f.next, f.wantSync = make(chan struct{}), false
	names := f.names.Load()
	f.flight, f.flightTook, f.flightNames = done, false, names
	f.mu.Unlock()
	var puts uint64
	synced := false
	err := ts.savePendingRegistries()
	if err == nil {
		puts, synced, err = ts.writeIndexAhead(wantSync, func(puts uint64, sync bool) {
			f.mu.Lock()
			f.flightTook, f.flightPuts, f.flightSync = true, puts, sync
			f.mu.Unlock()
		})
	}
	f.mu.Lock()
	f.flight = nil
	if err != nil {
		f.err, f.errRound = err, n
	} else {
		f.saved = max(f.saved, names)
		f.written = max(f.written, puts)
		if synced {
			f.synced = max(f.synced, puts)
		}
	}
	f.mu.Unlock()
	close(done)
	if err != nil {
		slog.Error("graph: tiered: write the key index", "error", err)
	}
}

// writeIndexAhead writes the pending key-index entries, syncs them when sync is set or a lease waits, and returns
// the puts written and whether they are synced. took learns the puts it writes and whether it syncs them, once it
// has taken them.
func (ts *Store) writeIndexAhead(sync bool, took func(puts uint64, sync bool)) (uint64, bool, error) {
	ts.ownerIdxMu.Lock()
	idx := ts.ownerIdx
	ts.ownerIdxMu.Unlock()
	if idx == nil {
		return 0, true, nil
	}
	idx.syncMu.Lock()
	defer idx.syncMu.Unlock()
	puts, lease, err := ts.writePendingCounted(idx, func(puts uint64, lease bool) { took(puts, sync || lease) })
	if err != nil {
		return 0, false, err
	}
	if !lease && !sync {
		return puts, !idx.dirty.Load(), nil
	}
	if !idx.dirty.Swap(false) {
		return puts, true, nil
	}
	if err := idx.db.Sync(); err != nil {
		idx.dirty.Store(true)
		if lease {
			idx.leaseSync.Store(true)
		}
		return 0, false, fmt.Errorf("graph: sync owner index: %w", err)
	}
	ts.ownerIdxSyncs.Add(1)
	return puts, true, nil
}

// keysBeforeRows is every non-reference shard's Config.BeforeFlushRows and the first step of the reference shard's:
// the key-index entries and registry names put before the call are written before the rows, and synced when the
// rows become durable or the store keeps day entries (syncOwnerIndexBeforeRows says why). While the index's flusher
// runs, the shard waits for the running round when that took them, else for the next; without the flusher it writes
// them itself.
func (ts *Store) keysBeforeRows(durable bool) error {
	f := &ts.keys
	ts.ownerIdxMu.Lock()
	idx := ts.ownerIdx
	ts.ownerIdxMu.Unlock()
	var puts uint64
	if idx != nil {
		puts = idx.pend.count()
	}
	names := f.names.Load()
	needSync := durable || ts.adjByStart
	for {
		f.mu.Lock()
		if !f.running {
			f.mu.Unlock()
			return ts.syncOwnerIndexBeforeRows(durable)
		}
		if f.saved >= names && f.written >= puts && (!needSync || f.synced >= puts) {
			f.mu.Unlock()
			return nil
		}
		ch, mine := f.next, f.started
		inFlight := f.flight != nil && f.flightTook && f.flightPuts >= puts && f.flightNames >= names &&
			(!needSync || f.flightSync)
		if inFlight {
			ch = f.flight
		} else if needSync {
			f.wantSync = true
		}
		f.mu.Unlock()
		if !inFlight {
			select {
			case f.kick <- struct{}{}:
			default:
			}
		}
		<-ch
		f.mu.Lock()
		failed, err := f.errRound > mine, f.err
		f.mu.Unlock()
		if failed {
			return fmt.Errorf("graph: tiered: key index before rows: %w", err)
		}
	}
}

// savePendingRegistries writes the registries a writer changed since the last round, before any row that names
// them (indexRound, syncOwnerIndexBeforeRows, Close).
func (ts *Store) savePendingRegistries() error {
	f := &ts.keys
	if !f.on {
		return nil
	}
	f.regMu.Lock()
	defer f.regMu.Unlock()
	if p := f.regPending; p != nil {
		if err := saveRegistryFile(ts.regFile, p.labels, p.relTypes); err != nil {
			return err
		}
		f.regPending = nil
	}
	if f.keysDirty.Swap(false) {
		if reg := ts.propKeyReg.Load(); reg != nil && ts.refShard != nil {
			if err := ts.refShard.SavePropertyKeyRegistry(reg); err != nil {
				f.keysDirty.Store(true)
				return err
			}
		}
	}
	return nil
}

// deferRegistries keeps the names for the key index's next round when its flusher runs; false when the caller
// saves them itself.
func (ts *Store) deferRegistries(labels *registrypkg.LabelRegistry, relTypes *registrypkg.RelTypeRegistry) bool {
	f := &ts.keys
	if !f.isRunning() {
		return false
	}
	f.regMu.Lock()
	f.regPending = &registryNames{labels: labels.ExportNames(), relTypes: relTypes.ExportNames()}
	f.regMu.Unlock()
	f.names.Add(1)
	return true
}

// deferPropertyKeys marks the property-key registry for the key index's next round when its flusher runs; false
// when the caller saves it itself.
func (ts *Store) deferPropertyKeys() bool {
	f := &ts.keys
	if !f.isRunning() {
		return false
	}
	f.keysDirty.Store(true)
	f.names.Add(1)
	return true
}

func (f *indexFlusher) isRunning() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.running
}

// flushRowShardsBeforeReference is the reference shard's badger.Config.BeforeFlushRows. It writes the key index
// (keysBeforeRows), then flushes every open writable non-reference shard side by side, durably when the reference
// rows will be synced (durable). So every reference flush writes its rows only after the rows buffered before them
// on other shards: a reference row (an ai-soc cut record) is never durable while rows it names are still in RAM. A
// shard that is closing is waited for until its Close's final flush has run; a failed one leaves rowWriters.lost
// set. An error fails the reference flush, which keeps its rows pending.
//
// Lock order: the reference shard's flushMu, then each row shard's flushMu; no row shard's flush, Close or hook
// takes the reference shard's flushMu (its writes to the reference shard, the commit floor, the change-log watermark
// and the property-key registry, are direct meta writes).
func (ts *Store) flushRowShardsBeforeReference(durable bool) error {
	if err := ts.keysBeforeRows(durable); err != nil {
		return err
	}
	ts.rowWriters.mu.Lock()
	stores := make([]*BadgerStore, 0, len(ts.rowWriters.open))
	dones := make([]chan struct{}, 0, len(ts.rowWriters.open))
	for s, done := range ts.rowWriters.open {
		stores = append(stores, s)
		dones = append(dones, done)
	}
	ts.rowWriters.mu.Unlock()
	errs := make([]error, len(stores)+1)
	var wg sync.WaitGroup
	for i, s := range stores {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var err error
			if durable && !ts.inMemory {
				err = s.DurableFlush()
			} else {
				err = s.Flush()
			}
			if err != nil && s.Closing() {
				<-dones[i] // its close's final flush takes the rows
				err = nil
			}
			errs[i] = err
		}()
	}
	wg.Wait()
	errs[len(stores)] = ts.rowWriters.lostErr()
	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("graph: tiered: flush shards before the reference shard: %w", err)
	}
	return nil
}
