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

// flushTick is the store's one flush: every FlushInterval, or when a shard's write buffer reaches its bound, it
// takes every writable shard's snapshot, writes the registries and the key index and syncs them once, then writes
// every shard's rows side by side and the reference shard's last. No writer flushes or syncs (badger.Config.FlushKick).
type flushTick struct {
	on      bool // a writable store: the shards hand their flushes to the tick
	running atomic.Bool
	kick    chan struct{}
	stop    chan struct{}
	done    chan struct{}
	ticks   atomic.Int64

	// The registries a writer changed, saved by the next tick before any row (SaveRegistries,
	// SavePropertyKeyRegistry); under regMu.
	regMu      sync.Mutex
	regPending *registryNames
	keysDirty  atomic.Bool
}

type registryNames struct{ labels, relTypes []string }

// startTick starts the tick goroutine; shards opened before it flush as without it (kickTick).
func (ts *Store) startTick() {
	if !ts.tick.on {
		return
	}
	ts.tick.kick = make(chan struct{}, 1)
	ts.tick.stop = make(chan struct{})
	ts.tick.done = make(chan struct{})
	ts.tick.running.Store(true)
	go ts.tickLoop()
}

// stopTick ends the tick goroutine after its current tick; the shards' closes flush what is left.
func (ts *Store) stopTick() {
	if !ts.tick.running.Swap(false) {
		return
	}
	close(ts.tick.stop)
	<-ts.tick.done
}

// kickTick is every shard's badger.Config.FlushKick: it wakes the tick without blocking and reports whether one runs.
func (ts *Store) kickTick() bool {
	if !ts.tick.running.Load() {
		return false
	}
	select {
	case ts.tick.kick <- struct{}{}:
	default:
	}
	return true
}

func (ts *Store) tickLoop() {
	defer close(ts.tick.done)
	every := ts.flushInt
	if every <= 0 {
		every = badger.DefaultFlushInterval
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ts.tick.stop:
			return
		case <-t.C:
		case <-ts.tick.kick:
		}
		if err := ts.flushAll(); err != nil {
			slog.Error("graph: tiered: flush tick failed", "error", err)
		}
	}
}

// flushAll is one tick. The reference shard's snapshot comes first, then every other writable shard's, so a row
// buffered before a reference row is in this tick; then one write and sync of the registries and the key index
// covers every snapshot; then the shards write their rows side by side, and the reference shard after them.
func (ts *Store) flushAll() error {
	ts.tick.ticks.Add(1)
	ref, refCheckin, err := ts.checkoutRefShard()
	if err != nil {
		if errors.Is(err, ErrStoreClosed) {
			return nil
		}
		return err
	}
	defer refCheckin()
	var (
		once     sync.Once
		onceErr  error
		snapped  sync.WaitGroup
		rowsDone = make(chan struct{})
		rowsErr  error
		refErr   error
		refWG    sync.WaitGroup
	)
	syncOnce := func(durable bool) error {
		once.Do(func() { onceErr = ts.syncOwnerIndexBeforeRows(durable) })
		return onceErr
	}
	refSnapped := make(chan struct{})
	refWG.Add(1)
	go func() {
		defer refWG.Done()
		refErr = ref.FlushWith(badger.FlushSteps{
			AfterSnapshot: func() { close(refSnapped) },
			BeforeRows: func(durable bool) error {
				<-rowsDone
				if rowsErr != nil {
					return rowsErr
				}
				return syncOnce(durable)
			},
		})
	}()
	<-refSnapped
	ts.rowWriters.mu.Lock()
	stores := make([]*BadgerStore, 0, len(ts.rowWriters.open))
	dones := make([]chan struct{}, 0, len(ts.rowWriters.open))
	for s, done := range ts.rowWriters.open {
		stores = append(stores, s)
		dones = append(dones, done)
	}
	ts.rowWriters.mu.Unlock()
	snapped.Add(len(stores))
	errs := make([]error, len(stores))
	var wg sync.WaitGroup
	for i, s := range stores {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := s.FlushWith(badger.FlushSteps{
				AfterSnapshot: snapped.Done,
				BeforeRows: func(durable bool) error {
					snapped.Wait()
					return syncOnce(durable)
				},
			})
			if err != nil && s.Closing() {
				<-dones[i] // its close's final flush takes the rows
				err = nil
			}
			errs[i] = err
		}()
	}
	wg.Wait()
	errs = append(errs, ts.rowWriters.lostErr())
	if err := errors.Join(errs...); err != nil {
		rowsErr = fmt.Errorf("graph: tiered: flush tick: %w", err)
	}
	close(rowsDone)
	refWG.Wait()
	if refErr != nil && ref.Closing() {
		refErr = nil
	}
	return errors.Join(rowsErr, refErr)
}

// savePendingRegistries writes the registries a writer changed since the last tick, before any row that names
// them (syncOwnerIndexBeforeRows, Close).
func (ts *Store) savePendingRegistries() error {
	if !ts.tick.on {
		return nil
	}
	ts.tick.regMu.Lock()
	defer ts.tick.regMu.Unlock()
	if p := ts.tick.regPending; p != nil {
		if err := saveRegistryFile(ts.regFile, p.labels, p.relTypes); err != nil {
			return err
		}
		ts.tick.regPending = nil
	}
	if ts.tick.keysDirty.Swap(false) {
		if reg := ts.propKeyReg.Load(); reg != nil && ts.refShard != nil {
			if err := ts.refShard.SavePropertyKeyRegistry(reg); err != nil {
				ts.tick.keysDirty.Store(true)
				return err
			}
		}
	}
	return nil
}

// deferRegistries keeps the names for the next write of rows when a tick runs; false when the caller saves them
// itself.
func (ts *Store) deferRegistries(labels *registrypkg.LabelRegistry, relTypes *registrypkg.RelTypeRegistry) bool {
	if !ts.tick.running.Load() {
		return false
	}
	ts.tick.regMu.Lock()
	ts.tick.regPending = &registryNames{labels: labels.ExportNames(), relTypes: relTypes.ExportNames()}
	ts.tick.regMu.Unlock()
	return true
}
