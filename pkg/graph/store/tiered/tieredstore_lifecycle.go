package tiered

import (
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
)

// setStoreLocked installs store on es and counts it when es is cold. Caller
// holds es.shardMu.
func (es *EventShard) setStoreLocked(ts *Store, store *BadgerStore) {
	es.installStoreLocked(ts, store, true)
}

// installStoreLocked is setStoreLocked; counted false installs a transient
// read handle uncounted (openColdReadOnlyLocked without room under the cap).
// Caller holds es.shardMu.
func (es *EventShard) installStoreLocked(ts *Store, store *BadgerStore, counted bool) {
	es.store = store
	es.seedRelHull(store)
	es.hotArena = false   // every install but a hot open is warm-size or read-only
	es.coldOpened = false // every install but a cold open (the callers set it after)
	if counted {
		es.countColdStoreLocked(ts)
	}
	es.noteHandle()
}

// countColdStoreLocked counts es's open store in ts.openColdShards once while
// es is cold. A store can become a cold shard's without a cold open — a warm
// shard demoted by rotation keeps its handle — so the demotion calls this too;
// otherwise the close of that handle would decrement a count it never added
// and every later check-in would retain past the cap. Caller holds es.shardMu.
//
// The count is the handles the cap governs (R3-1 OVERCAP): the writable ones
// and the read-only ones opened full. A handle a cold open made
// (EventShard.coldOpened, which installStoreLocked clears before it counts and
// openColdLocked / openColdReadOnlyLocked set after) was counted at its install
// or is a transient read handle installed uncounted; a later call (the
// rotation's demotion, closeEmptyDemotedShardsLocked) leaves it so, since a
// read can open a just-demoted shard between the tier flip and that call (the
// handle sweep's swap left it closed). The transient handle's check-in closes
// it, and the idle tick's cap pass does not list it.
func (es *EventShard) countColdStoreLocked(ts *Store) {
	if es.store != nil && !es.coldCounted && !es.coldOpened && es.currentTier() == TierCold {
		es.coldCounted = true
		ts.openColdShards.Add(1)
	}
}

// openColdLocked lazily opens the closed cold shard es writable for an access,
// installs and counts it (ShardInfo.ColdOpens) and syncs its indexes. Every
// writable open of an access comes through here (a write's checkout, the
// upgrade of a read-only handle, a plain read's repair open), and after it the
// shard may have changed: the handle sweep's give-up count starts again, so
// the close that follows may queue the shard. The sweep's own repair opens
// with openColdWritableStoreLocked and keeps its count. Caller holds
// es.shardMu.
func (es *EventShard) openColdLocked(ts *Store) error {
	es.settleTries = 0
	if err := es.openColdWritableStoreLocked(ts); err != nil {
		return err
	}
	es.coldOpens.Add(1)
	ts.coldOpensWritable.Add(1)
	return nil
}

// openColdWritableStoreLocked is openColdLocked without the access count: the
// open itself, also the handle sweep's for a settle step, which no access
// asked for. A writable shard can gain rows, so before it opens its no-rows
// mark and sealed counts leave the saved catalog (label and type doors skip a
// shard by them). Caller holds es.shardMu.
func (es *EventShard) openColdWritableStoreLocked(ts *Store) error {
	if err := es.unsealForWriteLocked(ts); err != nil {
		return err
	}
	// A shard whose small handle the sweep closed for its writes opens at
	// MemTableSize once (coldGrowOwedLocked).
	store, err := ts.openColdBadgerStoreWithRecovery(es.path, es.growNext)
	if err != nil {
		return fmt.Errorf("graph: lazy-open cold shard %s: %w", es.name, err)
	}
	es.growNext = false
	es.setStoreLocked(ts, store)
	es.coldOpened = true
	ts.syncColdShardIndexes(store, es.name)
	return nil
}

// unsealForWriteLocked removes the no-rows mark and sealed counts before a
// writable open, and marks the shard for recovery (ShardEntry.Recover) in the
// same save: a kill while the handle is open leaves the mark for New. Caller
// holds es.shardMu; readers must not skip new writes.
func (es *EventShard) unsealForWriteLocked(ts *Store) error {
	if err := ts.checkWritable(); err != nil {
		return err
	}
	if err := es.wakeNoRowsLocked(ts); err != nil {
		return err
	}
	changed := es.dropCachedCounts(ts)
	if !ts.inMemory {
		changed = ts.catalog.SetShardRecover(es.name, true) || changed
	}
	if changed {
		if err := ts.catalog.Save(); err != nil {
			return fmt.Errorf("graph: save catalog before opening sealed shard %s: %w", es.name, err)
		}
	}
	return nil
}

// openColdReadOnlyLocked lazily opens the closed cold shard es read-only for
// a reader (COLDRO): about 1 ms and 3 MB of heap where a writable open costs
// about 28 ms and 94 MB. It opens writable instead
// when the read-only open fails (an unclean WAL needs a writable recovery) or
// when the shard's index definitions differ from the anchor's, which only a
// writable open syncs. A read tally refuses before that recovery or repair,
// whose maintenance work cannot be charged, and hands that work to the handle
// sweep (sweepOweRepairLocked). Caller holds es.shardMu.
//
// The open picks the handle's form and the form binds its fate (R3-1
// OVERCAP). With room under MaxOpenColdShards
// (cap > 0 and the open cold count below it, read once here) the handle opens
// full and is counted, and checkinReadStore keeps it while the count is at
// most the cap. Without room, or at cap 0, it opens transient (coldReadCfg)
// and is installed uncounted, outside the cap, and its check-in closes it
// whatever the count is then. A cap that fills between a full open and its
// check-in closes that handle there (one full open lost); a cap that frees
// while a transient handle is in flight leaves it to close, and the shard's
// next read opens full. The writable fallback is counted as every writable
// cold handle is.
func (es *EventShard) openColdReadOnlyLocked(ts *Store, tally *storecontract.ReadTally) error {
	full := ts.maxOpenColdShards > 0 && ts.openColdShards.Load() < int64(ts.maxOpenColdShards)
	cfg := ts.coldReadCfg(es.path, full)
	cfg.OpenReadTally = tally
	store, err := ts.newShardStore(cfg)
	if err != nil {
		if tally == nil {
			return es.openColdLocked(ts)
		}
		// Only a refused recovery (the open's "unsupported": an unclean WAL,
		// a staged flush, a missing or dirty image) is work the shard owes. A
		// numeric limit the open reached is the read's own refusal, and any
		// other error (a missing directory) no writable open would mend.
		var refused *storecontract.ReadBudgetError
		if !errors.As(err, &refused) {
			return fmt.Errorf("graph: read-only open of cold shard %s: %w", es.name, errors.Join(err, tally.RefuseUnsupported()))
		}
		if refused.Limit != "unsupported" {
			return err
		}
		ts.sweepOweRepairLocked(es)
		return fmt.Errorf("graph: cold shard %s needs writable recovery: %w", es.name, err)
	}
	if match, merr := ts.anchoredIndexesMatch(store); merr != nil || !match {
		if cerr := store.Close(); cerr != nil {
			return fmt.Errorf("graph: close read-only cold shard %s: %w", es.name, cerr)
		}
		// Repairing index definitions scans rows and writes new indexes. It
		// has no read tally, so a budgeted read must stop before the repair's
		// writable open. A plain read can heal the shard before a retry.
		if tally != nil {
			ts.sweepOweRepairLocked(es)
			return tally.RefuseUnsupported()
		}
		return es.openColdLocked(ts)
	}
	if tally != nil {
		// This open refuses every directory that needs a writable one, so
		// its success is the proof a recovery mark doubts: the mark goes (in
		// memory; the next save writes it), and the check-in close then hands
		// the shard to the sweep for whatever its seal lacks. A plain read's
		// open proves nothing (it rebuilds in memory what is missing). The
		// proof is news to the sweep too: a shard it gave up repairing may
		// be settled again.
		if ts.catalog.SetShardRecover(es.name, false) {
			es.settleTries = 0
		}
	}
	es.coldOpens.Add(1)
	es.installStoreLocked(ts, store, full)
	es.coldOpened = true
	es.storeRO = true
	es.noteHandle()
	return nil
}

// openColdWritableLocked makes es's store writable: it opens the closed cold
// shard, or replaces its read-only handle. The writable open needs the
// directory lock the read-only handle shares, so a replacement runs once the
// handle's readers are gone (the caller's own pins, own, and a meter's hold,
// which has no read in flight, excepted): it waits for them with the gate
// open, and closes the gate once they are gone. It keeps es.shardMu from the
// look that closed the gate to the close of the handle, so a checkout that
// waits for no gate pins the old handle before that look or the new one after
// it. Caller holds es.shardMu, again on return.
func (es *EventShard) openColdWritableLocked(ts *Store, own int64) error {
	if es.store == nil {
		return es.openColdLocked(ts)
	}
	if es.activeReqs.Load()-es.holdPins.Load() > own {
		gate := newGateWait(own, false, false)
		for !es.tryGateLocked(gate) {
			es.shardMu.Unlock()
			if h := ts.upgradeWaitHook; h != nil {
				h()
			}
			time.Sleep(gatePoll)
			es.shardMu.Lock()
		}
		defer es.openGateLocked(gate.done)
		if h := ts.upgradeGatedHook; h != nil {
			h()
		}
		if es.store == nil { // the idle sweep closed it meanwhile
			return es.openColdLocked(ts)
		}
		if !es.storeRO { // another writer upgraded it meanwhile
			return nil
		}
	}
	// A failed close detaches and fences (a reader must not pin it).
	if err := es.closeStoreLocked(ts, "close read-only cold shard"); err != nil {
		return err
	}
	return es.openColdLocked(ts)
}

// writableColdLocked prepares every writable cold checkout: charge and open
// or upgrade if needed, wake a no-rows mark, and schedule growth of a small
// handle. own is the caller's pin count. Caller holds es.shardMu.
func (es *EventShard) writableColdLocked(ts *Store, own int64, opens *storecontract.ReadTally) (bool, error) {
	opened := es.store == nil || es.storeRO
	if opened {
		if opens == nil {
			// A write, which no read budget admits: when a meter holds the
			// shard, the write is its caller's, and the open or the upgrade of
			// the handle held read-only is counted there, not refused.
			es.heldBy.Load().NoteShardOpen()
		} else if err := es.chargeOpen(opens); err != nil {
			return false, err
		}
		if err := es.openColdWritableLocked(ts, own); err != nil {
			return false, err
		}
	}
	// The handle is writable and nothing is written yet: no day named
	// from this shard before now is trusted.
	es.writeEpoch.Add(1)
	if err := es.wakeNoRowsLocked(ts); err != nil {
		return opened, err
	}
	ts.pendColdGrowLocked(es)
	return opened, nil
}

// closeStoreLocked closes es's installed store and detaches it whatever Close
// says (Close may have closed the DB despite its error); a failed Close is the
// store's sticky fault (the fence: every checkout refuses it until
// RecoverBackgroundError or a reopen). Every close of an installed event shard
// handle runs through it, Store.Close's excepted (ts.closed refuses all):
// the idle close, the cap pass, the check-in close, the writable upgrade, the
// empty demoted shard's close, the handle sweep, MoveShard, the retention drop
// and Clear. The error is "graph: <what> <shard>: <cause>". Caller holds
// es.shardMu.
//
// It is also where a closed cold shard enters the handle sweep's owed list: a
// close that leaves the shard's seal incomplete (no former-label set, which a
// close on a read's or a write's path does not build) queues it for a settle
// step (sweepOweClosedLocked), whichever caller closed it.
func (es *EventShard) closeStoreLocked(ts *Store, what string) error {
	store, writable := es.store, !es.storeRO && es.currentTier() == TierCold
	err := store.Close()
	es.clearStoreLocked(ts)
	es.noteCloseLocked(ts, store, writable, err)
	if err == nil {
		ts.sweepOweClosedLocked(es)
		return nil
	}
	wrapped := fmt.Errorf("graph: %s %s: %w", what, es.name, err)
	ts.recordBackgroundError(wrapped)
	slog.Error("tiered: shard close failed; handle detached, store fenced", "what", what, "shard", es.name, "err", err)
	return wrapped
}

// noteCloseLocked clears es's recovery mark (ShardEntry.Recover) once its
// writable handle store closed without error and wrote its close image: the
// directory then holds no WAL and a close header at its newest version. Any
// other close leaves the mark, so New recovers the shard. Run time clears it
// for a cold shard only (closeStoreLocked): a hot or warm shard's handle is
// swapped, moved or reopened writable without the mark being set again, so it
// keeps the mark until Store.Close. The clear is in memory; the closes save
// the catalog after they seal a cold shard's counts, and a clear left unsaved
// costs the next New one recovery open. Reports whether the mark changed.
// Caller holds es.shardMu.
func (es *EventShard) noteCloseLocked(ts *Store, store *BadgerStore, writable bool, err error) bool {
	if !writable || err != nil || !store.CloseImageWritten() {
		return false
	}
	return ts.catalog.SetShardRecover(es.name, false)
}

// coldInMemoryLocked makes a warm shard whose handle a failed close detached
// cold in memory, the catalog untouched (MoveShard's pattern, shard_move.go,
// and sweepNotReopened's): its next access takes the locked path, which
// opens it, not the warm fast path with no store; a restart reads it warm
// from the catalog. Caller holds es.shardMu.
func (es *EventShard) coldInMemoryLocked() {
	if es.currentTier() == TierWarm {
		es.setTier(TierCold)
	}
}

// rewarmLocked restores a catalog-warm shard after a failed close or reopen
// made it cold in memory. It runs before rotation commits. Caller holds
// ts.mu and es.shardMu after waitMoveLocked; it must not wait for pins while
// holding ts.mu, since their owners may need it to finish.
func (es *EventShard) rewarmLocked(ts *Store) error {
	if es.activeReqs.Load() != 0 {
		return fmt.Errorf("graph: rotation to window %s: its shard is in use", es.name)
	}
	if es.store != nil {
		if err := es.closeStoreLocked(ts, "rotation: close cold handle"); err != nil {
			return err
		}
	}
	if err := es.unsealForWriteLocked(ts); err != nil {
		return err
	}
	store, err := ts.openBadgerStoreWithRecovery(es.path)
	if err != nil {
		return fmt.Errorf("graph: rewarm shard %s: %w", es.name, err)
	}
	if err := ts.syncAnchoredIndexes(store, true); err != nil {
		return fmt.Errorf("graph: restore warm indexes on %s: %w", es.name, errors.Join(err, store.Close()))
	}
	es.growNext = false
	// Install before publishing the warm tier: its fast path reads the
	// handle without shardMu. Uncounted because the shard is becoming warm.
	es.installStoreLocked(ts, store, false)
	es.setTier(TierWarm)
	return nil
}

// clearStoreLocked drops es's store (the caller closed it) and uncounts it.
// Caller holds es.shardMu.
func (es *EventShard) clearStoreLocked(ts *Store) {
	if es.store != nil && !es.storeRO { // a read-only handle wrote nothing: the handoff holds
		es.relHull = storeRelHull(es.store)
	}
	es.store = nil
	es.hotArena = false
	es.coldOpened = false
	es.storeRO = false
	es.readTransientOpen = false
	es.noteHandle()
	if es.coldCounted {
		es.coldCounted = false
		ts.openColdShards.Add(-1)
	}
}

// checkoutStore returns the BadgerStore and increments activeReqs to prevent
// idle-close from closing the store while the caller is still using it.
// Caller must call checkinStore() when done (typically via defer).
//
// For hot/warm shards: zero overhead (direct pointer return + atomic increment).
// For cold shards: acquires shardMu, opens if nil, increments activeReqs while
// still holding the lock to prevent TOCTOU race with closeIdleShards.
func (es *EventShard) checkoutStore(ts *Store) (*BadgerStore, error) {
	es.askPin(true)
	if err := ts.backgroundError(); err != nil {
		return nil, err
	}
	// Refuse new checkouts after Close has been initiated. Close drains
	// activeReqs per shard before es.store.Close(), so a checkout that
	// races past the drain would see its store closed under it. The
	// activeReqs increment must therefore be guarded by the same flag
	// Close consults; without this gate the spin-wait in Close gives
	// only the illusion of safety. Mirrors ensureRefArchive's
	// ErrStoreClosed semantics.
	if ts.closed.Load() {
		return nil, ErrStoreClosed
	}
	if es.currentTier() != TierCold {
		// Hot/warm: stores are always open, never closed by idle-close, so
		// the checkout stamps no access (EVENTCLOCK: a clock read per
		// checkout); a demoted shard's idle time counts from its last cold
		// access.
		es.pin()
		// Re-check closed AFTER the increment so a concurrent Close that
		// observed activeReqs == 0 between our load and our add doesn't
		// proceed to close the store. If we lost the race, decrement and
		// surface ErrStoreClosed to the caller.
		if ts.closed.Load() {
			es.unpin()
			return nil, ErrStoreClosed
		}
		// A gate is closed: wait for it, then check out whatever the shard
		// is afterwards (shard_move.go).
		if es.moving.Load() {
			es.unpin()
			es.shardMu.Lock()
			es.waitMoveLocked()
			es.shardMu.Unlock()
			return es.checkoutStore(ts)
		}
		if es.currentTier() == TierCold {
			es.shardMu.Lock()
			es.waitMoveLocked()
			if _, err := es.writableColdLocked(ts, 1, nil); err != nil {
				es.unpin()
				es.shardMu.Unlock()
				return nil, err
			}
			es.readTransientOpen = false
			store := es.store
			es.shardMu.Unlock()
			es.countWrite()
			es.countAccess()
			return store, nil
		}
		es.countWrite()
		es.countAccess()
		return es.store, nil
	}
	// Cold shard: acquire shardMu to atomically open + increment activeReqs.
	// This prevents closeIdleShards from closing the store between open and
	// the activeReqs increment (the v3.0.30 TOCTOU bug).
	es.shardMu.Lock()
	es.waitMoveLocked()
	if ts.closed.Load() {
		es.shardMu.Unlock()
		return nil, ErrStoreClosed
	}
	if _, err := es.writableColdLocked(ts, 0, nil); err != nil {
		es.shardMu.Unlock()
		return nil, err
	}
	es.readTransientOpen = false
	es.pin()
	if ts.closed.Load() {
		es.unpin()
		es.shardMu.Unlock()
		return nil, ErrStoreClosed
	}
	es.lastAccess.Store(time.Now().UnixMilli())
	store := es.store
	es.shardMu.Unlock()
	es.countWrite()
	es.countAccess()
	return store, nil
}

// checkoutStoreForRead pins a shard for read-only fanout work.
//
// With MaxOpenColdShards > 0 a cold shard this opens while the cap has room
// opens full and STAYS open after its read, until the idle timer or the cap
// pass closes it; one opened with the cap full opens transient and closes at
// its check-in, as every cold read's handle does at MaxOpenColdShards 0
// (openColdReadOnlyLocked, checkinReadStore). Retention spares re-reads of the
// same old data the open: closing at every check-in was measured through a
// caller as 16.9s to open a case whose signals live in demoted shards, and
// 7.5s again on the very next read. The cap keeps that bounded: a DepthAll scan
// across a years-old store holds at most the cap's handles past its reads.
func (es *EventShard) checkoutStoreForRead(ts *Store) (*BadgerStore, func(), error) {
	return es.checkoutForRead(ts, false)
}

// checkoutStoreReadOnly is checkoutStoreForRead for a caller that only reads
// the store: while a move copies the shard it gets the read-only handle on the
// source instead of waiting for the move (MOVEREAD). A caller that may write,
// even through a store it found by a read, uses checkoutStoreForRead.
func (es *EventShard) checkoutStoreReadOnly(ts *Store) (*BadgerStore, func(), error) {
	return es.checkoutForRead(ts, true)
}

// checkoutForRead pins es for a read (checkoutStoreForRead, readOnly false;
// checkoutStoreReadOnly, true) and reports the pin to the test-only
// checkoutHook.
func (es *EventShard) checkoutForRead(ts *Store, readOnly bool) (*BadgerStore, func(), error) {
	return es.checkoutForReadCharged(ts, readOnly, nil)
}

// checkoutForReadCharged is checkoutForRead for a read under a budget (RH
// list R2, READBUDGET step 6): when es is closed, the open is charged to opens
// (store.ReadTally.ShardOpen) under the shard's lock, before the open, and a
// refusal returns the budget error with the shard left closed. An open shard
// charges nothing. A nil opens charges nothing.
func (es *EventShard) checkoutForReadCharged(ts *Store, readOnly bool, opens *storecontract.ReadTally) (*BadgerStore, func(), error) {
	store, release, err := es.pinForRead(ts, readOnly, opens)
	if err == nil {
		release = ts.noteCheckout(es, release)
	}
	return store, release, err
}

// checkoutBudgeted is checkoutStoreReadOnly for one worker of a parallel
// fan-out under a budget (READBUDGET step 6): once the read's meter refused
// (store.ReadMeter.Exceeded), the worker stops before its shard; otherwise
// checkoutForReadCharged. A nil opens is checkoutStoreReadOnly.
func (es *EventShard) checkoutBudgeted(ts *Store, opens *storecontract.ReadTally) (*BadgerStore, func(), error) {
	if err := opens.Exceeded(); err != nil {
		return nil, func() {}, err
	}
	return es.checkoutForReadCharged(ts, true, opens)
}

func (es *EventShard) pinForRead(ts *Store, readOnly bool, opens *storecontract.ReadTally) (*BadgerStore, func(), error) {
	es.askPin(!readOnly)
	noop := func() {}
	if err := ts.backgroundError(); err != nil {
		return nil, noop, err
	}
	if ts.closed.Load() {
		return nil, noop, ErrStoreClosed
	}
	if es.currentTier() != TierCold {
		if !readOnly {
			store, err := es.checkoutStore(ts)
			if err != nil {
				return nil, noop, err
			}
			return store, es.checkinStore, nil
		}
		// Hot/warm: the open store, pinned as checkoutStore does; a moving
		// shard takes the locked path, which reads its source.
		es.pin()
		if ts.closed.Load() {
			es.unpin()
			return nil, noop, ErrStoreClosed
		}
		if !es.moving.Load() && es.currentTier() != TierCold {
			es.countAccess()
			return es.store, es.checkinStore, nil
		}
		es.unpin()
	}

	// A holding meter keeps the cold shards opened for it open until its
	// Release (tieredstore_shard_hold.go): room under the bound first, taken
	// without the shard's lock.
	hold := ts.holdModeFor(es, opens)
	if hold != storecontract.ShardHoldNone {
		if err := ts.roomForHeld(opens, hold); err != nil {
			return nil, noop, err
		}
	}
	es.shardMu.Lock()
	if readOnly {
		if store, release, ok := es.waitMoveForReadLocked(); ok {
			es.shardMu.Unlock()
			es.countAccess()
			return store, release, nil
		}
	} else {
		es.waitMoveLocked()
	}
	if ts.closed.Load() {
		es.shardMu.Unlock()
		return nil, noop, ErrStoreClosed
	}
	if !readOnly {
		// A held shard too: a read under a hold opens read-only and leaves the
		// shard's seal as it is; HoldShardsAt asks writable for the days its
		// caller will write, and an upgrade of a handle held read-only is charged.
		opened, err := es.writableColdLocked(ts, 0, opens)
		if err != nil {
			es.shardMu.Unlock()
			return nil, noop, err
		}
		if opened {
			es.readTransientOpen = true
		}
	} else if es.store == nil {
		// A refusal leaves the shard closed.
		if err := es.chargeOpen(opens); err != nil {
			es.shardMu.Unlock()
			return nil, noop, err
		}
		if err := es.openColdReadOnlyLocked(ts, opens); err != nil {
			es.shardMu.Unlock()
			return nil, noop, err
		}
		es.readTransientOpen = true
		// The saved seal stays; the open handle is the direct answer in memory.
		es.counts.Store(nil)
	}
	es.pin()
	if ts.closed.Load() {
		es.unpin()
		es.shardMu.Unlock()
		return nil, noop, ErrStoreClosed
	}
	if hold != storecontract.ShardHoldNone {
		es.activeReqs.Add(1) // the meter's own pin, dropped by releaseHeld
		es.holdPins.Add(1)
		es.heldBy.Store(opens)
		opens.HoldShard(es, func() { es.releaseHeld(ts, opens) })
	}
	es.lastAccess.Store(time.Now().UnixMilli())
	store := es.store
	es.shardMu.Unlock()
	if !readOnly {
		es.countWrite()
	}
	es.countAccess()

	// The open-handle cap is NOT enforced here. This checkout is reached from
	// callers that already hold ts.mu — RebuildCatalog among them — and the cap
	// needs ts.mu to see the shard list, so taking it here deadlocks. It runs on
	// the idle sweeper instead, which owns no lock when it starts.
	return store, func() { es.checkinReadStore(ts) }, nil
}

// checkoutOpenStore pins an already-open shard without lazy-opening a closed
// cold shard or promoting a transient cold read handle into a long-lived open
// handle. A read passes access true; a fold over the open shards (a flush, the
// feed's barrier, a listing) passes false and neither moves lastAccess nor
// counts an access, so a cold handle that only folds pass goes idle.
//
// It never waits for a move: a moving shard is pinned while its store is still
// open and reported closed once the move has closed it (the close flushed and
// synced it), so DurableFlush and the listing do not stall for a copy.
func (es *EventShard) checkoutOpenStore(ts *Store, access bool) (*BadgerStore, func(), bool, error) {
	noop := func() {}
	if err := ts.backgroundError(); err != nil {
		return nil, noop, false, err
	}
	if es.currentTier() != TierCold {
		es.pin()
		if ts.closed.Load() {
			es.unpin()
			return nil, noop, false, ErrStoreClosed
		}
		if !es.moving.Load() && es.currentTier() != TierCold {
			if access {
				es.countAccess()
			}
			return es.store, es.checkinStore, true, nil
		}
		es.unpin() // moving or just demoted: the locked path below
	}

	es.shardMu.Lock()
	if ts.closed.Load() {
		es.shardMu.Unlock()
		return nil, noop, false, ErrStoreClosed
	}
	if es.store == nil {
		es.shardMu.Unlock()
		return nil, noop, false, nil
	}
	es.pin()
	if ts.closed.Load() {
		es.unpin()
		es.shardMu.Unlock()
		return nil, noop, false, ErrStoreClosed
	}
	if access {
		es.lastAccess.Store(time.Now().UnixMilli())
	}
	store := es.store
	es.shardMu.Unlock()
	if access {
		es.countAccess()
	}

	return store, func() { es.checkinReadStore(ts) }, true, nil
}

// checkoutOpenStoreForRead is checkoutOpenStore for a read: an access.
func (es *EventShard) checkoutOpenStoreForRead(ts *Store) (*BadgerStore, func(), bool, error) {
	return es.checkoutOpenStore(ts, true)
}

func (es *EventShard) checkinReadStore(ts *Store) {
	es.unpin()
	es.shardMu.Lock()
	defer es.shardMu.Unlock()
	if es.store == nil || !es.readTransientOpen || es.activeReqs.Load() != 0 {
		return
	}

	// RETAINED, IF THE CALLER ASKED AND THERE IS ROOM. Closing here bounds
	// handles absolutely, at the cost of paying the open again on every read of
	// the same old data — measured through a caller as 16.9s to open a case
	// whose signals live in demoted shards, then 7.5s again on the next read.
	//
	// With MaxOpenColdShards set, up to that many stay open and the count is
	// still hard-bounded, because the shard that finds no room closes here just
	// as it always did. Only a counted handle is kept: a transient one (opened
	// without room and installed uncounted, openColdReadOnlyLocked) closes here
	// always, so every handle the cap keeps was opened full.
	if es.coldCounted && ts.maxOpenColdShards > 0 && ts.openColdShards.Load() <= int64(ts.maxOpenColdShards) {
		return
	}

	// Same reasoning as the idle-close: record the counts while the store is
	// still open, so the shard can be counted afterwards without reopening.
	// A former-label set this read did not build stays unknown here, on the
	// reader's path; the close below queues the shard for the handle sweep.
	// A read-only handle on a shard whose counts and ID range the catalog
	// holds sealed changed nothing, so it seals nothing: the seal's count
	// snapshot and ID-range scans were most of a by-ID read of a closed day
	// shard (Sigma's run log reading every output row, 29 Nov).
	sealedCounts := es.sealAtReadCloseLocked(ts)
	if !es.storeRO {
		es.wroteAt = time.Now().UnixMilli() // a write's close: the build waits for the writes to stop
	}
	_ = es.closeStoreLocked(ts, "close transient cold shard") // a fault is the fence
	if sealedCounts {
		defer ts.saveCatalogBestEffort("seal shard counts on transient close")
	}
}

// checkinStore decrements activeReqs, signalling that the caller is done
// using the store returned by checkoutStore.
func (es *EventShard) checkinStore() {
	es.unpin()
}

// pinWatcher sees every pin a caller asks for on an event shard (writable:
// the checkout may write), takes and drops; a meter's hold is not shown.
type pinWatcher struct {
	ask  func(es *EventShard, writable bool)
	got  func(es *EventShard)
	drop func(es *EventShard)
}

// pinWatch is the pinWatcher a test sets; nil otherwise.
var pinWatch atomic.Pointer[pinWatcher]

// askPin shows a checkout to the pinWatcher.
func (es *EventShard) askPin(writable bool) {
	if w := pinWatch.Load(); w != nil {
		w.ask(es, writable)
	}
}

// pin takes a pin.
func (es *EventShard) pin() {
	es.activeReqs.Add(1)
	if w := pinWatch.Load(); w != nil {
		w.got(es)
	}
}

// unpin drops a pin.
func (es *EventShard) unpin() {
	es.activeReqs.Add(-1)
	if w := pinWatch.Load(); w != nil {
		w.drop(es)
	}
}

// checkoutRefShard returns refShard pinned against a concurrent Close.
// Callers MUST invoke the returned checkin exactly once. The reference shard
// is not idle-closed, but Close does close it, so long-running scans and
// writes need the same lifecycle gate as event shards and refArchive.
func (ts *Store) checkoutRefShard() (*BadgerStore, func(), error) {
	noop := func() {}
	if ts == nil {
		return nil, noop, ErrNilStore
	}
	if err := ts.backgroundError(); err != nil {
		return nil, noop, err
	}
	if ts.closeCh == nil || ts.refShard == nil {
		return nil, noop, ErrStoreClosed
	}
	if ts.closed.Load() {
		return nil, noop, ErrStoreClosed
	}
	ts.refActiveReqs.Add(1)
	if ts.closed.Load() {
		ts.refActiveReqs.Add(-1)
		return nil, noop, ErrStoreClosed
	}
	ts.refAccesses.Add(1)
	return ts.refShard, ts.noteCheckout(checkoutKeyRef, func() { ts.refActiveReqs.Add(-1) }), nil
}

// checkoutArchive returns the refArchive pointer pinned against a concurrent
// Close. Callers MUST invoke checkin exactly once. If the catalog has no
// archive shard the returned pointer is nil and checkin is a safe no-op —
// callers should treat nil as "no archive available" and skip archive-side
// work. Closed stores return ErrStoreClosed, matching checkoutStore.
//
// Cold-start handling: if the catalog records an archive shard but the
// in-memory pointer is nil (e.g. fresh process restart, no GetNode has
// triggered lazy-open yet), this helper invokes ensureRefArchive so bulk
// scans see archive content without needing a prior point lookup. Without
// this, AllNodes / AllNodeHistoryIDs / similar bulk APIs would silently
// omit archived entities until some unrelated lookup opened the archive.
//
// Concurrency: mirrors EventShard.checkoutStore. Close drains
// archiveActiveReqs before calling archive.Close(), so a checkout active
// at Close-time will be observed and waited for. The post-increment
// closed re-check closes the window where Close already advanced past
// the spin-wait between our load and our increment.
func (ts *Store) checkoutArchive() (*BadgerStore, func(), error) {
	return ts.checkoutArchiveCharged(nil)
}

// checkoutArchiveCharged is checkoutArchive for a read under a budget (RH list
// R2, READBUDGET step 6): when the catalog has an archive not yet opened, the
// read-only preflight and writable open are each charged under archiveMu
// before they happen; a refusal leaves the archive closed. A nil opens
// charges nothing and allows plain maintenance on open.
func (ts *Store) checkoutArchiveCharged(opens *storecontract.ReadTally) (*BadgerStore, func(), error) {
	return ts.checkoutArchiveFor(routeRead, opens)
}

// checkoutArchiveFor is checkoutArchiveCharged in mode: under routeIfOpen an
// archive the catalog has but this process has not opened is not opened:
// errShardNotOpen (R2-5 HEADREAD).
func (ts *Store) checkoutArchiveFor(mode routeMode, opens *storecontract.ReadTally) (*BadgerStore, func(), error) {
	noop := func() {}
	if err := ts.checkOpen(); err != nil {
		return nil, noop, err
	}
	if err := ts.backgroundError(); err != nil {
		return nil, noop, err
	}
	archive := ts.refArchive.Load()
	if archive == nil {
		// Cold-start: open the archive on demand if the catalog says one
		// exists. ensureRefArchive itself refuses to open after Close, so
		// a racing Close still surfaces the right error.
		if !ts.hasArchiveShard() {
			return nil, noop, nil
		}
		if mode == routeIfOpen {
			return nil, noop, errShardNotOpen
		}
		if err := ts.ensureRefArchiveMetered(opens); err != nil {
			return nil, noop, err
		}
		archive = ts.refArchive.Load()
		if archive == nil {
			return nil, noop, nil
		}
	}
	ts.archiveActiveReqs.Add(1)
	if ts.closed.Load() {
		ts.archiveActiveReqs.Add(-1)
		return nil, noop, ErrStoreClosed
	}
	// Re-load after the increment: Close stores nil into refArchive under
	// archiveMu, and a snapshot taken before the increment may have raced.
	if ts.refArchive.Load() == nil {
		ts.archiveActiveReqs.Add(-1)
		return nil, noop, ErrStoreClosed
	}
	ts.archiveAccesses.Add(1)
	return archive, ts.noteCheckout(checkoutKeyArchive, func() { ts.archiveActiveReqs.Add(-1) }), nil
}

// idleCloseLoop periodically checks cold shards and closes those that have been
// idle longer than IdleTimeout, then moves one shard to its tier's volume.
// Runs every IdleTimeout/2, the value New checked (SetIdleTimeoutForTest(0)
// between New and this goroutine's start panicked NewTicker, 4 Nov). Stopped
// via closeCh.
func (ts *Store) idleCloseLoop(every time.Duration) {
	tick := time.NewTicker(every)
	defer tick.Stop()

	for {
		select {
		case <-ts.closeCh:
			return
		case <-tick.C:
			ts.closeIdleShards()
			// Then trim anything still over the cap. Retained read handles are
			// reclaimed here rather than at check-in, so this is what keeps a
			// scan across a years-old store from holding every shard open.
			ts.enforceColdShardCap()
			ts.sweepMoveOne()
			ts.kickHandleSweep() // retry the swaps Close deferred
		}
	}
}

// coldShardsClosable reports whether closing a cold shard's store keeps its
// rows. An InMemory shard's BadgerStore is the only copy of them: a lazy open
// of the same path after a close starts empty, so the idle sweep and the
// open-handle cap leave in-memory shards open (their bound is memory, which a
// close would only free by dropping the data).
func (ts *Store) coldShardsClosable() bool { return !ts.inMemory }

// closeEmptyDemotedShardsLocked follows committed rotation under lifecycleMu.RLock
// and ts.mu.Lock, closing the demoted disk shards HoldsNoRows proves empty. It
// never waits for a pin: retained handles use normal idle cleanup.
//
// It runs on the write path (checkRotation) after the rotation committed, so
// it returns nothing: a failed probe keeps the handle for the idle sweep and is
// logged and fails no write; a failed close detaches the handle and records the
// background-error fence exactly as a failed idle close (closeIdleShards) and a
// failed check-in close (checkinReadStore) do,
// never keeping a half-closed handle. checkRotation then returns that fence to
// the write that triggered the rotation: it is refused with the fault and
// commits nothing, and the committed rotation is not rolled back (R1).
func (ts *Store) closeEmptyDemotedShardsLocked(oldHot *EventShard, demoted []*EventShard) {
	sealedAny := false
	closeEmpty := func(es *EventShard) {
		es.shardMu.Lock()
		defer es.shardMu.Unlock()
		if es.currentTier() != TierCold {
			return
		}
		es.countColdStoreLocked(ts)
		if !ts.coldShardsClosable() || es.moving.Load() || es.store == nil || es.activeReqs.Load() != 0 {
			return
		}
		// The cold tier is already published: stale warm checkouts recheck it
		// after pinning and must take shardMu before accessing the handle.
		empty, err := es.store.HoldsNoRows()
		if err != nil {
			slog.Warn("graph: probe demoted shard; handle kept for the idle sweep", "shard", es.name, "err", err)
			return
		}
		if !empty {
			return
		}
		sealedAny = es.snapshotCountsNoBuildLocked(ts) || sealedAny
		// A fault is the fence; the committed topology is not rolled back.
		_ = es.closeStoreLocked(ts, "close empty demoted shard")
	}
	closeEmpty(oldHot)
	for _, es := range demoted {
		closeEmpty(es)
	}
	if sealedAny {
		ts.saveCatalogBestEffort("seal empty shard counts on demotion")
	}
}

// idleTimeoutValue returns the cold-shard idle timeout.
func (ts *Store) idleTimeoutValue() time.Duration { return time.Duration(ts.idleTimeout.Load()) }

// closeIdleShards closes cold shards that have been idle longer than idleTimeout.
func (ts *Store) closeIdleShards() {
	if !ts.coldShardsClosable() {
		return
	}
	nowMs := time.Now().UnixMilli()
	thresholdMs := ts.idleTimeoutValue().Milliseconds()

	ts.mu.RLock()
	var coldShards []*EventShard
	for _, es := range ts.eventShards {
		if es.currentTier() == TierCold {
			coldShards = append(coldShards, es)
		}
	}
	ts.mu.RUnlock()

	sealedAny := false
	for _, es := range coldShards {
		es.shardMu.Lock()
		if es.store != nil && es.activeReqs.Load() == 0 && ((nowMs-es.lastAccess.Load()) >= thresholdMs || es.openEmptyLocked()) {
			// Record what it holds BEFORE closing: after this the shard cannot
			// change, so the snapshot stays true until it is opened again, and
			// count folds stop reopening it just to add up numbers.
			sealedAny = es.snapshotCountsLocked(ts) || sealedAny
			_ = es.closeStoreLocked(ts, "idle-close cold shard") // a fault is the fence
		}
		es.shardMu.Unlock()
	}

	// One save for the whole sweep, outside every shard lock. Sealing is worth
	// persisting even if several shards closed: the alternative is the next
	// start reopening each of them to recount what they held.
	if sealedAny {
		ts.saveCatalogBestEffort("seal shard counts on idle-close")
	}
}

// openEmptyLocked reports whether the open store holds no row. Closing it seals
// that: fan-out reads keep such a shard's last access fresh and its cap slot
// taken until they stop visiting it. Caller holds es.shardMu.
func (es *EventShard) openEmptyLocked() bool {
	none, err := es.store.HoldsNoRows()
	return err == nil && none
}

// saveCatalogBestEffort persists the catalog and logs rather than fails.
//
// Every caller here is adjusting COUNT bookkeeping, which is an optimisation:
// if the save is lost the numbers are recomputed on the next start, slowly but
// correctly. That is not worth failing a close or a checkout over.
func (ts *Store) saveCatalogBestEffort(what string) {
	if ts.readOnly {
		return // a read-only store persists nothing; its writes were refused
	}
	if err := ts.catalog.Save(); err != nil {
		slog.Error("graph: persist shard catalog", "for", what, "error", err)
	}
}
