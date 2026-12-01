package tiered

import (
	"cmp"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"sort"
	"sync/atomic"

	snowflake "github.com/bds421/rho-snowflake-2026"
	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	badger "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/badger"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// shardCounts is what a shard contained when it was last closed.
//
// Counting is the one question a caller can ask about a shard that does not
// need the shard's data — only a handful of numbers the open store already
// keeps as atomics. Without this, every count fold OPENED every closed cold
// shard to read them, and did so per label: measured on a real 26-shard store
// with 19 cold, AllLabelCounts took 22.4s against 0.000s when the same shards
// were open, because each of the eight labels reopened all nineteen.
//
// Immutable by construction: a closed shard cannot change, because every write
// path opens it first. The snapshot is taken at the moment of closing, so it
// describes the shard's final state, and it is dropped when the shard is opened
// again so a reopened shard is never answered from a stale copy.
type shardCounts struct {
	nodes     int
	rels      int
	byLabel   map[uint16]int
	byRelType map[uint16]int
	relIDs    *sealedRange[snowflake.ID] // nil: not recorded (sealed before v4.108, or the probe failed)
	relHull   *badger.RelValidHull       // nil: not recorded (VALIDSTART, VALIDEND: the store did not know it)
	logLSN    *uint64                    // the highest change-log LSN the shard holds, 0: none; nil: not recorded
	// formerLabels is the set of label tokens the shard holds former members
	// of (BadgerStore.FormerLabelTokens); nil: not known yet (no read built
	// the shard's membership sidecar while it was open, its last close walked
	// no history and the handle sweep has not settled it since).
	formerLabels map[uint16]struct{}
}

// sealedWithoutFormerLabel reports that the closed shard holds no former
// member of the label (Sigma RH-S7): ForEachLabelTxMember, which enumerates
// former members, skips it instead of opening it.
func (es *EventShard) sealedWithoutFormerLabel(token uint16) bool {
	c := es.cachedCounts()
	if c == nil || c.formerLabels == nil {
		return false
	}
	_, ok := c.formerLabels[token]
	return !ok
}

// sealedWithoutLabelMember reports that the closed shard holds neither a
// current nor a former member of the label: LabelTxMembersOf skips it.
func (es *EventShard) sealedWithoutLabelMember(token uint16) bool {
	return es.sealedWithoutLabel(token) && es.sealedWithoutFormerLabel(token)
}

func tokenSet(tokens []uint16) map[uint16]struct{} {
	set := make(map[uint16]struct{}, len(tokens))
	for _, t := range tokens {
		set[t] = struct{}{}
	}
	return set
}

// sealedRange is the span [lo, hi] of the values a sealed shard holds; any
// false: none. The relationship IDs it holds a current or history row of
// (BadgerStore.RelIDRange) are recorded as one.
type sealedRange[T cmp.Ordered] struct {
	lo, hi T
	any    bool
}

// misses reports that r is recorded and holds no value in [lo, hi].
func (r *sealedRange[T]) misses(lo, hi T) bool {
	return r != nil && (!r.any || hi < r.lo || lo > r.hi)
}

// sealedLogAtOrBelow reports that the closed shard holds no change-log record
// after lsn: a feed pull after lsn leaves it out instead of opening it.
func (es *EventShard) sealedLogAtOrBelow(lsn uint64) bool {
	c := es.cachedCounts()
	return c != nil && c.logLSN != nil && *c.logLSN <= lsn
}

// sealedWithoutRelID reports that the closed shard holds no current or
// history row of id: its sealed range misses it. A by-ID read of a
// relationship found nowhere else (a deleted one's history, Sigma RH-S7)
// skips such a shard instead of opening it. A writable open drops the counts
// before any write (dropCachedCounts), so a shard that may have gained the ID
// is read.
func (es *EventShard) sealedWithoutRelID(id snowflake.ID) bool {
	c := es.cachedCounts()
	return c != nil && c.relIDs.misses(id, id)
}

// relShardQuery is what a relationship read asks of the event shards it
// fans over (VALIDSTART, VALIDEND): rels of type tok (0: any), each read
// version meeting the valid-time window (window false: none) and starting in
// starts (nil: no valid-start filter).
type relShardQuery struct {
	tok              uint16
	window           bool
	startMax, endMin types.Instant // a row [from, to) meets the window only when from <= startMax and to >= endMin
	starts           *storecontract.ValidStartRange
}

// withWindow is q under the half-open valid-time window [start, end), which a
// row [from, to) meets when from < end and to > start (storeutil.IntervalMeets;
// a point filter at is [at, at+1), storeutil.IntervalCovers). A bound at the
// end of the int64 range bounds nothing.
func (q relShardQuery) withWindow(start, end types.Instant) relShardQuery {
	q.window, q.startMax, q.endMin = true, math.MaxInt64, math.MinInt64
	if end != math.MinInt64 {
		q.startMax = end - 1
	}
	if start != math.MaxInt64 {
		q.endMin = start + 1
	}
	return q
}

// relQueryOf is the shard query of a read of rels of type tok (0: any) under
// opts' valid-time filter, by the rule storeutil.MatchesTemporalFilter applies
// to every row a shard returns: ValidAt, else the interval [ValidStart,
// ValidEnd).
func relQueryOf(tok uint16, opts QueryOpts) relShardQuery {
	q := relShardQuery{tok: tok}
	switch {
	case opts.HasValidAt():
		return q.withWindow(opts.ValidAt, opts.ValidAt+1) // at+1 past the range: no start bound
	case opts.HasValidInterval():
		return q.withWindow(opts.ValidStart, opts.ValidEnd)
	}
	return q
}

// relMemberQuery is the shard query of a windowed membership enumeration of
// rels of type tok (window nil: unbounded). A shard names a member only for a
// row of its own that carries the value and whose span meets [ValidStart,
// ValidEnd) at the pin (the sidecar's envelope, a reopened tombstone
// included), so a shard the predicate leaves out names none.
func relMemberQuery(tok uint16, window *storecontract.PropertyTxMemberWindow) relShardQuery {
	q := relShardQuery{tok: tok}
	if window == nil {
		return q
	}
	return q.withWindow(window.ValidStart, window.ValidEnd)
}

// bounded reports whether q can leave a shard out: it carries a window or a
// valid-start filter.
func (q relShardQuery) bounded() bool { return q.window || q.starts != nil }

// skip is q as an event-shard skip (sealedWithoutRelFor), nil when q bounds
// nothing.
func (q relShardQuery) skip() func(*EventShard) bool {
	if !q.bounded() {
		return nil
	}
	return func(es *EventShard) bool { return es.sealedWithoutRelFor(q) }
}

// sealedWithoutRelFor is THE shard predicate of the bounded relationship
// reads: the closed shard's sealed valid hull (badger.RelValidHull) proves
// that no current or history relationship row on it answers q. It holds no
// relationship row; or q's valid-start filter misses every start; or q's
// window ends at or before every start, or (of type tok, of any type for 0)
// starts at or after every end, an open-ended row's types.InfiniteValidTo
// among them. The hull widens with every row written at any transaction time
// and narrows with none, so no version an as-of read could resolve on the
// shard answers either. The starts are the shard's over every type, the ends
// per type: an open-ended row of another type does not keep the shard in a
// read of tok. A shard open now, or sealed without a known hull, is read.
func (es *EventShard) sealedWithoutRelFor(q relShardQuery) bool {
	if !q.bounded() {
		return false
	}
	c := es.cachedCounts()
	if c == nil || c.relHull == nil {
		return false
	}
	h := c.relHull
	if !h.Any {
		return true
	}
	if q.starts != nil && (q.starts.To < h.StartLo || q.starts.From > h.StartHi) {
		return true
	}
	if !q.window {
		return false
	}
	if h.StartLo > q.startMax {
		return true
	}
	if q.tok != 0 {
		end, ok := h.Ends[q.tok]
		return !ok || end < q.endMin
	}
	for _, end := range h.Ends {
		if end >= q.endMin {
			return false
		}
	}
	return true
}

// storeRelHull is store's valid hull (BadgerStore.RelValidHull), nil when it
// does not know it.
func storeRelHull(store *BadgerStore) *badger.RelValidHull {
	h, known := store.RelValidHull()
	if !known {
		return nil
	}
	return &h
}

// seedRelHull seeds store, just opened on es's directory, with the hull that
// directory holds (EventShard.relHull) before it is installed and written
// (BadgerStore.SeedRelValidHull): its writes widen it, and the next seal
// records the wider hull. A nil hull seeds nothing and the store's stays what
// its open found.
func (es *EventShard) seedRelHull(store *BadgerStore) {
	if es.relHull != nil {
		store.SeedRelValidHull(*es.relHull)
	}
}

// cachedCounts returns the counts recorded when this shard was last closed, or
// nil if none were recorded (it has never been closed, or is currently open).
func (es *EventShard) cachedCounts() *shardCounts {
	return es.counts.Load()
}

// sealedWithoutLabel reports that the shard's sealed counts hold no current
// node of the label: its label doors would answer nothing. A writable open
// drops the counts before any write (dropCachedCounts), so a shard that may
// have gained one is read.
func (es *EventShard) sealedWithoutLabel(token uint16) bool {
	c := es.cachedCounts()
	return c != nil && c.byLabel[token] == 0
}

// sealedWithoutRelType is sealedWithoutLabel for one relationship type.
func (es *EventShard) sealedWithoutRelType(token uint16) bool {
	c := es.cachedCounts()
	return c != nil && c.byRelType[token] == 0
}

// snapshotCountsLocked records what the shard contains, for answering count
// queries after it is closed. Caller must hold es.shardMu and es.store must be
// non-nil; call it immediately before closing, so nothing can change between
// the snapshot and the close.
//
// It also SEALS the counts in the catalog, which is what makes them survive the
// process. A shard's counts are fixed the moment it closes — nothing can write
// to it without opening it first — so recomputing them on the next start is
// work with a known answer. Returns true if the catalog was changed and needs
// saving; the caller saves, because saving under this lock would hold it across
// disk I/O.
//
// It is the seal of a close that runs off every caller's path and holds the
// shard's handle anyway (the idle close, the cap close, the handle sweep's
// demoted close, a move's close, Store.Close): a former-label set nobody knows
// yet is built there, one scan of the shard's history rows, so such a close
// leaves the shard settled. A close on a read's or a write's path, and New's
// recovery, seal with snapshotCountsNoBuildLocked.
func (es *EventShard) snapshotCountsLocked(ts *Store) bool {
	if es.store == nil {
		return false
	}
	return es.sealCountsLocked(ts, es.store, es.store.BuildFormerLabelTokens)
}

// snapshotCountsNoBuildLocked is snapshotCountsLocked for a close on a read's
// or a write's path (the check-in close, the empty demoted shard's close on
// the rotation's write) and for the handle sweep's repair, New's included: it
// walks no history. A former-label set nobody knows yet is left unknown, which
// skips nothing; the entry then reads not settled, and closeStoreLocked hands
// the shard to the handle sweep, whose build step walks the history off every
// caller's path (settleBuildLocked).
func (es *EventShard) snapshotCountsNoBuildLocked(ts *Store) bool {
	if es.store == nil {
		return false
	}
	return es.sealCountsLocked(ts, es.store, nil)
}

// sealCountsLocked seals es's counts as store, a handle on the shard, holds
// them: the installed handle at a close, or the read-only handle of the
// sweep's build step. The former-label set comes from the handle's sidecar
// when a pinned scan built one, else from the catalog while the entry is still
// sealed; else from walk, when the caller gives one: the tokens of a walk of
// the shard's history rows it makes here (a close that builds:
// BuildFormerLabelTokens) or made before (the build step). A walk keeps the
// tokens only, so a seal holds the same memory whatever the shard holds.
// Caller holds es.shardMu.
func (es *EventShard) sealCountsLocked(ts *Store, store *BadgerStore, walk func() ([]uint16, error)) bool {
	ts.seals.Add(1)
	nodes, rels, byLabel, byRelType, err := store.CountSnapshot()
	if err != nil {
		// The store is already unusable; leaving the previous snapshot in
		// place is better than clearing it, and a wrong count is not worth a
		// failed close.
		return false
	}
	var ids *sealedRange[snowflake.ID]
	if lo, hi, any, err := store.RelIDRange(); err == nil {
		ids = &sealedRange[snowflake.ID]{lo: lo, hi: hi, any: any}
	}
	if store != es.store {
		es.seedRelHull(store) // the sweep's own handle; an installed one was seeded at its install
	}
	hull := storeRelHull(store)
	if store == es.store && !es.storeRO {
		es.dropReadLogLocked(ts, store)
	}
	var logLSN *uint64
	if lsn, err := store.ChangeLogHighLSN(); err == nil {
		logLSN = &lsn
	}
	var former map[uint16]struct{}
	formerTokens, formerKnown := store.FormerLabelTokens()
	if !formerKnown {
		// No sidecar built in this open. A catalog entry still sealed was not
		// unsealed by a writable open since its set was recorded (a read-only
		// open leaves it), so the shard is unchanged and that set still holds.
		if e, ok := ts.catalog.GetShard(es.name); ok && e.CountsSealed && e.FormerLabelsKnown {
			formerTokens, formerKnown = slices.Clone(e.FormerLabels), true
		}
	}
	if !formerKnown && walk != nil {
		if tokens, err := walk(); err == nil {
			formerTokens, formerKnown = tokens, true
		} else {
			slog.Warn("graph: build former-label set at seal; left unknown", "shard", es.name, "err", err)
		}
	}
	if formerKnown {
		former = tokenSet(formerTokens)
	}
	es.counts.Store(&shardCounts{
		nodes:     nodes,
		rels:      rels,
		byLabel:   byLabel,
		byRelType: byRelType,
		relIDs:    ids,
		relHull:   hull,
		logLSN:    logLSN,

		formerLabels: former,
	})
	if !es.storeRO { // a read-only handle wrote nothing: the earlier sequence still holds
		es.sealedSeq.Store(ts.sealSeq.Add(1))
	}
	sealed := ts.catalog.SealShardCounts(es.name, nodes, rels, byLabel, byRelType)
	sealed = ts.catalog.SetShardRelRanges(es.name, ids, hull) || sealed
	sealed = ts.catalog.SetShardLogLSN(es.name, logLSN) || sealed
	sealed = ts.catalog.SetShardFormerLabels(es.name, formerTokens, formerKnown) || sealed
	none, err := store.HoldsNoRows()
	if err != nil {
		none = false // the shard stays in the fan-out
	}
	es.noRows.Store(none)
	return ts.catalog.SetShardNoRows(es.name, none) || sealed
}

// wakeNoRowsLocked puts a shard that may be written back in the fan-out before
// it opens. Unlike a sealed count, a stale mark would hide rows after a crash,
// so the save must succeed. Caller holds es.shardMu.
func (es *EventShard) wakeNoRowsLocked(ts *Store) error {
	if err := ts.checkWritable(); err != nil {
		return err
	}
	if !es.noRows.Load() {
		return nil
	}
	if ts.catalog.SetShardNoRows(es.name, false) {
		if err := ts.catalog.Save(); err != nil {
			ts.catalog.SetShardNoRows(es.name, true)
			return fmt.Errorf("graph: save catalog before opening empty shard %s: %w", es.name, err)
		}
	}
	es.noRows.Store(false)
	return nil
}

// adoptSealedCounts loads a shard's counts from the catalog, so a shard that has
// not been opened in this process can still be counted.
//
// This is the point of sealing: without it the in-memory snapshot starts empty
// at every boot, and the first fold reopens every cold shard to rebuild numbers
// that were settled when the shard closed.
func (es *EventShard) adoptSealedCounts(entry ShardEntry) {
	es.noRows.Store(entry.CountsSealed && entry.NoRows)
	if !entry.CountsSealed {
		return
	}
	if h := entry.RelHull; h != nil {
		c := h.Clone()
		es.relHull = &c // a sealed directory holds what its seal recorded: the next handle is seeded with it
	}
	byLabel, okLabels := tokenCountsFromJSON(entry.NodeCountsByLabel)
	byRelType, okTypes := tokenCountsFromJSON(entry.RelCountsByType)
	if !okLabels || !okTypes {
		return // a count that cannot be read must not read as 0: the shard is opened and counted
	}
	es.counts.Store(&shardCounts{
		nodes:     entry.ApproxNodes,
		rels:      entry.ApproxRels,
		byLabel:   byLabel,
		byRelType: byRelType,
		relIDs:    entry.relIDRange(),
		relHull:   entry.relHull(),
		logLSN:    entry.logLSN(),

		formerLabels: entry.formerLabels(),
	})
}

// dropCachedCounts forgets the snapshot, in memory and in the catalog. Called
// when a shard is opened, since from then on the store itself is the answer and
// the copy may diverge from it.
//
// Unsealing matters as much as sealing: a shard that is open can be written to,
// so a sealed count left behind would outlive its truth and be adopted as exact
// by the next start. Returns true if the catalog changed.
func (es *EventShard) dropCachedCounts(ts *Store) bool {
	es.counts.Store(nil)
	if ts == nil {
		return false
	}
	return ts.catalog.UnsealShardCounts(es.name)
}

// countFromShard answers one count for one shard without opening it when it is
// closed and a snapshot exists.
//
// pick reads the number out of a snapshot; live reads it from an open store.
// Returns ok=false only when the shard is closed AND has no snapshot, which
// leaves the caller to open it as before.
func (es *EventShard) countFromCache(pick func(*shardCounts) int) (int, bool) {
	if c := es.cachedCounts(); c != nil {
		return pick(c), true
	}
	return 0, false
}

// countsCacheField is declared on EventShard; see tieredstore.go.
var _ = atomic.Pointer[shardCounts]{}

// enforceColdShardCap closes the least recently used open cold shards until no
// more than maxOpenColdShards remain open.
//
// This is what lets a cold shard STAY open after a read. The alternative — the
// behaviour this replaces — was to close it the moment its read finished, which
// bounded handles but made every read of the same old data reopen the same
// shards: 16.9s to open an old case, then 7.5s again on the next read.
//
// Shards with a reader in flight are never closed, and their counts are sealed
// before closing so a shard evicted here can still be counted without reopening.
// It lists the counted handles only, the ones the cap governs (R3-1 OVERCAP): a
// transient read handle in flight is closed by its own check-in, so no kept
// handle is evicted for it.
func (ts *Store) enforceColdShardCap() {
	cap := ts.maxOpenColdShards
	if cap <= 0 || !ts.coldShardsClosable() {
		return
	}

	ts.mu.RLock()
	open := make([]*EventShard, 0, len(ts.eventShards))
	for _, es := range ts.eventShards {
		if es.currentTier() != TierCold {
			continue
		}
		es.shardMu.Lock()
		counted := es.store != nil && es.coldCounted
		es.shardMu.Unlock()
		if counted {
			open = append(open, es)
		}
	}
	ts.mu.RUnlock()

	if len(open) <= cap {
		return
	}

	// Oldest access first: those are the ones least likely to be wanted next.
	sort.Slice(open, func(i, j int) bool {
		return open[i].lastAccess.Load() < open[j].lastAccess.Load()
	})

	sealed := false
	for _, es := range open[:len(open)-cap] {
		es.shardMu.Lock()
		// A shard being read right now is not a candidate however old its last
		// access looks: closing it under a reader is the use-after-close this
		// whole lifecycle is built to avoid.
		if es.store != nil && es.coldCounted && es.activeReqs.Load() == 0 {
			sealed = es.snapshotCountsLocked(ts) || sealed
			_ = es.closeStoreLocked(ts, "cap-close cold shard") // a fault is the fence
		}
		es.shardMu.Unlock()
	}
	if sealed {
		ts.saveCatalogBestEffort("seal shard counts on cap-close")
	}
}

// sealAtReadCloseLocked is the seal of a close on a read's path (the check-in
// close, the held shard's close): a read-only handle on a shard the catalog
// holds sealed changed nothing, so it seals only the highest change-log LSN
// the entry lacks (learnLogLSNLocked); any other handle seals its counts
// without a build. Reports whether the catalog changed. Caller holds
// es.shardMu and es.store is open.
func (es *EventShard) sealAtReadCloseLocked(ts *Store) bool {
	if es.storeRO && es.adoptSealedLocked(ts) {
		return es.learnLogLSNLocked(ts)
	}
	return es.snapshotCountsNoBuildLocked(ts)
}

// learnLogLSNLocked records the highest change-log LSN of a sealed shard whose
// entry lacks it (a catalog written before the LSN was recorded), from the
// open handle, which read it from the shard's log at its open: the shard is
// unchanged since its seal, so the change feed then passes it over. Reports
// whether the catalog changed. Caller holds es.shardMu.
func (es *EventShard) learnLogLSNLocked(ts *Store) bool {
	c := es.counts.Load()
	if c == nil || c.logLSN != nil || es.store == nil {
		return false
	}
	lsn, err := es.store.ChangeLogHighLSN()
	if err != nil {
		return false
	}
	learned := *c
	learned.logLSN = &lsn
	es.counts.Store(&learned)
	return ts.catalog.SetShardLogLSN(es.name, &lsn)
}

// adoptSealedLocked adopts es's counts from the catalog (adoptSealedCounts) when
// the catalog holds them sealed with the relationship ID range recorded, and
// reports whether it did: the close of a read-only handle on such a shard then
// seals nothing (checkinReadStore, the held shard's close), as the handle wrote
// nothing. Caller holds es.shardMu.
func (es *EventShard) adoptSealedLocked(ts *Store) bool {
	e, ok := ts.catalog.GetShard(es.name)
	if !ok || !e.CountsSealed || !e.RelIDs {
		return false
	}
	es.adoptSealedCounts(*e)
	return es.counts.Load() != nil
}
