package tiered

import (
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"sync"
	"time"

	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/generatedcreate"
	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/internal/idlayout"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
	badgerv4 "github.com/dgraph-io/badger/v4"
)

var _ storecontract.ValidTimeMintCapability = (*Store)(nil)

// Valid-time minting (ADR-0013 step 2). With Config.MintAtValidFrom the store
// mints event IDs at their valid time on node field vtField, reserved for it
// (core keeps IngestLanes and SnowflakeNodeID clear of it). An ID is a counter
// c in units of one step, (microseconds since the epoch << 10 | step), placed
// as (c>>10)<<15 | vtField<<10 | c&1023. Per calendar window the store mints
// max(instant, high + 1), or, when that would leave the window, walks down
// from the window's lowest ID, so no value is handed out twice (nodes and
// relationships share the cursors). The cursors are leased: the lease ends
// live in the reference shard's meta (vtmint/<window start ms>, low and high,
// 8 bytes each), written durably before an ID of a lease is returned, so a
// restart starts past every ID a crash may have handed out. A lease grows
// geometrically (VTLEASE: twice the last extension, at most vtLeaseCap and
// half the room left in the window), so a time-ordered stream saves a few
// leases per window, not one per new millisecond; a clean Close saves the
// exact cursors, so only a crash forfeits IDs, and those cost placement only.
const (
	vtField     = storecontract.ValidTimeMintField
	vtLease     = 1 << 20 // the first extension: steps past the ID that takes it
	vtMetaKey   = "vtmint/"
	vtStepBits  = 10
	vtNodeShift = 10
	vtTimeShift = 15
	vtMaxMicros = 1<<48 - 1
)

// vtLeaseCap bounds one lease extension: an hour of valid time.
const vtLeaseCap = int64(time.Hour/time.Microsecond) << vtStepBits

// errWindowFull is the impossible case of a window whose cursors met.
var errWindowFull = errors.New("graph: valid-time window has no free ID")

// vtWindow is one calendar window's cursors: lo and hi bound every ID minted
// (or leased: after a restart the whole lease counts as used), leaseLo and
// leaseHi the persisted lease.
type vtWindow struct {
	mu               sync.Mutex
	loaded, used     bool
	start, end       int64 // the window in counter units, end exclusive
	lo, hi           int64
	leaseLo, leaseHi int64
	span             int64 // the last lease extension; the next one doubles it
}

// leaseSpan is the next lease extension toward an edge room steps away: twice
// the last, at least vtLease, at most vtLeaseCap and half the room, so a crash
// never forfeits the window's last free half.
func (w *vtWindow) leaseSpan(room int64) int64 {
	w.span = min(max(vtLease, 2*w.span), vtLeaseCap, max(room/2, vtLease))
	return w.span
}

// vtCounter is t's counter at step 0.
func vtCounter(t time.Time) int64 { return t.Sub(idlayout.Epoch).Microseconds() << vtStepBits }

// vtInIDRange reports whether an ID can carry t.
func vtInIDRange(t time.Time) bool {
	return !t.Before(idlayout.Epoch) && t.Sub(idlayout.Epoch).Microseconds() <= vtMaxMicros
}

func (ts *Store) vtID(c int64, part int) int64 {
	field := partField(part)
	if ts.stream.field != 0 {
		field = ts.stream.field
	}
	return (c>>vtStepBits)<<vtTimeShift | field<<vtNodeShift | c&(1<<vtStepBits-1)
}

// MintsAtValidTime reports whether the store mints (Config.MintAtValidFrom).
func (ts *Store) MintsAtValidTime() bool {
	if ts != nil && ts.streams != nil {
		return ts.home().MintsAtValidTime()
	}
	return ts.calendar
}

// MintNodeIDAt mints an event node's ID at its valid time (at; unset or 0: the
// clock). A reference label, or a store without MintAtValidFrom, is left to
// the caller's generator (ok false).
func (ts *Store) MintNodeIDAt(primaryLabel uint16, at types.Instant, set bool) (types.NodeID, bool, error) {
	if ts != nil && ts.streams != nil {
		return ts.MintNodeIDAtStream(0, primaryLabel, at, set)
	}
	if err := ts.checkOpen(); err != nil {
		return 0, false, err
	}
	if !ts.calendar || ts.ontology.ClassifyByToken(primaryLabel) == ClassReference {
		return 0, false, nil
	}
	id, err := ts.mintAt(ts.validInstant(at, set), nil, 0)
	return types.NodeID(id), err == nil, err
}

// MintRelIDAt mints a relationship's ID inside its start node's window, where
// the relationship lives: at its valid time when that falls in the window,
// else at the window's next free ID. A reference or archived start node's
// relationship is minted at its valid time, or at the clock when an ID cannot
// carry that (a "valid from forever" stamp): its stored ValidFrom answers
// every valid-time read, the ID's time only places it.
func (ts *Store) MintRelIDAt(start types.NodeID, at types.Instant, set bool) (types.RelID, bool, error) {
	if ts != nil && ts.streams != nil {
		return ts.MintRelIDAtStream(0, start, at, set)
	}
	if err := ts.checkOpen(); err != nil {
		return 0, false, err
	}
	if !ts.calendar {
		return 0, false, nil
	}
	raw := start.SnowflakeID()
	archive := ts.refArchive.Load()
	return ts.mintRelID(start, ts.refShard.HasNodeID(raw) || (archive != nil && archive.HasNodeID(raw)), at, set, 0)
}

// MintRelIDAtEnds is MintRelIDAt using what ReadRelEnds read of the start node.
func (ts *Store) MintRelIDAtEnds(ends generatedcreate.RelEnds, at types.Instant, set bool) (types.RelID, bool, error) {
	if ts != nil && ts.streams != nil {
		return ts.MintRelIDAtStream(0, ends.Start, at, set)
	}
	if !ends.StartRef {
		return ts.MintRelIDAt(ends.Start, at, set)
	}
	if err := ts.checkOpen(); err != nil {
		return 0, false, err
	}
	if !ts.calendar {
		return 0, false, nil
	}
	return ts.mintRelID(ends.Start, true, at, set, 0)
}

// mintRelID mints a relationship's ID: at its valid time in part when the start node is a reference or archived
// one (startRef), else inside the start node's window and part, where it lives with the start node.
func (ts *Store) mintRelID(start types.NodeID, startRef bool, at types.Instant, set bool, part int) (types.RelID, bool, error) {
	t := ts.validInstant(at, set)
	if startRef {
		if !vtInIDRange(t) {
			t = ts.clock().In(ts.shardLoc)
		}
		id, err := ts.mintAt(t, nil, part)
		return types.RelID(id), err == nil, err
	}
	home := time.UnixMilli(int64(start.MintInstant())).In(ts.shardLoc)
	id, err := ts.mintAt(t, &home, ts.partOfID(start.SnowflakeID()))
	return types.RelID(id), err == nil, err
}

// validInstant is at as a time, or the clock when the entity is untimed.
func (ts *Store) validInstant(at types.Instant, set bool) time.Time {
	if !set || at == 0 {
		return ts.clock().In(ts.shardLoc)
	}
	return time.UnixMilli(int64(at)).In(ts.shardLoc)
}

// mintAt mints at t in t's window, or in home's window (t clamped into it)
// when home is set, in the window's part.
func (ts *Store) mintAt(t time.Time, home *time.Time, part int) (int64, error) {
	anchor := t
	if home != nil {
		anchor = *home
	}
	ws, we := shardWindowStart(anchor, ts.shardWindow), shardWindowEnd(anchor, ts.shardWindow)
	c := vtCounter(t)
	if home == nil && !vtInIDRange(t) {
		return 0, fmt.Errorf("%w (%s)", ErrValidFromOutsideIDRange, t.UTC().Format(time.RFC3339))
	}
	w, err := ts.vtWindowFor(ws, we)
	if err != nil {
		return 0, err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.loaded {
		if err := ts.loadVTWindow(ws, w); err != nil {
			return 0, err
		}
	}
	c = min(max(c, w.start), w.end-1) // a relationship's instant outside its home window
	switch {
	case !w.used, c > w.hi, c < w.lo:
	case w.hi+1 < w.end:
		c = w.hi + 1
	case w.lo-1 >= w.start:
		c = w.lo - 1
	default:
		return 0, errWindowFull
	}
	if !w.used || c > w.leaseHi || c < w.leaseLo {
		lo, hi := w.leaseLo, w.leaseHi
		if !w.used {
			lo, hi = c, c
		}
		if c >= hi {
			hi = min(c+w.leaseSpan(w.end-1-c), w.end-1)
		}
		if c <= lo {
			lo = max(c-w.leaseSpan(c-w.start), w.start)
		}
		if err := ts.saveVTLease(ws.UnixMilli(), lo, hi); err != nil {
			return 0, err
		}
		w.leaseLo, w.leaseHi = lo, hi
	}
	if !w.used {
		w.lo, w.hi, w.used = c, c, true
	}
	w.lo, w.hi = min(w.lo, c), max(w.hi, c)
	return ts.vtID(c, part), nil
}

// vtWindowFor returns the cursors of the window [ws, we), made on first use.
func (ts *Store) vtWindowFor(ws, we time.Time) (*vtWindow, error) {
	key := ws.UnixMilli()
	ts.vtMu.Lock()
	defer ts.vtMu.Unlock()
	if w, ok := ts.vtWindows[key]; ok {
		return w, nil
	}
	start := max(vtCounter(ws), 0)
	end := min(vtCounter(we), (vtMaxMicros+1)<<vtStepBits)
	if end <= start {
		return nil, fmt.Errorf("%w (window %s)", ErrValidFromOutsideIDRange, ws.UTC().Format(time.RFC3339))
	}
	if ts.vtWindows == nil {
		ts.vtWindows = make(map[int64]*vtWindow)
	}
	w := &vtWindow{start: start, end: end}
	ts.vtWindows[key] = w
	return w, nil
}

func vtLeaseKey(ws time.Time) string { return vtLeaseKeyMs(ws.UnixMilli()) }

func vtLeaseKeyMs(wsMs int64) string { return fmt.Sprintf("%s%d", vtMetaKey, wsMs) }

// loadVTWindow reads the window's lease: every ID inside it may have been
// handed out before the last close or crash, so the whole lease counts as used.
func (ts *Store) loadVTWindow(ws time.Time, w *vtWindow) error {
	v, err := ts.indexLease(ws.UnixMilli())
	if err == nil && v == nil {
		v, err = ts.refShard.MetaGet(vtLeaseKey(ws))
	}
	if err != nil {
		return fmt.Errorf("graph: read valid-time mint lease: %w", err)
	}
	switch len(v) {
	case 0:
	case 16:
		w.leaseLo, w.leaseHi = int64(binary.BigEndian.Uint64(v[:8])), int64(binary.BigEndian.Uint64(v[8:])) // #nosec G115 -- counters are below 2^58
		w.lo, w.hi, w.used = w.leaseLo, w.leaseHi, true
	default:
		return fmt.Errorf("graph: valid-time mint lease %q: %d bytes: %w", vtLeaseKey(ws), len(v), storecontract.ErrCorruptWire)
	}
	w.loaded = true
	return nil
}

// saveVTLease stores the lease of the window starting at wsMs durably before
// an ID of it is returned.
func (ts *Store) saveVTLease(wsMs, lo, hi int64) error {
	v := binary.BigEndian.AppendUint64(make([]byte, 0, 16), uint64(lo)) // #nosec G115 -- counters are non-negative
	v = binary.BigEndian.AppendUint64(v, uint64(hi))                    // #nosec G115 -- counters are non-negative
	ts.vtLeaseSaves.Add(1)
	if idx := ts.leaseIndex(); idx != nil {
		idx.pend.putClaim(vtLeaseIndexKey(wsMs), v) // written and synced before any row (syncOwnerIndexBeforeRows)
		idx.leaseSync.Store(true)
		return nil
	}
	if err := ts.refShard.MetaSetDurable(vtLeaseKeyMs(wsMs), v); err != nil {
		return fmt.Errorf("graph: save valid-time mint lease: %w", err)
	}
	return nil
}

// saveExactVTLeases shrinks every used window's lease to its minted bounds at
// a clean Close, so a reopen forfeits no ID. A mint racing Close still saves
// its own lease first, so the persisted lease keeps covering every ID.
func (ts *Store) saveExactVTLeases() error {
	ts.vtMu.Lock()
	windows := make(map[int64]*vtWindow, len(ts.vtWindows))
	maps.Copy(windows, ts.vtWindows)
	ts.vtMu.Unlock()
	var errs error
	for wsMs, w := range windows {
		w.mu.Lock()
		if w.loaded && w.used && (w.leaseLo != w.lo || w.leaseHi != w.hi) {
			if err := ts.saveVTLease(wsMs, w.lo, w.hi); err != nil {
				errs = errors.Join(errs, err)
			} else {
				w.leaseLo, w.leaseHi = w.lo, w.hi
			}
		}
		w.mu.Unlock()
	}
	return errs
}

// vtID is the ID of counter c on the store's own field.
func vtID(c int64) int64 { return (&Store{}).vtID(c, 0) }

// vtLeaseTag keys a window's lease in the owner index: 'L' and the window start in ms, big-endian.
const vtLeaseTag = 'L'

func vtLeaseIndexKey(wsMs int64) []byte {
	return binary.BigEndian.AppendUint64([]byte{vtLeaseTag}, uint64(wsMs)) // #nosec G115 -- a window start's bits round-trip
}

// leaseIndex is the owner index when the flush tick keeps the leases there, nil otherwise: a store with the tick
// writes a lease with the key index, synced before any row that carries an ID of it.
func (ts *Store) leaseIndex() *ownerIndex {
	if !ts.tick.on {
		return nil
	}
	ts.ownerIdxMu.Lock()
	defer ts.ownerIdxMu.Unlock()
	return ts.ownerIdx
}

// indexLease is the lease of the window starting at wsMs in the owner index, pending first; nil when it has none.
// A store that keeps its leases there writes none to the reference shard, so this one is the newest.
func (ts *Store) indexLease(wsMs int64) ([]byte, error) {
	ts.ownerIdxMu.Lock()
	idx := ts.ownerIdx
	ts.ownerIdxMu.Unlock()
	if idx == nil {
		return nil, nil
	}
	k := vtLeaseIndexKey(wsMs)
	if v, ok := idx.pend.claim(k); ok {
		return v, nil
	}
	var out []byte
	err := idx.read(func(txn *badgerv4.Txn) error {
		item, err := txn.Get(k)
		if errors.Is(err, badgerv4.ErrKeyNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		out, err = item.ValueCopy(nil)
		return err
	})
	return out, err
}
