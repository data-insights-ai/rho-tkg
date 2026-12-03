package core

import (
	"context"
	"fmt"
	"math"
	"time"

	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// wallClockEvery is how often the default clock re-reads the system clock: it then drifts by
// microseconds, far below the millisecond of an Instant, and follows a step of the system clock within it.
const wallClockEvery = time.Second

// nowInstant returns the current wall-clock time as a types.Instant (Unix
// milliseconds). Used by code paths that have no Core handle (notably
// the package-level test helpers and bootstrap paths). Mutation paths
// inside Core MUST use c.now() instead — that path consults c.clock,
// which tests can override.
func nowInstant() types.Instant {
	return types.Instant(time.Now().UnixMilli())
}

// now returns the current time according to c.clock, as a types.Instant (Unix
// milliseconds), with a per-Core monotonic floor. Defaults to the system clock
// read through the CPU's counter, but still advances by at least 1ms when the wall clock repeats
// or moves backwards, so consecutive mutations cannot collapse transaction
// intervals into the same TxFrom/TxTo instant.
//
// Callers in mutation paths (TxFrom / UpdatedAt / DeletedAt) and event
// timestamp paths use this method; only a handful of test-bootstrap
// call sites still use the package-level nowInstant, where the
// per-Core clock is unavailable.
func (c *Core) now() types.Instant {
	observed := c.clock()
	for {
		last := c.lastInstant.Load()
		next := observed
		if next <= last {
			if last == math.MaxInt64 {
				// Already at the ceiling. Writes are refused by checkWritable
				// (clockExhausted was set when MaxInt64 was handed out), so this
				// path serves READS only — NowTx as an AS-OF pin stays valid.
				c.clockExhausted.Store(true)
				// Saturated: never wrap past MaxInt64 into negative transaction
				// time. Handing back the ceiling repeatedly is wrong but bounded;
				// wrapping is catastrophic and silent (TxFrom is not in the
				// integrity hash, so chain verification keeps passing).
				return types.Instant(math.MaxInt64)
			}
			next = last + 1
		}
		if c.lastInstant.CompareAndSwap(last, next) {
			if next == math.MaxInt64 {
				// This instant is the LAST usable one. MaxInt64 itself is a
				// perfectly good unique stamp, so this write proceeds; the flag
				// makes checkWritable refuse the NEXT one, which could only
				// reuse it. Setting the flag when saturation is DETECTED instead
				// would be a call too late — the write that triggers it would
				// already have committed a duplicate stamp.
				c.clockExhausted.Store(true)
			}
			return types.Instant(next)
		}
	}
}

// peekNow reads the current transaction-clock value WITHOUT reserving an instant —
// max(wall-now, the last handed-out floor), with NO CompareAndSwap. It is the
// observability read behind TempOps.PeekTx: a metrics/polling loop can sample it
// without burning instants (which c.now() would). It is NOT a sound as-of pin — the
// returned value can equal the instant a concurrent c.now() is about to reserve, so
// a read pinned here would include/exclude that write nondeterministically. Use
// NowTx() (or a value returned BY a write) for a sound pin.
func (c *Core) peekNow() types.Instant {
	observed := c.clock()
	if last := c.lastInstant.Load(); last > observed {
		return types.Instant(last)
	}
	return types.Instant(observed)
}

// readNow is the valid-time "now" of a READ: the later of the wall clock and
// the transaction clock (peekNow), reserving nothing. It is the instant every
// implicit "now" of a read resolves to — the TxAt-only doors' valid-time probe
// (normalizeTxAtOnlyOpts, findNodeVersionForOpts / findRelVersionForOpts) and
// the open end of an interval read (resolveOpenEndInstant).
//
// The wall clock alone is not enough (S2-oracle finding, 2026-09-24). A
// version written without an explicit tkg_valid_from starts its valid time at
// its UpdatedAt,
// which c.now() stamps; c.now()'s monotonic floor runs AHEAD of the wall after
// a burst of more than one write per millisecond, after AdvanceClock, and on
// a replica that applied a primary's stamps. Probing at the wall
// then put the newest versions "in the future": a TxAt-only door returned an
// older superseded version, and a different one on each call as the wall
// caught up. The floor dominates every stamp this Core minted or applied, so
// no recorded version starts after readNow().
//
// The wall stays the lower bound — never c.clock() alone — so a test clock set
// in the past does not move reads before the snowflake-derived valid-from of
// rows minted at real time. Caller-asserted valid times never raise the floor,
// so an explicit future tkg_valid_from/tkg_valid_to is still a future fact to
// every read.
func (c *Core) readNow() types.Instant {
	wall := nowInstant()
	if tx := c.peekNow(); tx > wall {
		return tx
	}
	return wall
}

// maxClockAdvanceSkewMillis bounds how far ahead of wall-clock advanceClockFloor
// will accept a floor target, in milliseconds (~10 years). AdvanceClock is the
// HLC merge seam for legitimate cross-machine clock skew, which in practice is
// NTP-scale drift — at most hours, never years — so the tolerance is deliberately
// generous: it never rejects a genuine peer timestamp or a test fast-forward, but
// it decisively catches the unit/scale-mixup bug class (e.g.
// UnixMicro() passed where UnixMilli() is expected inflates a near-now value by
// roughly 1000x, landing millennia ahead) before it can permanently poison the
// graph's transaction clock for the process's life.
const maxClockAdvanceSkewMillis = int64(10 * 365 * 24 * 60 * 60 * 1000)

// advanceClockFloor raises the per-Core monotonic transaction-clock floor to at
// least `to`, returning the resulting floor. It NEVER moves the clock backward:
// to <= the current floor is a no-op that returns the current floor. A `to` that
// lands implausibly far ahead of wall-clock (see maxClockAdvanceSkewMillis) is
// rejected with ErrInvalidClockAdvance rather than silently poisoning the floor.
//
// This is the Hybrid-Logical-Clock merge primitive for a distributed deployment.
// rho-tkg's transaction clock is per-machine; two machines' clocks are not
// globally ordered. A coordinator (a consumer) that observes a peer machine's
// transaction timestamp on an incoming message calls this before stamping any
// local write, so every subsequent local TxFrom is >= every peer timestamp seen
// — establishing a causal (happens-before) order across machines WITHOUT a
// central sequencer. rho-tkg only exposes the seam; the HLC bookkeeping (what to
// advance to, and when) is the coordinator's responsibility.
func (c *Core) advanceClockFloor(to types.Instant) (types.Instant, error) {
	target := int64(to)
	if wall := c.clock(); target > wall+maxClockAdvanceSkewMillis {
		return 0, ErrInvalidClockAdvance
	}
	for {
		last := c.lastInstant.Load()
		if target <= last {
			return types.Instant(last), nil
		}
		if c.lastInstant.CompareAndSwap(last, target) {
			return types.Instant(target), nil
		}
	}
}

// advanceInstantFloor raises the per-Core monotonic commit-clock floor
// (lastInstant) to at least inst, so a subsequent c.now() — and therefore
// Temporal().NowTx() — cannot hand back a value BELOW a TxFrom that entered the
// store by a path OTHER than this session's own c.now(): a stamp reloaded on
// reopen (seedInstantFloorLocked), applied verbatim on a read replica
// (applyChangeRecordLocked), or replayed from an import snapshot. Without this,
// after such an event the commit clock could mint a new TxFrom below an
// already-committed one (TX time going backwards), and NowTx would silently
// under-cover it — the exact anachronism the pin exists to prevent.
//
// This is the INTERNAL sibling of advanceClockFloor. It shares that function's
// plausibility bound (maxClockAdvanceSkewMillis) and differs only in how it
// reports refusal: advanceClockFloor is the caller-facing HLC seam and returns
// ErrInvalidClockAdvance, while this one has no caller to answer, so it simply
// does not advance.
//
// It deliberately does NOT bound its argument against the local wall clock, and
// that placement was got wrong twice. Its callers pass stamps for rows that are
// being COMMITTED — an applied record's, an imported wire's — so silently
// declining to advance stores the row durably while leaving NowTx() below it,
// which is the very anachronism this floor exists to prevent, reintroduced
// quietly. A replica whose own clock lags the primary by years (a stale image,
// a dead RTC, no NTP) would see EVERY legitimate stamp as out-of-bound and stop
// advancing altogether.
//
// The plausibility bound belongs on the UNTRUSTED door instead — the durable
// watermark read off disk on open, where bit rot, a rollback or a unit mix-up
// can supply an absurd value (see plausibleSeedFloor). Overflow safety, the
// catastrophic half of that failure, is enforced independently in now(), so a
// large floor from any source can no longer wrap transaction time negative.
//
// A no-op when inst <= the current floor. Concurrency-safe (CAS loop,
// mirroring now()).
func (c *Core) advanceInstantFloor(inst types.Instant) {
	if inst <= 0 {
		return
	}
	target := int64(inst)
	for {
		last := c.lastInstant.Load()
		if target <= last {
			return
		}
		if c.lastInstant.CompareAndSwap(last, target) {
			return
		}
	}
}

// maxCommitStamp returns the largest SYSTEM-minted transaction-time instant on
// tm — the stamps that come from c.now() (TxFrom, TxTo, UpdatedAt, DeletedAt).
// It deliberately EXCLUDES ValidFrom/ValidTo: those are caller-asserted world
// time (valid time), which may legitimately lie in the future and must never
// pull the commit-clock floor forward.
func maxCommitStamp(tm *types.TemporalMetadata) types.Instant {
	if tm == nil {
		return 0
	}
	m := tm.TxFrom
	if tm.TxTo > m {
		m = tm.TxTo
	}
	if tm.UpdatedAt > m {
		m = tm.UpdatedAt
	}
	if tm.DeletedAt > m {
		m = tm.DeletedAt
	}
	return m
}

// checkCtx performs a non-blocking context cancellation check.
// Returns ctx.Err() if the context is done, nil otherwise.
// Zero overhead when the context is not cancelled.
func checkCtx(ctx context.Context) error {
	if ctx == nil {
		return ErrNilContext
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
		return nil
	}
}

// resolveBackfillTxFrom validates a caller-supplied transaction-time override
// from a create door (the tkg_tx_from property or AddWithTx). It returns 0 —
// "no override, stamp the system clock" — when txFrom is 0. Otherwise the value
// must be a positive instant NOT IN THE FUTURE (ErrInvalidTxFrom): a knowledge /
// transaction time is "when the DB learned a fact", which cannot exceed the
// wall clock at write — the feature is BACKfill, and a future value (e.g. from
// Unix-ms vs the snowflake layer's microsecond unit confusion) would produce an
// inverted TX interval on the version once it is superseded, invisible to every
// AS-OF query yet passing Verify*Chain (TxFrom is not hashed). A valid override
// is honored ONLY when the graph was opened with Config.AllowTxBackfill,
// otherwise ErrTxBackfillDisabled. Value validation precedes the gate check so a
// malformed value is rejected as malformed regardless of privilege. The create
// doors call it for tkg_tx_from; the DeleteWithTx / UpdateWithTx doors call it
// through resolveCallerTxInstant (tx_order.go), which adds t <= 0 and the order
// check against the recorded chain. TxFrom and TxTo are not part of the
// integrity hash, so honoring a valid override never affects the hash chain
// (§4.1).
//
// It does NOT touch the as-of column cache: a past-dated write is reported by
// the door AFTER its store write (notePastDatedWrite, deferred right after this
// call or run after the door's last write). A bump here, before the write, let a
// concurrent as-of build cache the pre-write belief under the new epoch (R14).
func (c *Core) resolveBackfillTxFrom(txFrom types.Instant) (types.Instant, error) {
	if txFrom == 0 {
		return 0, nil
	}
	if txFrom < 0 || txFrom > c.now() {
		return 0, ErrInvalidTxFrom
	}
	if !c.allowTxBackfill {
		return 0, ErrTxBackfillDisabled
	}
	if c.backfillGateHook != nil {
		c.backfillGateHook()
	}
	return txFrom, nil
}

// withBackfillTxFrom returns a shallow copy of props with tkg_tx_from set to
// txFrom, so the AddWithTx ergonomic doors reuse the standard create path (the
// gate is enforced there via resolveBackfillTxFrom). The caller's map is never
// mutated; an explicit txFrom overrides any tkg_tx_from already present.
func withBackfillTxFrom(props map[string]any, txFrom types.Instant) map[string]any {
	out := make(map[string]any, len(props)+1)
	for k, v := range props {
		out[k] = v
	}
	out["tkg_tx_from"] = txFrom
	return out
}

// extractTemporal removes the reserved temporal keys (tkg_valid_from,
// tkg_valid_to, tkg_created_at, tkg_tx_from) from the props map and returns
// their values plus a filtered props map without those keys.
// If none of the reserved keys are present, the original map is returned
// unchanged (no allocation). The caller's original map is never mutated.
//
// The valid-time claims are read on the graph's valid axis a (parseValidClaim,
// round 11): vfSet reports a start claim; validTo is the end as stored (the
// axis's open end without a claim).
//
// tkg_tx_from is the transaction-time backfill override: extraction here is
// pure (no gate check). Each create door funnels the returned txFrom through
// c.resolveBackfillTxFrom, which enforces Config.AllowTxBackfill and rejects
// it in production. A returned txFrom of 0 means "unset — stamp the system
// clock" (§4.1).
func extractTemporal(a types.ValidAxis, props map[string]any) (validFrom types.Instant, vfSet bool, validTo, createdAt, txFrom types.Instant, filtered map[string]any, err error) {
	_, hasVF := props["tkg_valid_from"]
	_, hasVT := props["tkg_valid_to"]
	_, hasCA := props["tkg_created_at"]
	_, hasTF := props["tkg_tx_from"]
	if !hasVF && !hasVT && !hasCA && !hasTF {
		return 0, false, a.OpenEnd(), 0, 0, props, nil
	}

	validFrom, vfSet, err = parseValidClaim(a, props["tkg_valid_from"], "tkg_valid_from")
	if err != nil {
		return 0, false, 0, 0, 0, nil, err
	}
	validTo, vtSet, err := parseValidClaim(a, props["tkg_valid_to"], "tkg_valid_to")
	if err != nil {
		return 0, false, 0, 0, 0, nil, err
	}
	if !vtSet {
		validTo = a.OpenEnd()
	}
	createdAt, err = parseInstant(props["tkg_created_at"], "tkg_created_at")
	if err != nil {
		return 0, false, 0, 0, 0, nil, err
	}
	txFrom, err = parseInstant(props["tkg_tx_from"], "tkg_tx_from")
	if err != nil {
		return 0, false, 0, 0, 0, nil, err
	}
	if vfSet && !a.Open(validTo) && validFrom >= validTo {
		return 0, false, 0, 0, 0, nil, fmt.Errorf("%w: tkg_valid_from %d must be before tkg_valid_to %d",
			ErrInvalidTimeRange, validFrom, validTo)
	}

	filtered = make(map[string]any, len(props))
	for k, v := range props {
		if k != "tkg_valid_from" && k != "tkg_valid_to" && k != "tkg_created_at" && k != "tkg_tx_from" {
			filtered[k] = v
		}
	}
	return validFrom, vfSet, validTo, createdAt, txFrom, filtered, nil
}

// extractTemporalTracked is the update-path mirror of extractTemporal. Returns
// per-field presence flags so update paths can distinguish "caller did not
// supply" from "caller supplied 0". tkg_created_at is rejected on update paths
// (it's per-entity, not per-version); only tkg_valid_from and tkg_valid_to are
// accepted. The claims are read on the graph's valid axis a.
func extractTemporalTracked(a types.ValidAxis, props map[string]any) (updateTemporal, map[string]any, error) {
	_, hasVF := props["tkg_valid_from"]
	_, hasVT := props["tkg_valid_to"]
	if !hasVF && !hasVT {
		return updateTemporal{validTo: a.OpenEnd()}, props, nil
	}

	tmp := updateTemporal{
		hasValidFrom: hasVF,
		present:      true,
		validTo:      a.OpenEnd(),
	}
	if hasVF {
		v, set, err := parseValidClaim(a, props["tkg_valid_from"], "tkg_valid_from")
		if err != nil {
			return updateTemporal{}, nil, err
		}
		tmp.validFrom, tmp.validFromSet = v, set
	}
	if hasVT {
		v, set, err := parseValidClaim(a, props["tkg_valid_to"], "tkg_valid_to")
		if err != nil {
			return updateTemporal{}, nil, err
		}
		// hasValidTo: the key was given. On the legacy axis 0 (no claim) is
		// the open end, which an update writes as given (a reopen); on the
		// literal axis it is the instant 0.
		tmp.hasValidTo = true
		if set {
			tmp.validTo = v
		}
	}
	if tmp.validFromSet && tmp.hasValidTo && !a.Open(tmp.validTo) && tmp.validFrom >= tmp.validTo {
		return updateTemporal{}, nil, fmt.Errorf("%w: tkg_valid_from %d must be before tkg_valid_to %d",
			ErrInvalidTimeRange, tmp.validFrom, tmp.validTo)
	}

	filtered := make(map[string]any, len(props))
	for k, v := range props {
		if k != "tkg_valid_from" && k != "tkg_valid_to" {
			filtered[k] = v
		}
	}
	return tmp, filtered, nil
}

// parseValidClaim converts a tkg_valid_from or tkg_valid_to value (key) and
// reports whether it is a valid-time claim, on the graph's valid axis a
// (round 11):
//
//   - the literal axis (UntimedWholeAxis): every value is the instant it
//     names, the instant 0 included; a types.ExplicitInstant is the same
//     claim. A nil value is no claim (as an absent key). The axis's ends
//     cannot be claimed as instants: a start of +inf and an end of -inf are
//     refused (ErrInvalidTimeRange); a start of types.UnboundedValidFrom and
//     an end of types.InfiniteValidTo are the whole axis on that side.
//   - the legacy axis: 0 or nil is no claim (an unset start, an open end), as
//     before; a types.ExplicitInstant of 0 claims the instant 0, which this
//     store's rows cannot record (they read a stored 0 as "unset" / "open"):
//     refused with ErrZeroInstantLegacyAxis. A non-zero ExplicitInstant is the
//     plain number's claim.
func parseValidClaim(a types.ValidAxis, v any, key string) (types.Instant, bool, error) {
	if v == nil {
		return 0, false, nil
	}
	explicit := false
	if e, ok := v.(types.ExplicitInstant); ok {
		v, explicit = types.Instant(e), true
	}
	t, err := parseInstant(v, key)
	if err != nil {
		return 0, false, err
	}
	if !a.Literal() {
		if explicit && t == 0 {
			return 0, false, fmt.Errorf("%w: %s = the explicit instant 0 on a store whose rows read a stored 0 as %s (Config.UntimedValidStart %s); only an UntimedWholeAxis store records the instant 0",
				ErrZeroInstantLegacyAxis, key, legacyZeroMeaning(key), "UntimedFromTxFrom or UntimedUnbounded")
		}
		return t, t != 0, nil
	}
	if key == "tkg_valid_from" && t == types.InfiniteValidTo || key == "tkg_valid_to" && t == types.UnboundedValidFrom {
		return 0, false, fmt.Errorf("%w: %s %d is an end of the valid axis, not an instant", ErrInvalidTimeRange, key, t)
	}
	return t, true, nil
}

// legacyZeroMeaning is what a stored 0 of key means on the legacy axis.
func legacyZeroMeaning(key string) string {
	if key == "tkg_valid_to" {
		return "the open end"
	}
	return "no start claim"
}

// parseInstant converts a property value to types.Instant (Unix milliseconds).
// A types.ExplicitInstant is refused (ErrInvalidTimeRange): it is a claim of a
// valid time only (parseValidClaim: tkg_valid_from, tkg_valid_to).
func parseInstant(v any, key string) (types.Instant, error) {
	if v == nil {
		return 0, nil
	}
	switch val := v.(type) {
	case types.ExplicitInstant:
		return 0, fmt.Errorf("%w: %s takes no types.ExplicitInstant (an explicit instant is a valid-time claim: tkg_valid_from, tkg_valid_to)", ErrInvalidTimeRange, key)
	case types.Instant:
		return val, nil
	case int:
		return instantFromSigned(int64(val)), nil
	case int8:
		return instantFromSigned(int64(val)), nil
	case int16:
		return instantFromSigned(int64(val)), nil
	case int32:
		return instantFromSigned(int64(val)), nil
	case int64:
		return instantFromSigned(val), nil
	case uint:
		return instantFromUnsigned(uint64(val), key)
	case uint8:
		return instantFromUnsigned(uint64(val), key)
	case uint16:
		return instantFromUnsigned(uint64(val), key)
	case uint32:
		return instantFromUnsigned(uint64(val), key)
	case uint64:
		return instantFromUnsigned(val, key)
	case float32:
		return instantFromFloat32(val, key)
	case float64:
		return instantFromFloat64(val, key)
	default:
		return 0, fmt.Errorf("graph: %s must be a number (Unix ms), got %T", key, v)
	}
}

const (
	maxInt64Value      = int64(^uint64(0) >> 1)
	maxExactFloat32Int = float64(1 << 24)
	minExactFloat32Int = -maxExactFloat32Int
	maxExactFloat64Int = float64(1 << 53)
	minExactFloat64Int = -maxExactFloat64Int
	instantRangeLabel  = "exact int64 millisecond range"
)

func instantFromSigned(v int64) types.Instant {
	return types.Instant(v)
}

func instantFromUnsigned(v uint64, key string) (types.Instant, error) {
	if v > uint64(maxInt64Value) {
		return 0, fmt.Errorf("graph: %s %d outside %s", key, v, instantRangeLabel)
	}
	return types.Instant(int64(v)), nil
}

func instantFromFloat32(v float32, key string) (types.Instant, error) {
	return instantFromFloat(float64(v), minExactFloat32Int, maxExactFloat32Int, key)
}

func instantFromFloat64(v float64, key string) (types.Instant, error) {
	return instantFromFloat(v, minExactFloat64Int, maxExactFloat64Int, key)
}

func instantFromFloat(v, minExact, maxExact float64, key string) (types.Instant, error) {
	if v != math.Trunc(v) {
		return 0, fmt.Errorf("graph: %s %g is not an integer", key, v)
	}
	if v < minExact || v > maxExact {
		return 0, fmt.Errorf("graph: %s %g outside %s", key, v, instantRangeLabel)
	}
	return types.Instant(int64(v)), nil
}

// extractProvenance removes the reserved provenance keys (tkg_author_id,
// tkg_signature, tkg_authorized_by, tkg_auth_level) from the props map and
// returns their values plus a filtered props map without those keys.
// If none of the reserved keys are present, the original map is returned
// unchanged (no allocation). The caller's original map is never mutated (B23).
// Returns an error if any reserved provenance value has an unsupported type
// or tkg_auth_level is out of [0, 255].
func extractProvenance(props map[string]any) (authorID string, sig []byte, authorizedBy string, authLevel uint8, filtered map[string]any, err error) {
	_, hasA := props["tkg_author_id"]
	_, hasS := props["tkg_signature"]
	_, hasABy := props["tkg_authorized_by"]
	_, hasAL := props["tkg_auth_level"]
	if !hasA && !hasS && !hasABy && !hasAL {
		return "", nil, "", 0, props, nil
	}
	if hasA {
		v := props["tkg_author_id"]
		if v != nil {
			s, ok := v.(string)
			if !ok {
				return "", nil, "", 0, nil, fmt.Errorf("graph: tkg_author_id must be a string, got %T", v)
			}
			authorID = s
		}
	}
	if hasS {
		v := props["tkg_signature"]
		if v != nil {
			b, ok := v.([]byte)
			if !ok {
				return "", nil, "", 0, nil, fmt.Errorf("graph: tkg_signature must be []byte, got %T", v)
			}
			sig = types.CloneBytes(b)
		}
	}
	if hasABy {
		v := props["tkg_authorized_by"]
		if v != nil {
			s, ok := v.(string)
			if !ok {
				return "", nil, "", 0, nil, fmt.Errorf("graph: tkg_authorized_by must be a string, got %T", v)
			}
			authorizedBy = s
		}
	}
	if hasAL {
		authLevel, err = parseAuthLevel(props["tkg_auth_level"])
		if err != nil {
			return "", nil, "", 0, nil, err
		}
	}
	filtered = make(map[string]any, len(props))
	for k, v := range props {
		if k != "tkg_author_id" && k != "tkg_signature" && k != "tkg_authorized_by" && k != "tkg_auth_level" {
			filtered[k] = v
		}
	}
	return authorID, sig, authorizedBy, authLevel, filtered, nil
}

// extractProvenanceTracked is like extractProvenance but returns per-field
// presence flags via updateProvenance, so update paths can merge with the
// base entity's existing integrity (B3 — preserve fields the caller did
// not restate). The legacy extractProvenance return shape is preserved
// for callers that don't need merging (e.g. node_add, where there is no
// previous integrity).
func extractProvenanceTracked(props map[string]any) (updateProvenance, map[string]any, error) {
	_, hasA := props["tkg_author_id"]
	_, hasS := props["tkg_signature"]
	_, hasABy := props["tkg_authorized_by"]
	_, hasAL := props["tkg_auth_level"]
	if !hasA && !hasS && !hasABy && !hasAL {
		return updateProvenance{}, props, nil
	}

	prov := updateProvenance{
		hasAuthorID:     hasA,
		hasSignature:    hasS,
		hasAuthorizedBy: hasABy,
		hasAuthLevel:    hasAL,
		present:         true,
	}
	if hasA {
		if v := props["tkg_author_id"]; v != nil {
			s, ok := v.(string)
			if !ok {
				return updateProvenance{}, nil, fmt.Errorf("graph: tkg_author_id must be a string, got %T", v)
			}
			prov.authorID = s
		}
	}
	if hasS {
		if v := props["tkg_signature"]; v != nil {
			b, ok := v.([]byte)
			if !ok {
				return updateProvenance{}, nil, fmt.Errorf("graph: tkg_signature must be []byte, got %T", v)
			}
			prov.signature = types.CloneBytes(b)
		}
	}
	if hasABy {
		if v := props["tkg_authorized_by"]; v != nil {
			s, ok := v.(string)
			if !ok {
				return updateProvenance{}, nil, fmt.Errorf("graph: tkg_authorized_by must be a string, got %T", v)
			}
			prov.authorizedBy = s
		}
	}
	if hasAL {
		al, err := parseAuthLevel(props["tkg_auth_level"])
		if err != nil {
			return updateProvenance{}, nil, err
		}
		prov.authLevel = al
	}

	filtered := make(map[string]any, len(props))
	for k, v := range props {
		if k != "tkg_author_id" && k != "tkg_signature" && k != "tkg_authorized_by" && k != "tkg_auth_level" {
			filtered[k] = v
		}
	}
	return prov, filtered, nil
}

func parseAuthLevel(v any) (uint8, error) {
	if v == nil {
		return 0, nil
	}
	switch val := v.(type) {
	case int:
		return authLevelFromSigned(int64(val))
	case int8:
		return authLevelFromSigned(int64(val))
	case int16:
		return authLevelFromSigned(int64(val))
	case int32:
		return authLevelFromSigned(int64(val))
	case int64:
		return authLevelFromSigned(val)
	case uint:
		return authLevelFromUnsigned(uint64(val))
	case uint8:
		return val, nil
	case uint16:
		return authLevelFromUnsigned(uint64(val))
	case uint32:
		return authLevelFromUnsigned(uint64(val))
	case uint64:
		return authLevelFromUnsigned(val)
	case float32:
		return authLevelFromFloat(float64(val))
	case float64:
		return authLevelFromFloat(val)
	default:
		return 0, fmt.Errorf("graph: tkg_auth_level must be a number, got %T", v)
	}
}

func authLevelFromSigned(v int64) (uint8, error) {
	if v < 0 || v > 255 {
		return 0, fmt.Errorf("graph: tkg_auth_level %d out of range [0, 255]", v)
	}
	return uint8(v), nil
}

func authLevelFromUnsigned(v uint64) (uint8, error) {
	if v > 255 {
		return 0, fmt.Errorf("graph: tkg_auth_level %d out of range [0, 255]", v)
	}
	return uint8(v), nil
}

func authLevelFromFloat(v float64) (uint8, error) {
	if v != math.Trunc(v) {
		return 0, fmt.Errorf("graph: tkg_auth_level %g is not an integer", v)
	}
	if v < 0 || v > 255 {
		return 0, fmt.Errorf("graph: tkg_auth_level %g out of range [0, 255]", v)
	}
	return uint8(v), nil
}

// budgetSupported refuses, before any read, a read budget that bounds work
// only the store can count (decoded bytes, shard opens) when the store does not
// count it (a wrapper around a native store): such a budget would otherwise
// read unbounded and report 0 (RH list R2, READBUDGET). door names the error's
// door; the error is a *store.ReadBudgetError with Limit "unsupported".
func (c *Core) budgetSupported(ctx context.Context, door string) error {
	if c.storeCountsReads {
		return nil
	}
	m := storepkg.ReadMeterFrom(ctx)
	if m == nil || !m.BoundsStoreWork() {
		return nil
	}
	return &storepkg.ReadBudgetError{Door: door, Limit: "unsupported", Work: m.Work()}
}
