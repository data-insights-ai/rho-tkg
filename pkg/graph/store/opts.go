package store

import "github.com/data-insights-ai/rho-tkg/v4/pkg/types"

// DistanceMetric determines how similarity is measured between two vectors
// stored in a Store-backed vector index.
type DistanceMetric uint8

// Distance metrics for vector indexes.
const (
	DistanceCosine DistanceMetric = iota + 1
	DistanceEuclidean
)

// ShardDepth controls which shard tiers are included in merge queries.
// Zero (DepthAll) includes all tiers — backward-compatible default.
type ShardDepth byte

// Shard-depth selectors for Store queries. Single-shard stores accept the
// defined selectors but treat them equivalently because they have no cold tiers.
const (
	DepthAll  ShardDepth = 0 // All tiers (default, backward-compatible).
	DepthHot  ShardDepth = 1 // Hot shard only.
	DepthWarm ShardDepth = 2 // Hot + warm shards.
)

// QueryOpts controls pagination and temporal filtering for unbounded query methods.
// Zero values mean "return all" — backward-compatible with existing callers.
type QueryOpts struct {
	Limit int // Max results. 0 = no limit.
	// LocalStream (streams prototype): 1+s reads only write stream s; 0: every stream.
	LocalStream int
	After       types.EntityID // Return entities with ID > After. 0 = from start.

	// Temporal filters — zero values = no filter (backward-compatible).
	// ValidAt takes precedence if both ValidAt and ValidStart/ValidEnd are set.
	// Without its presence flag (below), 0 is the only "unset" value: a
	// negative instant is a real one (a row may be valid before the epoch, or
	// from -inf: types.UnboundedValidFrom), so [types.UnboundedValidFrom,
	// math.MaxInt64) is "any valid time" with a real interval filter. The Has*
	// methods are the one rule.
	ValidAt    types.Instant // Point-in-time filter (valid time). 0 = disabled.
	ValidStart types.Instant // Interval filter start. Both must be non-zero for an interval filter.
	ValidEnd   types.Instant // Interval filter end (exclusive). 0 = disabled.

	// Explicit presence (v4.59.0): each flag makes its time filter a filter
	// whatever its instants are, so 0 and negative instants are ordinary
	// instants (AT TIME 0, BETWEEN x AND 0). ValidAtSet: ValidAt is a point
	// filter. ValidWindowSet: [ValidStart, ValidEnd) is an interval filter,
	// either bound may be 0. TxAtSet / TxPinSet: TxAt / TxPin is a pin. An
	// unset flag keeps the zero-means-unset reading above. The precedence and
	// conflict rules are unchanged (ValidAt over the window; TxPin excludes
	// the rest). Every door reads presence through the Has* methods below.
	ValidAtSet     bool
	ValidWindowSet bool
	TxAtSet        bool
	TxPinSet       bool

	// TxAt restricts the chain to versions recorded by the given transaction
	// time: TxFrom <= TxAt only. 0 = no TX filter (current behaviour: any
	// version regardless of when it was written). TxTo deliberately does NOT
	// bound visibility — superseded is not retracted, so a version remains the
	// authority for its valid-time slot at every later TxAt (the
	// old TxTo-bounded predicate made NodeAtTx(oldVT, now) return nothing after
	// any update). Combine with ValidAt / ValidStart / ValidEnd for bitemporal
	// queries.
	//
	// WARNING — TxAt is NOT a "belief state as of T" pin. Setting TxAt WITHOUT a
	// valid-time filter (ValidAt / ValidStart / ValidEnd) does NOT return
	// "everything known at T": the generic scan doors (ByLabel / ByType / All)
	// still apply an IMPLICIT valid-at-now filter — now being the later of the
	// wall clock and the graph's transaction clock (which runs ahead of the wall
	// after a write burst), so no version the graph recorded starts after it —
	// and any entity whose fact
	// was only valid in the PAST (explicit tkg_valid_to before now) is silently
	// dropped even though it was well and truly known at T. To reconstruct the
	// pure knowledge-time belief state ("everything recorded by T, regardless of
	// world-time"), use TxPin instead — it resolves each entity through the same
	// as-of resolution as g.Temporal().NodesAsOf/RelsAsOf with NO valid-time
	// filtering. TxAt is for genuine BITEMPORAL queries where you also pin a
	// world-time coordinate.
	TxAt types.Instant

	// TxPin is a BELIEF-STATE pin: pure knowledge-time (transaction-time)
	// resolution with NO valid-time filtering. Setting TxPin to T makes the
	// generic scan doors (ByLabel / ByType / All) return exactly the belief
	// state recorded by T — identical semantics to g.Temporal().NodesAsOf(T) /
	// RelsAsOf(T), only reached through the generic QueryOpts door and post-
	// filtered by label/type/property. Every entity whose newest belief was
	// recorded by T is included (including facts valid only in the past, and
	// entities deleted AFTER T but visible at T); entities whose decisive belief
	// was superseded or hard-deleted by T are absent. 0 = disabled.
	//
	// TxPin is mutually exclusive with every valid-time filter (ValidAt /
	// ValidStart / ValidEnd) AND with TxAt: setting TxPin together with any of
	// them is a query error (ErrConflictingTemporalOpts) rather than a silent
	// mis-resolution. Reach for TxAt (+ a valid-time coordinate) for genuine
	// bitemporal point/interval queries; reach for TxPin for "the whole graph as
	// it was believed at T".
	TxPin types.Instant

	// IncludeEclipsed is reserved and has no effect. No row is skipped for
	// valid-time queries: a cascade correction appends newer beliefs and
	// leaves covered rows in place (they answer at earlier TxAt pins), and a
	// one-tick [t, t+1) row is an ordinary span. Kept for API compatibility.
	IncludeEclipsed bool

	// Depth controls which shard tiers to query. 0 (DepthAll) = all tiers.
	// Single-shard stores accept only the defined enum values, but all valid
	// depth values see the full single shard.
	Depth ShardDepth

	// NoSort skips the O(n log n) node-ID sort that label scans apply before
	// materialisation. Order-independent consumers (aggregation, count,
	// unordered RETURN without ORDER BY — openCypher leaves such order
	// undefined) set it to drop the sort term, which dominates large scans
	// (the sort makes an O(|V|) scan grow at ~|V|^1.2). HONOURED ONLY when
	// After == 0: keyset pagination (After > 0) requires sorted order, so a
	// paginated query keeps the sort regardless of this flag.
	NoSort bool

	// ValidEndAfter (VALIDENDPRUNE, since v4.94.0) keeps only the nodes whose
	// effective timeline (the segments NodeEffectiveTimeline gives at the read)
	// has a segment ending at or after it, or an open one. Only the graph's
	// ByLabelAndProperty and ByLabelAndPropertyValues take it, as a current read:
	// with a time filter or on any other door it is refused. ValidEndAfterSet
	// makes 0 a bound; unset, 0 is no bound (HasValidEndAfter). A definition
	// listed in the store's PropertyIndexValidEnd prunes from its entries
	// without reading the rows; every other answers by reading them.
	ValidEndAfter    types.Instant
	ValidEndAfterSet bool

	// ValidStartFrom..ValidStartTo (VALIDSTART) keeps only the versions whose
	// effective valid start (storeutil.RelValidFrom on the graph's axis: the
	// claimed valid-from, else the transaction time) lies in [ValidStartFrom,
	// ValidStartTo], both ends included, AND every other filter: the versions
	// resolve among the ones starting in the range, so a relationship whose
	// later version starts outside it answers with an older one inside it that
	// meets the other filters. Present only
	// with ValidStartRangeSet (HasValidStartRange). Only the graph's
	// version-aware adjacency doors take it (Rels().ForEachAdjacentEndpointAt,
	// its Ctx form and ForEachAdjacentRelAt), together with a temporal filter;
	// every other door refuses it (ErrValidStartRangeUnsupported). A store with
	// store.AdjacencyValidStartCapability leaves out the shards that hold no
	// row starting in the range (tiered).
	ValidStartFrom     types.Instant
	ValidStartTo       types.Instant
	ValidStartRangeSet bool

	// meter and meterDoor: the read budget a Ctx door took from its context
	// (WithReadBudget), counted by the internal steps the options reach.
	// hold: the read's hold scope (Held), shared by the gathers of one read.
	meter     *ReadMeter
	meterDoor string
	hold      *holdScope
}

// WithReadMeter returns o counting its reads in m as door, with no hold scope.
// The graph's Ctx doors set it from their context; a nil m meters nothing.
func (o QueryOpts) WithReadMeter(m *ReadMeter, door string) QueryOpts {
	o.meter, o.meterDoor, o.hold = m, door, nil
	return o
}

// Held returns o with a hold scope for one read whose gathers charge entries
// before producing them (ReadTally.Held): set once per read, so
// every gather of it (each label, each shard) shares one room. o itself when
// it has no meter or already has a scope; an unlimited meter still counts holds.
func (o QueryOpts) Held() QueryOpts {
	if t := o.ReadTally().Held(); t != nil {
		o.hold = t.hold
	}
	return o
}

// ReadMeter returns the meter o counts in and its door name (nil: none).
func (o QueryOpts) ReadMeter() (*ReadMeter, string) { return o.meter, o.meterDoor }

// ReadTally returns o's meter bound to its door and its hold scope, for a
// store to count the bytes it decodes and the entries it holds (nil: no
// budget, nothing counted).
func (o QueryOpts) ReadTally() *ReadTally {
	t := o.meter.Tally(o.meterDoor)
	if t != nil {
		t.hold = o.hold
	}
	return t
}

// AddCandidates counts n candidates in o's meter (none: nothing), returning
// the budget error past a limit.
func (o QueryOpts) AddCandidates(n int) error { return o.meter.AddCandidates(o.meterDoor, n) }

// AddBufferBytes counts n buffer bytes in o's meter, as AddCandidates.
func (o QueryOpts) AddBufferBytes(n int) error { return o.meter.AddBufferBytes(o.meterDoor, n) }

// HasValidEndAfter reports whether ValidEndAfter is a bound: ValidEndAfterSet,
// or a non-zero ValidEndAfter.
func (o QueryOpts) HasValidEndAfter() bool {
	return o.ValidEndAfterSet || o.ValidEndAfter != 0
}

// HasValidStartRange reports whether [ValidStartFrom, ValidStartTo] is a
// valid-start filter: ValidStartRangeSet.
func (o QueryOpts) HasValidStartRange() bool { return o.ValidStartRangeSet }

// ValidStartRange returns the valid-start filter and whether it is present
// (HasValidStartRange).
func (o QueryOpts) ValidStartRange() (ValidStartRange, bool) {
	return ValidStartRange{From: o.ValidStartFrom, To: o.ValidStartTo}, o.HasValidStartRange()
}

// ValidStartRange is a closed range of valid starts [From, To], both ends
// included (QueryOpts.ValidStartFrom..ValidStartTo). After, when not nil, is a
// place in a read by valid start: the read hands out only what comes after it.
type ValidStartRange struct {
	From, To types.Instant
	After    *ValidStartPos
}

// ValidStartPos is a relationship's place in the order of (start, ID): its
// start on the store's valid axis and its ID.
type ValidStartPos struct {
	Start types.Instant
	Rel   types.RelID
}

// Contains reports whether start lies in r.
func (r ValidStartRange) Contains(start types.Instant) bool {
	return r.From <= start && start <= r.To
}

// Meets reports whether r and the closed range [lo, hi] share an instant.
func (r ValidStartRange) Meets(lo, hi types.Instant) bool {
	return lo <= r.To && r.From <= hi
}

// The Has* methods are the one presence rule for the time filters: every door
// and store decides "is this filter present" here, never on a raw field. A
// set presence flag makes its filter present at any instant (0 and negative
// included); unset, 0 is "no filter" (ledger rows 60 and 63).

// HasValidAt reports whether ValidAt is a point filter: ValidAtSet, or a
// non-zero ValidAt. It takes precedence over the interval.
func (o QueryOpts) HasValidAt() bool {
	return o.ValidAtSet || o.ValidAt != 0
}

// HasValidInterval reports whether [ValidStart, ValidEnd) is a valid-time
// interval filter: ValidWindowSet (either bound may be 0), or both bounds
// non-zero. A negative bound, types.UnboundedValidFrom included, is a real
// bound; an unflagged lone bound is no filter. It does not look at ValidAt,
// which takes precedence.
func (o QueryOpts) HasValidInterval() bool {
	return o.ValidWindowSet || o.ValidStart != 0 && o.ValidEnd != 0
}

// HasValidTimeFilter reports whether opts carries a valid-time filter: a point
// (HasValidAt) or an interval (HasValidInterval). It ignores TxAt and TxPin: a
// store's current-row push-down holds no answer for them; the graph layer
// routes every temporal filter through its history-aware fold.
func (o QueryOpts) HasValidTimeFilter() bool {
	return o.HasValidAt() || o.HasValidInterval()
}

// HasTxAt reports whether TxAt is a transaction-time pin: TxAtSet, or a
// non-zero TxAt.
func (o QueryOpts) HasTxAt() bool {
	return o.TxAtSet || o.TxAt != 0
}

// HasTxPin reports whether TxPin is a belief-state pin: TxPinSet, or a
// non-zero TxPin.
func (o QueryOpts) HasTxPin() bool {
	return o.TxPinSet || o.TxPin != 0
}

// HasTimeCoordinate reports whether opts names any time coordinate: a present
// filter (HasValidTimeFilter, HasTxAt, HasTxPin) or an unflagged lone
// interval bound. The doors that answer from current values only (index
// counts, ordered and prefix seeks) decline or fold on it, and TxPin
// conflicts with any of it, as before v4.59.0.
func (o QueryOpts) HasTimeCoordinate() bool {
	return o.HasValidAt() || o.HasValidBound() || o.HasTxAt() || o.HasTxPin()
}

// HasValidBound reports whether opts names an interval bound: ValidWindowSet,
// or either bound non-zero (a lone bound included, which HasValidInterval
// does not count as a filter).
func (o QueryOpts) HasValidBound() bool {
	return o.ValidWindowSet || o.ValidStart != 0 || o.ValidEnd != 0
}
