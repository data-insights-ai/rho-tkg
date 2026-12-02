# rho-read

read doors, the read meter, the cost of reads over cold shards and long histories.

Items of this topic; the head of [index.md](index.md) says how to use them. Fields: [index.md](index.md#fields).
Code facts are read at origin/main f837590b (v4.107.17); paths without a prefix are under `pkg/graph/`..

Two terms used below. The read meter is `store.ReadMeter` (`store/read_budget.go`): one per cut, carried in the
context, charged by every `...Ctx` door before the work for candidates, decoded bytes, buffer bytes and shard opens;
a door that cannot count a dimension refuses a budget on it (`budgetSupported`). A cold shard is a day shard past
`Config.ColdAfter`; it is closed and opened by the read that needs it (`MaxOpenColdShards` may keep some open).

### RHO-13 The cost of a backfill read in rho is measured: per shard open, per row, rows read against rows kept

- area: RHO
- kind: measure
- provides: PERF
- state: idea
- release: 5.18
- owner: -
- depends: -
- blocks: RHO-14, RHO-1003; Sigma's backfill batching
- links: -

#### Goal

A consumer's rules read an entity's past rows when the entity is first flagged: a read by property value over
many days, most of them cold shards. Its cost in rho is not measured, so nobody can say whether a week-late event
makes a cut slow or whether rho needs a new door.

#### Current state

- A property read under a meter is `Nodes().ByLabelAndPropertyCtx` / `Rels().ByTypeAndPropertyCtx`
  (`internal/core/read_budget_lookup_doors.go`); on the tiered store it opens each closed shard it needs, charged.
- A metered read opens a cold shard read-only (`openColdReadOnlyLocked`, `store/tiered`); a late write opens it
  with an 8 MiB memtable.
- No benchmark reads one key over several cold days.

#### Design

- A benchmark on the tiered store with 28 day shards, 25 of them cold, filled with generated event edges (two
  indexed properties each): one key, and 100 keys in one pass, through the property door with a valid window of
  1, 7 and 28 days.
- Reported per case: milliseconds per shard open, microseconds per row returned, rows examined over rows kept,
  bytes charged to the meter, at `MaxOpenColdShards` 0, 2 and 28.
- The result decides RHO-14 (a byte cap on open shards) and RHO-1003 (a start-bounded door), and tells a
  consumer whether the read or its own work per row dominates a backfill.

#### Test

`BenchmarkBackfillByPropertyOverColdDays` in `store/tiered` (`make bench`), with the counters above as reported
metrics; one unlimited control per case asserts the rows returned equal the rows written for the key.

#### Open points

- The first test of an item runs ai-soc's path; for a measurement that is ai-soc's backfill of one flagged key
  on test rows, taken once beside the benchmark.

### RHO-14 Open shards are capped by bytes, not by count

- area: RHO
- kind: feature
- provides: MEM
- state: idea
- release: 5.18
- owner: -
- depends: RHO-13
- blocks: -
- links: -

#### Goal

A backfill over W days touches W minus 3 cold shards. With two kept open every further day is a reopen; with all
open, at the 10.4 MiB a cold open costs (RHO-6), the memory is about 0.26 GiB for 28 days and 3.8 GiB for a year.
The cap that fits both is a number of bytes the host gives rho, not a number of shards.

#### Current state

- Built: a metered read opens a cold shard read-only; `tiered.Store.MemoryStats` reports the RAM of open stores per
  tier, and ai-soc reads it.
- The cap is a count: `tiered.Config.MaxOpenColdShards` (0 closes after each read). ai-soc sets it.

#### Design

- `tiered.Config.MaxOpenColdBytes`: cold shards opened by reads stay open while the sum of their reported bytes
  (the figure `MemoryStats` gives per handle) is under it; the least recently read closes first. The count cap is
  deleted in the same change (no second mechanism), and ai-soc sets the byte value.
- The handle sweep stays the one place that closes shards.

#### Test

First in ai-soc: a backfill over ten cold days under a byte cap that fits three; asserts `MemoryStats` for the cold
tier never above the cap and equal answers to an uncapped run. Then `TestOpenColdShardsStayUnderTheByteCap` in
`store/tiered` with the pin, late-write and close-fault cases of the sweep's tests.

#### Open points

- Whether RHO-13 shows the need at all; without it this item is deleted.

### RHO-15 A deleted relationship's history read opens only the shard that holds it

- area: RHO
- kind: perf
- provides: PERF
- state: parked: waits for a cut refused at shard opens on ai-soc's path
- release: later
- owner: -
- depends: -
- blocks: -
- links: `TestReadBudget_AdjacentEndpointAtShardOpens`

#### Goal

Reading the history of a relationship that was deleted asks every history shard that is not sealed, and every
sealed one whose ID span could hold it. After a kill, until the sweep seals the cold shards again, that is every
cold shard, each open charged to the cut.

#### Current state

- The endpoint door `Rels().ForEachAdjacentEndpointAtCtx` opens a start node's own day shard alone once cold
  shards are sealed (`TestReadBudget_AdjacentEndpointAtShardOpens`, `internal/core`).
- A node's former relationships are kept in its ex-adjacency (`internal/core/adjacency_version.go`,
  `store.ExAdjacencyCapability`); the history read does not use it to pick the shard.

#### Design

- The ex-adjacency entry names the relationship's ID, whose time part names its day shard; the history read
  opens that shard and no other.

#### Test

In `internal/core`: the endpoint test's fixture with its cold shards unsealed; asserts one shard open for a deleted
edge's history against an unlimited control.

#### Open points

- None.

### RHO-16 A test can wait for a cold shard's close instead of timing it

- area: RHO
- kind: fix
- provides: STABLE
- state: designed
- release: 5.18
- owner: -
- depends: -
- blocks: -
- links: -

#### Goal

A consumer's test of a read that must open no shard needs a cold shard to be closed before it reads. It has no
way to know when the close happened, so it fails rarely under load on its precondition.

#### Current state

- The handle sweep closes cold shards (`store/tiered/handle_sweep.go`). Its only doors for tests are in rho's own
  `test_export.go` (`SweepHandlesForTest`, `SweepPassForTest`), which another module cannot call.

#### Design

- A public, read-only observable on the tier API: the number of cold shards open now (it is already in
  `ShardAccessStats` / `MemoryStats` as counts per tier). The Sigma test polls that with a deadline; no new hook
  in production code if the existing counts suffice.
- If they do not: one exported method on `tier.API` that runs a sweep pass and returns when it is done.

#### Test

In Sigma: the test's precondition waits on the count; 500 runs under load green. In rho: the count is 0 after a
sweep pass over a store whose cold shards have no pin.

#### Open points

- Adding a public method needs the maintainer's word; the count route does not.

### RHO-17 The member-time statistics answer at a pin and for a filter value

- area: RHO
- kind: feature
- provides: PERF
- state: idea
- release: 5.20
- owner: -
- depends: -
- blocks: -
- links: -

#### Goal

Sigma's planner prices a timed read from rho's statement of how a label's members are spread in time. The
statement exists for the present and the whole label only, so a read at a pin, or of one property value, is priced
from the wrong figures.

#### Current state

- `Stats().LabelTimeStats(label)` (`stats/api.go:420`, `internal/core/member_time_stats.go`) takes a label alone.
  Sigma's planner calls it when it prices a timed read.

#### Design

- `LabelTimeStatsAt(label, pin, filter)`: the same figures for the members at a transaction-time pin and, where a
  property filter is given, for the members holding that value, from the property index's member entries.
- A label whose index is current-only (`PropertyIndexCurrentOnlyLabels`) refuses the pinned form with
  `ErrPropertyIndexCurrentOnly`.

#### Test

First in Sigma: a timed read at a pin over a label that grew tenfold after the pin plans with the pinned figures
(EXPLAIN shows the row estimate of the pin). In rho `TestLabelTimeStatsAtAPin`: figures at a pin equal the figures
of a store written only up to the pin.

#### Open points

- None.

### RHO-18 Every rho read that ai-soc's cycle reaches is charged to the cut's read meter

- area: RHO
- kind: fix
- provides: MEM
- state: idea
- release: later
- owner: -
- depends: RHO-20
- blocks: ai-soc's one memory account per cut
- links: -

#### Goal

One memory account per cut is the system's rule. It holds for rho only if every read the cut's path can reach
stops at the cut's meter; one unmetered door is unbounded memory inside a bounded cut.

#### Current state

- The as-of reads are metered (released in v4.107.3). The doors named `...Ctx` charge; the plain doors of the
  same reads do not take a meter.
- No list exists of the rho doors ai-soc's and Sigma's cycle path calls, with metered or not per door.

#### Design

- The inventory: every rho call reachable from ai-soc's cycle (its writer, Sigma's sources, the restore), by a
  static call listing over both repositories, each marked metered, unmetered or refused under a meter.
- Each unmetered one becomes a call of its `...Ctx` door at the caller, or a row of RHO-20 where rho has no
  metered door for it.

#### Test

In ai-soc: one cut over test rows under a meter with a limit of 1 in each dimension in turn; asserts the cut is
refused by the meter in every dimension (no read completes outside it), against an unlimited control.

#### Open points

- Overlaps RHO-20, which builds the mechanism; this item is the list and the callers' side.

### RHO-20 Every native iterator and shard open goes through one mechanism that requires a tally

- area: RHO
- kind: feature
- provides: MEM
- state: parked: stopped 19 Nov mid-build; nothing of the build is on a branch
- release: later
- owner: -
- depends: -
- blocks: RHO-18; ai-soc's read admission
- links: -

#### Goal

A read door can do work its caller's meter has not charged: a tally that is optional or nil, a count taken after
the work, a private loop over an iterator. Found so far on the composite walk, the composite page, the range
doors, and the paged member door under a budget (it takes no tally). Fixing each door alone leaves the next one
open; the maintainer's order is one general mechanism.

#### Current state

- `store.ReadMeter` and `ReadBudget` are in `store/read_budget.go`; doors opt in through
  `opts.WithReadMeter(...)` and `budgetSupported`.
- Neither named test exists in rho or ai-soc. The half-built change (73 files) was not kept.

#### Design

- One type owns badger iterators and shard opens for reads. It cannot be constructed without a tally (an
  unlimited tally is explicit), and it charges each step before it yields. Every read door, public or internal,
  takes its iterators and opens from it; a private iterator loop outside it fails a lint test.
- A door that cannot charge a dimension refuses a budget on that dimension before it starts.
- The paged member door takes the tally of its caller.

#### Test

First, in ai-soc: `TestCompositeWalkStopsAtTheLimit` (a composite read over several keys and shards that each fit
the limit and exceed it together stops at the meter; an unlimited control returns the rows). Then
`TestReadDoorsChargeBeforeWork`: one row per public read door found by reflection; each is called under a limit of
one candidate with a counter at the native boundary and must be refused before the counter passes the limit.

#### Open points

- The earlier analysis was in the evidence folder and is not in the repository; the design above is the item's
  one-sentence aim spelled out and is to be written properly before the build.

### RHO-21 A read that pinned its view before Close returns `ErrStoreClosed`

- area: RHO
- kind: fix
- provides: CORRECT
- state: idea
- release: 5.18
- owner: -
- depends: -
- blocks: -
- links: -

#### Goal

On a plain badger or sharded store, a read that took its as-of view before `Close` and continues after it gets
badger's own untyped error. A caller cannot tell "the store was closed" from a fault. The tiered store waits for
shard pins and is not affected.

#### Current state

- `ErrStoreClosed` is returned at the doors' entry checks (`store/badger/badgerstore.go`, `store/tiered`). A read
  already past the check is not mapped.

#### Design

- The badger store's read helpers map badger's closed-database error to `ErrStoreClosed` where they return.

#### Test

`TestReadAfterCloseIsErrStoreClosed` in `store/badger`: a read blocked after it pinned its view, `Close`, then the
read continues; asserts `errors.Is(err, ErrStoreClosed)`.

#### Open points

- Low priority: ai-soc runs the tiered store.

### RHO-22 A bounded correction in a cold process plans without listing the whole chain

- area: RHO
- kind: perf
- provides: PERF
- state: designed
- release: 5.13.4
- owner: -
- depends: -
- blocks: -
- links: -

#### Goal

A correction of a node's validity plans its change from the node's existing versions. In a process that has not
read the node yet (after a restart) the planner lists the node's whole version chain once, even when the
correction touches only its newest part. That is write CPU per fact after every restart.

#### Current state

- `Core.nodeMissPlan` (`internal/core/cascade_meta.go:132`) is the planner for a node whose head is not cached.
- The stamps sidecar exists per node; the planner does not read its two properties used below.

#### Design

- The stamps sidecar proves two properties of a chain: `Rising` (each row starts at or above every finite bound
  of the rows below it) and `Void`. With both, a head entry built from a suffix of the chain carries the bounds of
  the lowest row read and is enough to plan a correction inside that suffix.
- The planner reads the suffix the correction needs and plans; it lists the whole chain only when the sidecar
  cannot prove the properties.

#### Test

`TestBoundedCorrectionReadsASuffix` in `internal/core`: a node with 1,000 versions, a fresh process, one
correction of the newest interval; asserts decoded versions at most 8 by the native decode counter, and the same
result as a planner that lists all.

#### Open points

- None.

### RHO-23 A chain longer than the head entry's cap is still read in part

- area: RHO
- kind: perf
- provides: PERF
- state: parked: paused 19 Nov, necessary work first
- release: later
- owner: -
- depends: -
- blocks: -
- links: -

#### Goal

The cached head of an entity keeps at most 2,048 pieces. For a chain beyond that the read of the tail falls back
to reading the whole chain, so the longest chains cost the most per read.

#### Current state

- `headMaxEntryPieces = headStripeMaxWeight / 8` (2,048) in `internal/core/effective_head.go:100`.

#### Design

- A chain past the cap keeps a head entry of its newest 2,048 pieces with the bound below which it is
  incomplete; a read above the bound is served from it, a read below reads the tail from that bound down.

#### Test

`TestLongChainTailReadIsBounded` in `internal/core`: a chain of 5,000 pieces, a read of its newest state; asserts
decoded pieces at most the cap.

#### Open points

- None.

### RHO-24 An untyped adjacency read of a reference node lists only the shards that hold its edges

- area: RHO
- kind: perf
- provides: PERF
- state: parked: paused 19 Nov, necessary work first
- release: later
- owner: -
- depends: -
- blocks: -
- links: -

#### Goal

Reading all relationships of a reference node without a type asks every shard that has rows at all, although the
node's edges are in a few of them. Shard opens per adjacency read grow with the archive.

#### Current state

- The typed and the endpoint doors are narrowed already (RHO-15's test). The untyped read's shard list was not
  read here.

#### Design

- The reference node's adjacency keeps, per day shard, whether it holds an edge of the node (the owner index
  already maps IDs to shards); the untyped read lists from that.

#### Test

`TestUntypedAdjacencyOpensOnlyItsShards` in `internal/core`: a reference node with edges on 2 of 20 day shards;
asserts 2 shard opens under a meter.

#### Open points

- None.

### RHO-25 The reads a write door makes run under a meter

- area: RHO
- kind: feature
- provides: MEM
- state: parked: waits for a design after RHO-4
- release: later
- owner: -
- depends: RHO-4
- blocks: -
- links: -

#### Goal

A write reads before it writes: it probes for the existing entity and reads endpoint rows. Those reads are charged
to no meter, so a cut's writes can use memory the cut's account does not see.

#### Current state

- The write doors take no meter. Which probes they make was listed only in the evidence folder.

#### Design

- None yet. Its direction: the write session carries the cut's meter and its probes charge it as reads do.

#### Test

To be named with the design. Its first test, in ai-soc: a cut's write of 1,000 edges to existing endpoints under
a meter limit below the endpoint rows' bytes is refused by the meter.

#### Open points

- None.

### RHO-26 Six read costs from ai-soc's read-back inventory are measured, then fixed or dropped

- area: RHO
- kind: perf
- provides: PERF
- state: parked: waits for ai-soc's measuring run
- release: later
- owner: -
- depends: -
- blocks: -
- links: -

#### Goal

An inventory of ai-soc's reads of 3 Nov named six places where rho does more work than the read needs. Three of
them were expected to matter under Sigma's load. None has been measured.

#### Current state

- Only their names are in the repository: a miss on a unique lookup, an owner lookup that is dropped, an edge
  row read, a row read in a cascade, a decode at the floor, and the database view taken per read. Their
  descriptions were in the evidence folder.
- Sigma's read path changed since (the session no longer reads its state back from rho), so the list may be
  mostly moot.

#### Design

- One profile of ai-soc's cycle on the current pair. Each of the six that shows above 1 % of the cycle's CPU or
  allocation becomes an item with its own key; the rest are dropped here.

#### Test

The profile's report.

#### Open points

- Without the descriptions the six cannot be worked individually; the profile replaces them.

### RHO-27 A relationship property read on an on-disk index without a valid window counts the entries it rejects

- area: RHO
- kind: fix
- provides: MEM
- state: parked: waits for a caller
- release: later
- owner: -
- depends: -
- blocks: -
- links: -

#### Goal

`Rels().ByTypeAndPropertyCtx` on a relationship type whose property index is kept on disk, read without a valid
window, walks the index with no budget: entries it examines and rejects are not charged. No caller does this
today (Sigma's reads pass a window and are charged).

#### Current state

- The door is `internal/core/read_budget_lookup_doors.go:33`; on-disk relationship indexes are listed in
  `Config.RelPropertyIndexOnDiskTypes`. The unbudgeted walk was not located here.

#### Design

- The walk takes the caller's tally and charges each examined entry before it is tested (RHO-20's mechanism does
  this for every door; if RHO-20 lands first this item is deleted).

#### Test

`TestRelPropertyDiskWalkCountsRejectedEntries` in `internal/core`: a type on disk with 1,000 entries of which 10
match, read without a window under a candidate limit of 100; asserts a refusal, against an unlimited control.

#### Open points

- None.

### RHO-29 History reads take less than 10 % of allocated bytes on ai-soc's workload

- area: RHO
- kind: perf
- provides: PERF,MEM
- state: parked: after the memory and profiling work on the small production-sized example
- release: later
- owner: -
- depends: -
- blocks: -
- links: -

#### Goal

Reads and writes once rebuilt a key's whole history each time. Most of that is released (v4.103.0 to v4.105.2).
What is left is not known to matter: the item ends when a profile of ai-soc's workload shows history reads below
10 % of allocated bytes.

#### Current state

- Left of the design, by name only (their text was in the evidence folder): a second cache option, misses on a
  first read, a pre-flight, and one further option.

#### Design

- A profile of ai-soc's cycle on the current pair. Below 10 %: delete this item. Above: the largest allocator
  under the history read is fixed, and the profile is taken again.

#### Test

The profile; then a part test at the allocator found.

#### Open points

- None.

### RHO-30 `HasHistory` answers for a batch of IDs in one scan

- area: RHO
- kind: perf
- provides: PERF
- state: designed
- release: 5.20
- owner: -
- depends: -
- blocks: -
- links: -

#### Goal

A caller that asks `HasHistory` for many IDs pays one probe each. One scan over the batch would cost less at a
restore, which was where Sigma asked many at once.

#### Current state

- `Nodes().HasHistory(id)` and `HasHistoryCtx(ctx, id)` take one ID (`nodes/api.go`, `internal/core/
  history_presence.go`); the same for relationships. A cold shard answers by a per-ID key probe.
- Sigma calls `HasHistory` for the entities it adopts and reads by ID. Whether its restore still asks in bulk
  after its state left rho was not read.

#### Design

- First count Sigma's calls per restore on the current pair. Under 1,000: delete this item.
- Otherwise `HasHistoryManyCtx(ctx, ids)`: IDs sorted, one forward scan per shard over the history-presence
  keys, charged per key examined.

#### Test

In Sigma first: a restore of a session with 10,000 held entities; asserts rho's iterator seeks at most the number
of shards touched. In rho `TestHasHistoryManyEqualsSingle`.

#### Open points

- None.

### RHO-31 A transaction-time walk by IDs merges across shards

- area: RHO
- kind: feature
- provides: PERF
- state: building
- release: 5.20
- owner: -
- depends: -
- blocks: -
- links: -

#### Goal

Sigma's state restore and as-of cuts read many entities as of one transaction-time pin. On the tiered store that
should be one ordered walk per shard merged across shards, so the cost does not grow with how often the entities
changed.

#### Current state

- Built: replacing a whole version row (v4.100.0, `internal/core/node_replace_version.go`) and the as-of walk
  capability (`store.NodeAsOfWalkCapability`, `internal/core/txtime.go`); as-of reads under a budget use admitted
  owner walks (v4.107.3).
- Not found: a public door that takes a list of IDs and a pin. The two further parts this item once named (a
  lookup by depth and a report) have no description in the repository.

#### Design

- `Temporal().NodesAsOfByIDsCtx(ctx, ids, pin)`: per shard the IDs it owns in key order, one walk each, results
  merged in the caller's order, every step charged.
- Only if Sigma's restore still reads so (its state is no longer in rho); else delete.

#### Test

In Sigma first: an as-of cut over 1,000 entities with 1 and with 50 versions each; asserts equal decoded entities
on rho's native counter. In rho `TestNodesAsOfByIDsEqualsSingleReads` on badger and tiered.

#### Open points

- Whether any caller is left is the first thing to read.

### RHO-32 A page of the as-of door with a valid window does not read one row per member of a cold shard

- area: RHO
- kind: perf
- provides: PERF
- state: parked: waits for the maintainer's choice
- release: later
- owner: -
- depends: -
- blocks: -
- links: -

#### Goal

A consumer's as-of page with a `valid=` window was slow on a production-sized store; most of the time was one
point read of a row per member of a cold shard, to learn each member's validity.

#### Current state

- Measured on v4.98.4; not measured since. A cold shard keeps no relationship temporal index (it is dropped at
  open, `shardOpenCfg`), which is why each member is read.

#### Design

- Option (b), the default while the maintainer has not answered (Q-25): when a read checks a cold shard out, it loads
  the
  relationship type's validity envelope for the shard once, so members outside the window are rejected without a
  row read. About two days.
- Option (a): RHO-5's next step, which answers validity from keys on disk for every shard.

#### Test

In ai-soc first: the as-of page over the test copy with a window that keeps 1 % of a cold shard's members;
asserts decoded rows at most twice the members kept. In rho a part test at the envelope.

#### Open points

- Q-25.

### RHO-1003 A candidate door bounded by valid start, if the backfill measurement shows the need

- area: RHO
- kind: feature
- provides: PERF
- state: idea
- release: later
- owner: -
- depends: RHO-13
- blocks: -
- links: -

#### Goal

A backfill wants the rows of one key whose validity starts inside a range. If the property door returns every
row of the key and the caller filters, rows read over rows kept is large on a busy key.

#### Current state

- No door bounded by valid start exists. The property doors take a valid interval that selects by overlap.

#### Design

- Only if RHO-13 reports rows examined over rows kept above 10: a door that seeks the property index at (value,
  start) and stops at the range's end, on the same admitted walk as the property door.

#### Test

In ai-soc first: the backfill of RHO-13's busy key; asserts rows examined at most twice the rows kept. In rho
`TestStartBoundedCandidatesEqualFilteredDoor`.

#### Open points

- None.

### RHO-1013 A node's relationships of one type are read in the order of their valid start, from an index, with work that does not grow with the node

- area: RHO
- kind: feature
- provides: PERF, MEM
- state: building
- release: next
- owner: René
- depends: -
- blocks: ai-soc's rule evaluation from a changed edge
- links: branches `node-edges-by-time` and `node-edges-by-time-disk`, merged into `dev`; the consumer's own tests of
  one more edge at a long node and of a disk store against the memory store
- rho/sigma: CPU: a typed read at a node costs the rows it returns, not the node's degree. Memory: 24 B per
  adjacency entry instead of 8 B (a node of at most 64 relationships) or about 34 B (a larger one).

#### Goal

A rule is evaluated from the edge that changed: it needs that edge's neighbours in time at a node (the latest
relationship of a type before an instant, the next one after it, those in a span). The work for one more edge
must be the same at a node of 10 and of 1,000,000 relationships.

#### Current state

**1 Dec.** rho's steps 1, 4 and 5 of the disk design are built and merged into `dev`. ai-soc's steps 2, 3 and 6 are
built in the consumer: it keeps its graph on the tiered store with `AdjacencyByValidStart`, and every example set
gives the memory store's findings. Measured there: on a 12-day production-sized dataset the live heap is 376 MB on
the tiered store, 571 MB on one badger store and 1,525 MB in memory; two days of 62.5 million lines ran on one
badger store in 189 min with 2.5 GB live. Open: on the tiered store that run slowed from 4,950 to about 2,000 lines
a second within 3.5 hours and was stopped; the cause is not traced (the reference shard holds every node and every
lasting relationship). The item stays `building` until that is answered and ai-soc's production path runs on it.


Read at v4.107.24 (f88faa8f).
- The memory store keeps one set of relationship IDs per node and direction, unordered and without the type
  (`store/memory/memorystore_adjset.go`). A read by type walks the whole set and tests each ID against the type's
  set (`memorystore_rel.go` `OutgoingRelationships`, `degreeLocked`): its work is the node's degree.
- The valid-start filter of 4.107.23 (`QueryOpts.ValidStartFrom`..`To`) fetches the node's rows and filters them
  (`internal/core/adjacency_version.go`); only tiered bounds it, by whole day shards.
- Badger's disk adjacency key is (direction, node, type, other node, relationship): a seek by type, no order by time.
- ai-soc's test: one more load at a file with 10 / 100 / 1,000 loads reads 23 / 203 / 2,003 edges.

#### Design

- **The door.** `Rels().ForEachAdjacentByValidStart(ctx, node, type, incoming, starts, descending, fn)`: the node's
  live relationships of one type (the rows `Outgoing` and `Incoming` return, no version filter) whose start on the
  store's valid axis (`ValidAxis.RelStart`) lies in the closed range `starts`, in the order of (start, ID),
  ascending or descending; `fn` returning false ends the read. The latest before an instant is a descending read
  ending at it, stopped after the first row; the next after it an ascending one. A type is required. The read
  meter is `ctx`'s.
- **The bound.** The door charges one candidate per entry it visits (`ReadTally.Candidates`). It gathers 1, 2, 4,
  ... entries at a time (at most 256), so it visits fewer than twice the rows `fn` took plus two. No part of it
  walks the node's other entries.
- **The store capability.** `store.AdjacencyByValidStartCapability`; a store without it refuses the door
  (`ErrAdjacencyByValidStartUnsupported`), it never falls back to a scan of the node.
- **The memory store.** The live adjacency (`outIdx`, `inIdx`) changes from `adjSet` to an ordered adjacency
  (`adjOrder`, `store/memory/memorystore_adjorder.go`): per node and direction the entries (type, start, ID) in
  order, in chunks of at most 128, so an insert moves at most one chunk and an append in time order moves
  nothing. It replaces `adjSet` there (which stays for the
  ex-adjacency, where no read asks for an order): `adjSet` cannot serve because it holds neither the type nor
  the start. `index.sortedChunks` cannot hold it: its keys are `cmp.Ordered`, this key is a pair. A replaced row
  whose start moved is taken out and put in again. Every read by type and the degree by type read the type's
  run instead of the whole set. A store with declared segment types refuses the door (sealed rows are not in
  the adjacency).
- **Badger and tiered.** State of the disk part: `designed` (30 Nov), in "Design: the disk stores" below.

#### Design: the disk stores

Read at v4.107.25 (265cd47e); steps 1 and 4 are built on branch `node-edges-by-time-disk`, the rest is not. Why now: ai-soc's small program holds its graph in the
memory store, and a production-sized dataset (12 days, about 270 million lines) does not fit there.

**The result.**
- Badger keeps each live relationship's two legs a second time, as keys in the order of (direction, node, type,
  start, relationship), written in the batch of the row. The door seeks there. It works in both adjacency modes;
  the memory store's ordered adjacency is not reused for badger.
- Tiered keeps those keys in each shard, and in its global index one small key per (direction, node, type, day
  of the start, shard): the days on which a node has edges. A read asks the global index which days, then reads
  only those shards, in order. The sealed valid hull is not used: it cannot bound a read at one node.
- A store gets the keys at its creation (`Config.AdjacencyByValidStart`). A store written without them refuses
  the door as today; no backfill is built.
- The first step that lets the production-sized dataset run is step 3 below (one badger store). It runs with
  17 to 50 B of RAM per relationship and 8 B per node, for ever. Step 6 (tiered) is the run whose RAM per
  relationship ends with its day.

**What the code does today.**

| fact | where |
|---|---|
| The disk adjacency key is (direction, node, type, other node, relationship), 27 B, no value; written with the row in every mode | `internal/storeutil/keys.go:32-33`, `:112-131`; `store/badger/badgerstore_rel.go:135-140` |
| A disk adjacency read walks the whole write buffer (both maps) for its overlay, then one iterator with the prefix | `store/badger/badgerstore_adjacency_disk.go:79-101`, `:104-127`; `badgerstore_history.go:693-708` |
| Property, label, history and ex-adjacency keys are listed by prefix in the write buffer; adjacency keys are not | `store/badger/badgerstore_flush.go:63-101`, `badgerstore_history.go:725-744` |
| One `appendOps` call lands in one flush, and a flush is one transaction or staged and re-applied at open | `store/badger/badgerstore_flush.go:29-41`, `:343-350`; `docs/badger.md` §7 rule 1 |
| A full rebuild at open takes the rows as the truth and rewrites the adjacency keys that disagree | `store/badger/badgerstore.go:2009-2100`, `badgerstore_index_repair.go:13-31`, `:68-136` |
| Every delete of a live relationship goes through one function | `store/badger/badgerstore_rel.go:635-690` (`removeRelByInfo`) |
| A tiered store that mints at valid time places an edge between two reference nodes on the shard of its start's day, row and both legs; a late edge reopens its day | `store/tiered/valid_time_mint.go:98-124`, `tieredstore_write_rel.go:197-210`, `tieredstore_rels_by_mint.go:105-117` |
| A typed adjacency read of a reference node visits every event shard that may hold the type; a closed one is opened | `store/tiered/tieredstore_read_entity.go:675-704`, `tieredstore_rels_by_mint.go:166-209` |
| The sealed valid hull is one span of starts per shard, over every node and type | `store/badger/badgerstore_rel_valid_range.go:10-40`, `store/tiered/tieredstore_shard_counts.go:162-204` |
| The global index holds unique-key claims: written before the row, synced before any shard's rows, checked against the row by every reader | `store/tiered/owner_index.go:20-29`, `:226-242`, `:396-420`; `tieredstore_durable.go:140-150` |
| The tiered change feed pages every shard that holds rows on every pull, and opens a closed one for it | `store/tiered/tieredstore_changelog.go:323-395`, `:495-520`, `:547-559` |

**Badger.**
- **The key.** Two keyspaces, the next free tags (`0x12` outgoing, `0x13` incoming): tag, node (8), type (2),
  start (8, the order-preserving bits of `internal/storeutil/temporal_index_key.go:54`), relationship (8); 27 B,
  no value. The start is `ValidAxis.RelStart` of the current row, as the memory store's entry
  (`store/memory/memorystore_adjorder.go:287-289`). Key order is the door's order (start, ID). The existing key
  stays: it answers the reads that name no time and gives the other node without the row. The new key is an
  index of the row, as the existing one is.
- **Why not the memory store's ordered adjacency for the RAM mode.** The key is written in every mode, so one
  read serves both. The ordered adjacency in RAM would be 24 B per relationship that the disk mode exists to
  avoid.
- **The read** (`ForEachAdjacentRelByValidStart` on `badger.Store`, new file
  `store/badger/badgerstore_adjacency_by_start.go`). Gathers of 1, 2, 4, ... entries, at most 256, as the memory
  store (`store/memory/memorystore_adjacent_by_start.go:36-76`). One gather: one read transaction, one iterator
  with `Prefix` (tag, node, type), `Reverse` for a descending read, a seek to the range's end or the last entry
  taken, merged with the buffered entries of that prefix; then the rows by ID (cache, else one `Get`); then the
  transaction ends and `fn` gets the rows (`docs/badger.md` §7 rules 4, 7, 12). The gather alone is exported for
  tiered; it does not test the node, because a day shard holds edges of nodes that live elsewhere
  (`store/badger/badgerstore.go:2013-2016`). The door of a plain badger store tests the node first.
- **The write buffer.** The new keys are listed under their (tag, node, type) prefix, and that list is kept in
  key order (`putPendingLocked`, `listedPrefixEnd`). The read takes its range from the list by binary search. A
  buffered delete hides the committed entry; the newer buffer wins. Without the order a read at a node whose
  edges are all still buffered would walk them all, and the work test would be red.
- **What the meter counts.** One candidate per entry a gather takes, committed or buffered, a buffered delete
  too. The stored bytes of each row read from badger, before its decode (`ReadWork.DecodedBytes`, as
  `store.AdjacencyMeteredCapability`, `store/capabilities.go:251-263`); a cached row counts none. Not counted:
  deleted entries badger skips inside a seek (`docs/badger.md` §7 rule 12); the prefix ends that skip at the
  type's run in an ascending read. Built: in reverse badger does not test the prefix (`iterator.go:717-724`), so
  a descending gather stops at its own bounds and the skip can run on before the run's start until a live key
  (`docs/badger.md` §9 item 13). An entry whose row is gone or starts elsewhere is counted and passed over. Built: a
  buffered delete is counted as the buffer's walk reaches it, once per read (the position carries the last one
  walked), so a walk over many deletes stops at the meter's limit
  (`TestAdjacencyByValidStart_BufferedDeletesCountedAsWalked`: the same walk before the refusal at 8 and 512).

| what changes a live row | function | what keeps the index |
|---|---|---|
| create | `putRelationship` (`badgerstore_rel.go:49`), `PutRelationshipsBatch` (`badgerstore_rel_batch.go:14`, `:154-157`); import calls the first (`internal/core/import.go:891`) | two sets in the row's batch |
| create as a split write | `PutRelEntityAndOut`, `PutRelIncoming` (`badgerstore_partial.go:34`, `:121`) | refused in a store with the index: the incoming leg's door has neither the row nor its start. Built: their deletes (`deleteRelEntityAndOut`, `deleteRelIncoming`) are refused too, since the incoming delete has no row either |
| replace in place | `replaceRelationshipTagged` (`badgerstore_rel.go:318`; old and new row at `:357-384`) | start moved: two deletes and two sets in the row's batch; else nothing |
| replace with history | `replaceRelWithHistoryRouted` (`badgerstore_history_rel.go:31`, `:102-125`) | the same; a history row has no entry |
| delete, retract, delete with history, batch delete, a node's cascade, purge by type, purge by info, erasure of a live row | all through `removeRelByInfo` (`badgerstore_rel.go:635`); its callers `badgerstore_rel.go:461`, `:512`, `badgerstore_history_rel.go:195`, `badgerstore_rel_batch.go:261`, `badgerstore_node_batch.go:191`, `badgerstore_rel_retention_purge.go:118`, `badgerstore_retention_purge.go:441`, `:548`, `badgerstore_exact_erasure.go:470` | two deletes from the old row's start. Built: without a row (`badgerstore_retention_purge.go:438-441`) there is no walk, which would scan the node's runs; the entries stay, the read passes them over, and the next full rebuild at open drops them |
| erasure of keys without a row | `relationshipIndexKeysForRel` and its matcher (`badgerstore_node_batch.go:440`, `:490`) | the two keyspaces join the walk |
| history rows, version puts, truncation | `badgerstore_history_rel.go` | nothing: the door reads live rows only |
| Clear | the `DropPrefix` list (`badgerstore_changelog.go:315-325`) | both tags added; the marker stays in the meta keyspace. Built: Clear deletes the format marker with the other meta keys, so it restamps 20 (`restampFormatMarker`), and an open of a marked store below 20 raises it |
| open after an unclean close | the adjacency walk and `keyRepair` (`badgerstore.go:2009-2100`, `badgerstore_index_repair.go:68-136`); the open keeps each row's start beside `RelDeleteInfo`, only on a store with the entries, so a store without them holds 48 B a relationship as before (`TestRelDeleteInfoHoldsNoStart`) | a key whose row disagrees or is gone is deleted, a missing one written; a delta open tests the touched rows' keys by point reads. Built: the delta open also checks each entry newer than the image against its row, since an entry names a relationship whose row may be unchanged |
| open image | `touchedEntityOfKey` (`badgerstore_open_image_delta.go:108`) | the new tags name their relationship |
| flush | none | the entries are ops of the row's batch |

- **A crash between a row and its entry** cannot leave one without the other inside a flush: both are ops of one
  `appendOps` call. After an unclean close the full rebuild repairs the keys as it repairs the existing ones.
- **Built, for step 2.** `graph.Config.BadgerDir` does not carry the option: a program opens the store with
  `badger.New` and passes it as `graph.Config.Store`. The capability's bound gains, on badger, the buffered
  deletes and the entries whose row is gone.
- **A store written before the index.** `badger.Config.AdjacencyByValidStart` on a new store writes a meta marker
  and raises the store format marker (`badgerstore_format.go:90-107`), so an older binary refuses the directory.
  The marker decides from then on. The option on a store that holds relationships and no marker fails `New` with
  `ErrAdjacencyByValidStartUnsupported`. Built at open or lazily: not built, no store needs it.
- **Cost budget.** RAM per relationship 0 B (keys on disk; the entries of one flush interval in the buffer).
  Disk 2 keys of 27 B per live relationship before compression. Writes: 2 more ops per create and per delete, 4
  on a moved start. Read: one seek per gather (2,315 B allocated, `docs/badger.md` §3) and one `Get` per row not
  cached (about 3.7 KB). Measured by a benchmark on a consumer's row size before release.

**Tiered.**
- **Each shard** is a badger store with the keys above. The store-level marker is a meta entry of the reference
  shard, as `rels_by_mint` (`store/tiered/tieredstore_rels_by_mint.go:29-55`); every shard is opened with the
  option. A relationship whose legs would lie on two shards (`tieredstore_write_rel.go:219-264`) is refused in
  such a store.
- **The days of a node.** A new keyspace `W` in the global index: direction, node, type, the first instant of
  the calendar window of the edge's start (order-preserving), the first instant of the window of the shard that
  holds the edge; no value. An edge whose start no window holds (the open start of an untimed edge) is listed
  under a day before all days. It is written before the edge, by a plain set, for an edge placed on an event
  shard: in `putRelationshipLocked` before `PutRelationshipCoLocated` (`tieredstore_write_rel.go:197-210`; the
  restore and the batch door come through it, `:58-68`, `:628-631`), in the create that returns the endpoint
  hashes (`:318`), and in the two replace doors (`:361`, `tieredstore_write_history.go:63`). Built: an entry names
  the shard that holds the row: a create's is the shard it writes to, a replace's the shard its routing found the
  row on (`shardForRelReplace`), never the shard of the ID's window, which a rotation moves for an ID no window
  holds (`TestAdjacentByValidStart_MovedStartOfARowHeldAwayFromItsID`). The index is synced before every flush of
  rows after a new entry, also without `SyncWrites` (`syncOwnerIndexBeforeRows`): a row an unsynced flush wrote can
  survive a power loss, so its entry must (`TestAdjacencyByValidStart_DayEntrySyncedBeforeItsRow`). It is never deleted with an
  edge: an entry no edge backs costs the read one shard visit, and no entry is ever missing, the contract of the
  unique-key claims. `clearOwnerIndex` drops it; an entry of a dropped shard is passed over by the catalog. A
  fixed table of the entries last written (1 MiB) spares the repeat.
- **The read.** Two ordered streams, merged by (start, ID). One: the node's own shard, always read (it is open
  for a reference node: one seek); it holds the edges placed there (`Config.RefTypes`, an edge between nodes of
  one shard). Two: the day entries of (direction, node, type) from the day of the range's start, ascending, or
  from the day of its end, descending; for each entry the named shard is checked out and its gather reads the
  starts of that day inside the range. Two entries of one day on two shards (a start moved to another day, an
  untimed edge) are merged. Rows are read on the shard that holds the entry; `fn` runs after the shard is
  released.

| question | answer |
|---|---|
| Which shard first | ascending: the earliest listed day at or after the range's start; descending: the listed day that holds the range's end, else the latest before it |
| How the valid hull bounds the opens | it does not: it is per shard, not per node. A latest-before read at a node without an earlier edge would open every earlier day that holds the type. The day entries bound it per node |
| Where spans overlap | a late edge does not overlap: it is placed on its own day, which reopens for the write. An edge whose start moved, and an untimed edge (minted at the clock, `valid_time_mint.go:126-132`), lie on a shard of another day; their entry names both days and the read merges |
| How an open is charged | before the open, under the shard's lock: `checkoutBudgeted` to `ReadTally.ShardOpenIn` (`tieredstore_lifecycle.go:481-503`, `tieredstore_read_meter.go:113-115`); a closed day gets a read-only handle (`tieredstore.go:2375-2404`) |
| The latest before an instant, days back | one seek in the global index, one on the node's shard, then at most two listed days: the instant's own day when all its edges are later, and the day of the answer. Each is one shard, opened if closed, one seek, and the row. The distance in days does not enter. One more visit for each listed day whose edges were all deleted since |
| A node without an earlier edge | one seek in the global index, one on the node's shard; no shard is opened |

- **What the meter counts.** One candidate per day entry visited and per index entry a gather takes; one shard
  open per closed shard opened; decoded bytes per row read. The bound of the capability's text gains "plus one
  per day visited".
- **Built (step 4), where the code answered.** The store-level marker is the reference shard's own badger marker
  (`adjacency_by_valid_start`), no second meta entry: a store gets the option only at its creation (no reference
  shard in the catalog), and the option on an existing store made without it fails `New`
  (`ErrAdjacencyByValidStartUnsupported`). A day entry is written for each endpoint the holding shard does not hold
  (an edge by mint: both); a replace door writes the new row's entry each time instead of reading the old row's
  day, and the table spares the repeat. A start outside the years 1 to 9999 is listed under a day before or after
  every day. The day entries are read in pages of 2, 4, ... at most 256, so the latest-before read counts one
  more candidate (the next listed day, read to know the day's last shard): 4 / 4 / 4 at 1, 4 and 16 days back,
  one shard open each. A single create needs no tiered refusal: the shards refuse both halves of a split write
  before any side effect (step 1). A gather releases its shard before `fn`,
  so a read that takes many rows of one closed day opens it once per gather (1, 2, 4, ... 256 rows) unless the
  meter holds shards. `ArchiveNode` of a node with an edge on the reference shard would move it as a split write,
  which the shards refuse: it is refused before any effect; a node whose edges all lie on mint shards moves alone.
- **Cost budget.** RAM: the 1 MiB table. Disk: one key of 28 B per (direction, node, type, day, shard). Writes:
  one index transaction per new entry, as one unique-key claim costs (`owner_index.go:226-242`), and one index sync
  per shard flush after a new entry; if a run shows
  it in the profile, the entries of one flush go as one batch before the rows (`syncOwnerIndexBeforeRows`).

**What ai-soc's small program needs beyond the door.**

| call | badger, adjacency on disk | tiered, nodes on the reference shard, edges by day | bounded |
|---|---|---|---|
| `Rels().OutgoingCtx`, `IncomingCtx` by type | one seek and the type's rows, after a walk of the whole write buffer | the same on every event shard that may hold the type, closed ones opened | no. The program reads every edge through the door: the whole range gives the same rows |
| `Rels().Get` | cache, else one `Get` | routed by the ID to its day's shard; a closed day is opened read-only and charged (not traced beyond `tieredstore_read_entity.go:148-178`) | per row; a cold day costs an open |
| `Nodes().Get` | cache, else one `Get` | the reference shard | yes |
| `ByLabelAndPropertyCtx` on a unique key | the owner index: one `Get`, then the row (`internal/core/unique_owner_index.go:94-111`) | the same in the global index (`owner_index.go:313-340`) | yes |
| `ByLabelAndPropertyCtx` on a property index | RAM index, or with `PropertyIndexOnDisk` one seek and the value's buffered entries | the reference shard and each open event shard; a sealed shard without the label is left out (`tieredstore_read_label.go:304-352`, `tieredstore_routing.go:592-597`) | yes with `PropertyIndexOnDisk`; else the index is RAM per node |
| `GetOrCreateByKey` | owner index, then the row; a create writes the claim and the row | a create is one index transaction (`owner_index.go:226-242`) | yes |
| `UpdateNode` | replace with history | on the reference shard | yes |
| `UpdateRelationship` that closes a validity | replace with history; the start stays, no index op | on the edge's shard; a closed day reopens writable, 8 MiB of memtable (`tieredstore_write_history.go:63-93`, `tieredstore.go:189-213`) | per write; a cold day costs a writable open |
| `RetractRelationship` | `removeRelByInfo`: both legs and both entries deleted, the ex-adjacency written | the same on the edge's shard | as above |
| `AddRelationshipByID` | the create door | minted at its valid start and placed on that day; an untimed edge on the clock's day | yes; the host moves `Config.Clock` with its lines (`tieredstore.go:91-101`) |
| a transaction that reads its own writes | a write is in the store at once (`internal/core/tx.go:83-96`); the read overlays the buffer, the door by prefix | the same per shard; a day entry is committed to the global index at once | yes |
| `Constraints().CreateUnique` | declares the owner index | the same; the label is in `Config.RefLabels` at `New` (`tieredstore.go:63-65`) | once per label |
| `Index().CreateProperty` | once | to every shard (`shard_index_fanout.go:158`; not traced further) | once |
| `Replication().Watch` | a page of 256 by one seek, after the flush (`badgerstore_changelog.go:664-734`); its iterator sets no prefix (`:696-712`), so it merges the tables of every keyspace (`docs/badger.md` §3) | every pull flushes every open shard and pages every shard that holds rows; a closed one with nothing after the cursor is not opened (step 5) | badger: yes, with the prefix set in step 1. Tiered: yes, by the open shards and the closed ones with new records |
| `LastCommittedLSN` | not traced | flushes every open shard (`tieredstore_changelog.go:273-287`) | per call |

- **The store for the production-sized dataset: tiered**, configured as ai-soc's product configures it, plus the
  new option and the change log: every node label in `RefLabels`; `ShardWindow` one day in UTC; `MintAtValidFrom`
  and `RelsByMint` with `Clock` moved to each batch's newest valid time; `AdjacencyIndexOnDisk`,
  `LabelIndexOnDisk`, `PropertyIndexOnDisk`; `ColdAfter` and `MaxOpenColdShards` as there; `ChangeLog`;
  `AdjacencyByValidStart`; the graph's `UntimedValidStart` unbounded as today. The program's untimed edge types
  (the file tree, an account's address) go into `RefTypes`: they are read long after they are written, and on a
  day shard each such read would open a cold day.
- **What stays in RAM.**

| holder | per | bytes | bound |
|---|---|---|---|
| live ID sets and the type index (`badgerstore_memory_account.go:23-27`, `badgerstore.go:519-555`) | node, relationship of an open store | about 8 B a node and 17 B a relationship by rho's account; about 50 B a relationship for every per-relationship map of an open shard by its benchmark (`tieredstore.go:284-291`) | tiered: the relationships of the open days. Nodes and `RefTypes` edges: none, they live on the reference shard (RHO-4) |
| adjacency, label and property maps | relationship, node | about 520 B a relationship more for the adjacency maps (the same lines) | not built with the three on-disk options |
| entity caches | open store | `CacheCapacity`, `CacheBudgetBytes` | bounded |
| memtable arenas, block caches, write buffers | open store | by configuration (`docs/badger.md` §6) | bounded |
| valid stamps, history presence and stamps, belief watermarks, membership sidecars (`badgerstore.go:560-629`) | entity, built on first use | not traced which of the program's calls build one | step 2 measures it |
| the new keys and day entries | relationship | 0 B; 1 MiB for the table | bounded |
| the program's own tables (node IDs by key, a process's image, the baseline) | node | the program's | step 3 |

**Steps.** Each ends in a test shown red first. rho steps start with ai-soc's
`TestOneMoreEdgeCostsTheSameAtALongNode` run with the program's graph on that store (red: the door is refused).
Sizes are estimates.

| step | repository | what | files | test | size |
|---|---|---|---|---|---|
| 1 (built) | rho | badger keeps the keys and answers the door; the gather for tiered; the change feed's page iterator sets its prefix | `internal/storeutil/keys.go`, `wire.go`; new `store/badger/badgerstore_adjacency_by_start.go`; hunks in `badgerstore_rel.go`, `_rel_batch.go`, `_history_rel.go`, `_partial.go`, `_flush.go`, `_changelog.go`, `_node_batch.go`, `_index_repair.go`, `_open_image_delta.go`, `badgerstore.go`; `store/capabilities.go`; `docs/api.md`, `docs/badger.md`, `docs/CHANGELOG.md` | the three door tests over memory and badger with one oracle; the reopen test; the rebuild test; the feed page's iterator options carry the prefix (a hook as `propertyDiskIterOptsTestHook`) | large: about 600 lines of code, 400 of tests |
| 2 | ai-soc | the program opens one badger store from a flag; every edge read goes through the door | the program's main, its writer and rule follower | the program's findings on its medium set equal the memory run's; `MemoryAccount` and live heap at two sizes | medium |
| 3 | ai-soc | the program's own tables of nodes are bounded | its writer and rule follower | live heap on the late quarter of a 12-day slice at most 1.2 times the early quarter's, the ID sets taken out | medium |
| 4 (built) | rho | tiered: the days of a node in the global index, the ordered read over the shards | new `store/tiered/tieredstore_adjacency_by_start.go`; hunks in `owner_index.go`, `tieredstore_write_rel.go`, `tieredstore_write_history.go`, `tieredstore.go`; `docs/api.md`, `docs/CHANGELOG.md` | the door tests over tiered; the distance test; the late-edge and moved-start test; the reopen test | large: about 500 lines of code, 400 of tests |
| 5 (built) | rho | a pull of the tiered change feed leaves out a closed shard whose sealed highest LSN is at or below the cursor | `store/tiered/shard_catalog.go`, `tieredstore_shard_counts.go`, `tieredstore_changelog.go`; `replication/watch.go` (its comment) | the shard opens of one pull with 2, 8 and 32 closed shards behind the cursor: the last at most 1.2 times the first; the feed equals the unbounded merge | small: about 150 lines |
| 6 | ai-soc | the program opens the tiered store in place of the badger store (the configuration above) | the program's main and writer | the findings on the medium set equal step 2's; shard opens per 1,000 lines on the last third of a 12-day slice at most 1.2 times the first third's | small to medium |

- **The first step that lets the production-sized dataset run is step 3**, on one badger store. What it costs: the
  per-relationship maps grow by 17 to 50 B per relationship and 8 B per node and are never freed, and 12 days
  are one LSM. ESTIMATE at one edge per line: 4.6 to 13.5 GB for the relationships. Step 6 is the run in which a
  day's relationships leave RAM with its shard. The program opens one store: step 6 replaces step 2's opening.
- **What only a run shows.** Edges and nodes per line, so the ID sets' size and the disk bytes per edge. Seconds
  per line on disk. How often a read or a late write reaches a cold day, and what the read-only handle of a full
  day costs to open (measured at 50,000 rows only, `docs/badger.md` §5). Which lazily built tables the program's
  calls build. The rate of new day entries. How many deleted entries a seek skips at a node whose edges are
  taken back and written again. A 2-day slice after step 3 and after step 6 answers them before the whole
  dataset runs.

**Not built.**

| what | why |
|---|---|
| The memory store's ordered adjacency in badger's RAM mode | the key serves both modes; it would cost 24 B per relationship in RAM |
| A backfill of the keys into an existing store | the program's store is new; a store without the marker is refused, which is exact |
| The split write with by-start entries | the incoming leg's door has no row; no reference-node layout writes one |
| Retiring the existing adjacency key | it answers the reads without a time and gives the other node without the row; disk is not the constraint |
| Listing the existing adjacency keys by prefix in the write buffer | the program reads edges through the door only; the walk stays a cost of the older reads (open point below) |
| The read ordered by the shards' valid hull | it opens every earlier day for a node without an earlier edge |
| Deleting a day entry with its last edge, or with a dropped shard | a superset is correct and costs one visit; the retention purge is refused while the change log is on (`internal/core/core.go:808-813`) |
| The door on the sharded store and on a memory store with segment types | no caller; both refuse as today |
| A reopen of the program's run | the program has no restart yet; rho's own reopen tests prove the keys |

#### Test

In ai-soc first: `TestOneMoreEdgeCostsTheSameAtALongNode` (red today). In rho
`TestAdjacentByValidStart_WorkDoesNotGrowWithTheNode` (candidates of the latest-before read at a node of 10, 100
and 1,000 relationships of the type among others: the last at most 1.2 times the first; 20 / 200 / 2,000 on the
unordered set, 1 / 1 / 1 now), `TestAdjacentByValidStart_EqualsSortedFilteredAdjacency` (the door against
`Outgoing` / `Incoming` filtered and sorted, both directions and orders, after puts out of order, a moved start
and deletes) and `TestAdjOrder_EqualsSortedSlice` (the ordered adjacency against a sorted slice).

The disk stores. The three door tests of `adjacent_by_valid_start_test.go` run over memory, badger and tiered from
one table of stores, with the one oracle (the live adjacency filtered and sorted); the tiered store has day
shards, reference labels and edges by day, and closes its cold days.
- The work test stays a relation over the node: the candidates of the latest-before read at 10, 100 and 1,000
  relationships of the type, written in one transaction and read before any flush, the last at most 1.2 times the
  first. Red without the ordered list in the write buffer.
- `TestAdjacentByValidStart_Refusals` keeps its badger case for a store made without the option, and gains: the
  option on a store that holds relationships and no marker fails `New`; a split write is refused.
- `TestAdjacentByValidStart_ReopenEqualsUnbroken` (badger, tiered): half the writes, close, reopen, the other half
  (a moved start, a retraction and a delete of rows of the first half among them); the door equals the oracle and
  the answers of an unbroken run. A second case removes one entry and the open image before the reopen: the
  rebuild writes the entry again.
- `TestAdjacentByValidStart_DaysBackOpenTheSameShards` (tiered): the shard opens and the candidates of the
  latest-before read whose answer lies 1, 4 and 16 days back, every earlier day closed, the last at most 1.2 times
  the first; and of a read at a node without an earlier edge: no shard open.
- `TestAdjacentByValidStart_LateAndMovedEdges` (tiered): an edge written into a closed day, a start moved to
  another day and an untimed edge; the door equals the oracle in both orders.
- `TestChangeFeed_PullLeavesClosedShardsBehindTheCursor` (tiered): the shard opens of one pull with 2, 8 and 32
  closed shards whose records all lie at or below the cursor, the last at most 1.2 times the first; the records
  equal the merge over every shard.
A test of 1 s or more calls `testtier.Slow`.

#### State, 30 Nov

The door, the capability and the memory store are released in 4.107.25 (the maintainer's word, 30 Nov). ai-soc's
small program, unchanged, on masked BA medium (194,019 edges written; `mvpgraph -in ba-masked-medium.ocsf.zst`,
three runs each): the same report line for line; live heap after GC 569 to 570 MB on v4.107.24, 580 to 581 MB on
the branch (+2 %: the entry is 24 B, it was 8 B in a node of at most 64 relationships); reading and writing 7.8 to
8.5 s before, 7.5 to 8.8 s after, on a loaded host. ai-soc's small program calls the door (branch
`mvp-graph-structure`: its test `TestOneMoreEdgeCostsTheSameAtALongNode` is green on it). Open: badger and tiered,
designed above and not built; ai-soc's product path does not call the door yet.

Step 1 (badger) is built on rho's branch `node-edges-by-time-disk`, not released: the door tests run over memory,
badger and badger flushed with one oracle; the latest-before read counts 1 / 1 / 1 candidates at a node of 10, 100
and 1,000 relationships on each; a reopen equals an unbroken run; the rebuild, the delta open and a read-only open
pass over or repair a removed, a ghost and a moved entry.

Step 4 (tiered) is built on the same branch, not released: the door tests run over tiered with its cold days
closed, with the same oracle; the latest-before read 1, 4 and 16 days back opens 1 / 1 / 1 shards; a late edge, a
moved start, untimed edges and a reopen equal the oracle and an unbroken run. Open: steps 2, 3 and 6.

Step 5 (the change feed) is built on the same branch, not released: a shard's seal records the highest change-log LSN
it holds (`BadgerStore.ChangeLogHighLSN`, the persisted one at open raised by every LSN the shard mints, no lock and
no seek; catalog `log_lsn`), and the merge does not open a closed shard whose recorded LSN is at or below the cursor. Where the code
answered: no sealed LSN existed per shard; it is recorded with the other sealed counts and dropped with them. One pull
with 2, 8 and 32 closed days behind the cursor opened 2 / 8 / 32 shards before, 0 / 0 / 0 after, and 0 after a
reopen; the records equal the pull from the start after the cursor. A shard sealed by an earlier version has no
recorded LSN: the close of the first pull's read-only handle records it, so the later pulls open none
(`TestChangeFeed_CatalogWithoutLogLSNLearnsIt`: 8 shards on each pull before, then 0).

#### Open points

- `ForEachAdjacentEndpointOrdinal` hands out a node's adjacency in ID order. The adjacency is now in the order of
  (type, start, ID): a read of every type at a node with several types sorts its rows on each call (a node of at
  most 64 relationships was kept in ID order). Not measured on Sigma's probes; the review checks it.
- The disk adjacency reads that name no time walk the whole write buffer per read
  (`store/badger/badgerstore_adjacency_disk.go:79-101`). ai-soc's small program leaves them for the door in step
  2; ai-soc's product still pays the walk. Listing those keys by prefix is not part of this item.
- A day entry is written by one index transaction. Whether that shows in a run's profile is not known; the batch
  before the rows is the answer if it does.
- The retention purge is refused while the change log is on, so a store of ai-soc's small program cannot drop a
  day. Day entries of a dropped shard are passed over, not deleted; deleting them waits for a store that purges.

### RHO-1004 A pinned timeline stream lends the current relationship instead of copying it

- area: RHO
- kind: perf
- provides: PERF
- state: idea
- release: later
- owner: -
- depends: -
- blocks: -
- links: -

#### Goal

A consumer's benchmark of a three-hop chain at a pin allocates far more per run than without the pin, in rho's
read of the current relationship during a timeline stream: each relationship is copied for the caller.

#### Current state

- The allocation was attributed to an internal helper named `currentRel` in an earlier layout; no function of
  that name exists now, and the benchmark was not rerun on v4.107.17.

#### Design

- Rerun Sigma's benchmark with an allocation profile first. If the copy is still there: the stream lends the
  decoded relationship for the length of the callback (as the lend doors do), and copies only when the callback
  keeps it.

#### Test

Sigma's benchmark row: allocations per run at the pin within 1.1 of the unpinned run.

#### Open points

- None.

### RHO-1006 The composite, temporal and high-frequency index DDL take the caller's context and meter

- area: RHO
- kind: fix
- provides: MEM
- state: idea
- release: 5.18
- owner: -
- depends: -
- blocks: -
- links: -

#### Goal

Creating an index over existing data reads that data. The property index has a door that takes a context, so its
build is charged to the caller's read meter and can be cancelled. The composite, temporal and high-frequency index
doors have none, so Sigma's session builds its composite index on no meter, outside the one memory account.

#### Current state

- `index/api.go` has `CreatePropertyWithOptionsCtx`; `CreateComposite`, `CreateTemporal`, `CreateRelTemporal` and
  `CreateHighFrequency` take no context.
- Sigma creates the composite index of its session pages through `CreateComposite`, without a context, right
  beside a `CreatePropertyWithOptionsCtx` call that has one; its Cypher DDL calls `CreateComposite` and
  `CreateTemporal` the same way.

#### Design

- `CreateCompositeCtx`, `CreateTemporalCtx`, `CreateRelTemporalCtx` and `CreateHighFrequencyCtx`: each checks the
  context, refuses a budget it cannot count (`budgetSupported`), and charges its backfill walk to the context's
  meter before each step, as the property door does. The doors without a context call them with an unlimited
  tally; there is one build path per index kind.
- Sigma's three calls pass their context in the same round.

#### Test

First, in Sigma on ai-soc's path: a session opened over a store with existing page nodes under a meter with a
candidate limit below their number; asserts the open is refused by the meter, against an unlimited control. In rho
`TestIndexDDLChargesItsBackfill` in `internal/core`: each of the four doors over 1,000 existing entities under a
limit of 100 candidates is refused before a native iterator counter passes 100.

#### Open points

- If the consumer stops creating its page index, its Cypher DDL calls are the only callers left and the item's
  first test moves there.

### RHO-1011 A windowed probe of a past window reads only the rows that meet it, not every later row of the value

- area: RHO
- kind: perf
- provides: PERF
- state: idea
- release: next
- owner: -
- depends: -
- blocks: -
- links: -

#### Goal

A probe of a relationship property at a past valid window, with the index kept on disk, does work in proportion to
the window's rows, whatever was written after it.

#### Current state

`diskWindowMembersLocked` (`store/badger/badgerstore_member_span.go`) walks the late axis from the window start to the
end of the value's prefix with no past bound, so it visits every row that ends after the window, also those that
start after its end (the axis is ordered by end, not start). Not measured.

#### Test

A probe of day 4's window over a feed of 30 days reads at most 1.2 times the entries of the same probe after 8 days,
answers equal to the in-RAM index's.

#### Open points

- What bounds the walk at the window's end: a start bound in the key, or a stop once ends pass a bound.

### RHO-1020 What the read of a node's relationships on an old day leaves open

- area: RHO
- kind: feature
- provides: MEM, PERF
- state: parked: each point waits for a consumer's need
- release: later
- owner: -
- depends: -
- blocks: -
- links: `pkg/graph/store/tiered/tieredstore_edge_entries.go`, `pkg/graph/adjacent_ends_test.go`

#### Goal

`Rels().ForEachAdjacentEnd` names a cold day's relationships of a node in the global index the first time a read
reaches them and answers later reads without the day (released). The points it left open are each shown by a
consumer's run or closed.

#### Current state

- A mark is trusted for one open of the store: after a reopen every day is named again at its first read, one open
  of the day per node and type.
- A node with more than 64 relationships of the type on a day is marked as not named and read from its rows.
- The entries of an earlier naming of a day stay in the index, passed over by their number; nothing removes them.
- A day whose shard has a writable handle open is not named until that handle closed.
- The row read (`ForEachAdjacentByValidStart`) does not use the entries.
- A day is created when an ID is minted for it, also when the relationship then stays on the reference shard
  (`Config.ColdDayRefTypes`): such days stay empty.

#### Design

- Not designed.

#### Test

Per point, when it is taken up.

#### Open points

- None beyond the list above.

### RHO-1023 A read of a node's relationships by valid start goes on after a given relationship, so a consumer reads a large node in bounded pages

- area: RHO
- kind: feature
- provides: MEM, PERF
- state: review
- release: next
- owner: -
- depends: RHO-1013
- blocks: a consumer's walk of everything below a folder in bounded steps
- links: branch `rho-adjacent-after`; `pkg/graph/adjacent_by_valid_start_test.go`

#### Goal

A consumer walks a node's relationships of one type a fixed number at a time, its place kept in the graph. A
folder's child relationships carry no valid time: they share one start and differ only by ID.

#### Current state

- On `dev` both doors take a range of starts only: the next page of k rows is read from the node's first
  relationship again, at a cost that grows with the page's position (600 candidates for a page of 10 at the end of
  600 relationships, 15 at the start). Inside the stores the position exists: the memory store's scan and badger's
  gather go on after a (start, ID), and the tiered store pages with badger's.
- On branch `rho-adjacent-after` the doors take the place (Design) on every store: a page of 10 counts 15 candidates
  at the start and the middle of 600 relationships; it waits for review and a consumer's caller.

#### Design

- `store.ValidStartRange` takes `After *store.ValidStartPos`, the (start, ID) of the last relationship the caller
  took: the read hands out the relationships after it in its order, within the range. Nil reads as before. Both
  forms and every store carry the range already, so the field is the one way; badger's gather position is that
  type with its buffer walk beside it.
- Memory and badger seek to the position; the tiered store narrows the range of starts to the position's start, so
  the days before it are not visited, and each shard and each named day goes on after it.
- A position whose relationship is gone is a place in the order, not an entry: the read goes on after it.

#### Test

`pkg/graph/adjacent_by_valid_start_test.go`: pages through the position equal the full read (untimed, repeated
starts, both orders, both forms, every store); a page's candidates at the last third at most 1.2 times the first's;
a position deleted between pages; on tiered, paging across closed days.

#### Open points

- None.

### RHO-1024 The change feed hands out a relationship record's type, so a consumer drops a type it does not want before it fetches the relationship

- area: RHO
- kind: feature
- provides: PERF
- state: review
- release: next
- owner: -
- depends: -
- blocks: a consumer's reasoner that dispatches the feed's relationships by type without a fetch by ID
- links: branch `rho-change-type`; `pkg/graph/replication/change_type_test.go`

#### Goal

A consumer that follows the change log learns each relationship record's type from the record itself and fetches
only the relationships of types its rules name. On a production-sized example a consumer fetched every
relationship by ID only to learn its type; about half were of a type no rule names.

#### Current state

- On `dev` the free function `replication.DecodeChangeIdentity` decodes the record's row and returns kind and ID;
  the row's type token is dropped, and a caller outside the module cannot resolve a token.
- On branch `rho-change-type` the door is `g.Replication().ChangeIdentity(rec)` (Design) on every store; it waits
  for review and for the consumers' callers.

#### Design

- The method `ChangeIdentity` returns kind, ID and the type name `Rels().Type` gives; a method, because only the
  graph holds the registry that names a token. The free function `DecodeChangeIdentity` stays as it was for a
  caller without a graph (a patch must not break a consumer); both share one internal decode. The name is a
  registry read under the graph's read lock, no allocation.
- What each tag gives: `docs/api.md` (`DecodeChangeIdentity`). A delete that carries only the ID gives no type;
  nothing new is logged.
- Callers: none must change; a consumer that dispatches by type calls `g.Replication().ChangeIdentity(rec)`
  instead of fetching the relationship.

#### Test

`pkg/graph/replication/change_type_test.go`: the type of every relationship record equals `Rels().Type` on memory,
badger with buffered writes, and tiered with edges on the reference and a day shard and across them; an in-place
update and a delete; node records without a type; allocations per record with the type at most 1.2 times the
free function's decode; the sharded store's foreign-incoming records.

#### Open points

- None.
