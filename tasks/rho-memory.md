# rho-memory

what rho holds in RAM and on disk per entity, per shard and per store, and what grows with the total volume.

Items of this topic; the head of [index.md](index.md) says how to use them. Fields: [index.md](index.md#fields).
Code facts are read at origin/main f837590b (v4.107.17); paths without a prefix are under `pkg/graph/`. The files
under `tasks/evidence/` that earlier texts cite are not in the repository; no item relies on them.

### RHO-2 The share of rho's memory store in a session's live heap is measured again

- area: RHO
- kind: measure
- provides: MEM
- state: idea
- release: later
- owner: -
- depends: -
- blocks: -
- links: -

#### Goal

On a consumer's two-day run a large share of the live heap belonged to rho's in-memory graph, which then held
every event and every derived fact. Derived facts no longer go to rho, so that share is out of date; the events'
share is what remains and is not known.

#### Current state

- `store/memory` is the in-memory store. Which runs of ai-soc use it and which use the tiered store was not read.
- No measurement after the session stopped writing derived facts exists.

#### Design

- One run of the same two-day set on the current pair (ai-soc with the tiered store as it deploys), a heap profile
  at the end, and `MemoryStats` beside it: bytes held by rho per holder, and their share of the live heap.
- If the deployed path does not use the memory store at all, delete this item with that finding.

#### Test

The run is the test; its report states rho's bytes by holder and the heap total. No pass line: it decides whether a
fix item follows.

#### Open points

- Which host and dataset the run uses is the maintainer's word.

### RHO-3 `docs/architecture.md` lists everything in rho that grows with the total volume, each bounded or queued

- area: RHO
- kind: measure
- provides: MEM,STABLE
- state: designed
- release: 5.18
- owner: -
- depends: -
- blocks: -
- links: -

#### Goal

rho's standing goal is ingest at about 2 TB a day grown only by more RAM, NVMe and block storage. That holds only
if nothing costs RAM per entity, or open, recovery, Clear or compaction time per store size, without a bound. This
item is the list: every such cost named, measured, and either bounded or an item of its own.

#### Current state

- `docs/architecture.md` has no such section.
- Bounded and released: the existence maps (about 8 bytes a node, reopen about 0.25 s per million), the walks at
  open, and the reopen after a crash.
- Known and not bounded: the reference shard keeps every keyed node for ever; per-entity side structures built on
  first use (the relationship valid-time index, belief watermarks, transaction membership, history presence, the
  ID table); the hot shard's write rate (RHO-34).
- The per-entity RAM is RHO-4's; this item only lists it.

#### Design

- A section in `docs/architecture.md` with one row per cost: what grows, with what (entities, shards, store
  bytes), the measured figure, its bound or the key of its item.
- Each row's figure comes from a test or a named run, not an estimate. A row without a bound and without an item
  gets its item in the same commit.

#### Test

A docs check in `internal/docscheck`: every row of the section names either a test that exists or an item key
that is in `tasks/index.md`.

#### Open points

- Since the session's derived facts left rho, "the reference shard keeps every Derived fact" no longer grows;
  what else a session still writes there (its Session and image nodes) is to be listed from ai-soc's writer.

### RHO-4 rho's RAM per entity is capped or moved to keys on disk

- area: RHO
- kind: perf
- provides: MEM
- state: parked: paused 19 Nov, necessary work first
- release: later
- owner: -
- depends: -
- blocks: RHO-5, RHO-25
- links: -

#### Goal

rho keeps several structures in RAM with one entry per entity ever seen: sets of live IDs, history presence and
stamps, and four caches without a configured cap. That is several hundred bytes an entity on a consumer's
workload, so RAM grows with the store for ever, against the standing goal.

#### Current state

- The design exists in three steps (caps for the four caches; existence and live-ID sets as keys on disk; history
  presence and stamps as keys on disk); its text was in the evidence folder and is not in the repository.
- The first step was built in a worktree that was not committed; nothing of it is on `main` or `dev`.

#### Design

- Step 1: each of the four caches gets a byte cap from the store's cache budget and evicts.
- Step 2: existence and the live-ID sets are answered from keys in badger, RAM holding a bounded cache.
- Step 3: history presence and stamps the same way.
- After each step the per-entity figure is measured again by the item's test.

#### Test

`TestHeapPerEntityFlat` in `store/badger` (Slow tier): 100,000 and 1,000,000 entities of one label with three
properties written and read once; asserts that live heap after a forced collection differs by less than the
caches' configured caps. The first test of the item runs a consumer's path: an import of generated rows through
ai-soc's writer with `MemoryStats` read at two sizes.

#### Open points

- The step design has to be written again or recovered from the session that held it.

### RHO-5 Per-entity answers leave the Go heap: the heap is fixed and RAM is page cache

- area: RHO
- kind: design
- provides: MEM
- state: parked: waits for RHO-4
- release: later
- owner: -
- depends: RHO-4
- blocks: -
- links: -

#### Goal

The end state for rho's memory: a heap whose size does not depend on the data, the data on NVMe and block storage,
and the operating system's page cache as the only RAM that follows the data. badger stays the store.

#### Current state

- Its first step (existence answered without a per-entity map) became step 2 of RHO-4. Nothing else is designed.

#### Design

- After RHO-4: list what still allocates per entity or per shard on a read or write (RHO-3's section), and move
  each to a bounded cache over keys or mapped files.

#### Test

To be named with the design. Its shape: RHO-4's heap test at ten times the entities with the same heap.

#### Open points

- RHO-32's option (a) is a step of this item.

### RHO-6 The RAM of a writable and of an inactive shard is measured on three production-sized examples

- area: RHO
- kind: measure
- provides: MEM
- state: parked: after the small production-sized example
- release: later
- owner: -
- depends: -
- blocks: -
- links: -

#### Goal

Each open shard costs fixed memory whether it is written or not. The write arenas stay as they are (decided); what
is missing is the measurement that shows what a deployment pays per open handle and per tier.

#### Current state

- A cold shard opens with an 8 MiB memtable (`coldMemTableSize`, `store/tiered/warm_memtable.go`), about 10.4 MiB
  of heap; warm shards take `Config.WarmMemTableSize`; `MemoryStats` reports the arenas per tier.

#### Design

- On three production-sized examples (small, medium, large) through ai-soc: RSS, the time a demotion takes, and bytes
  written
  per tier, with `MemoryStats` at the start and end.

#### Test

The three runs; the report gives fixed bytes per open shard by tier.

#### Open points

- No run on the test host for this (decided); the examples run where the maintainer allows.

### RHO-8 What is never cold is bounded: rho's heap grows over days in parts no tier frees

- area: RHO
- kind: perf
- provides: MEM
- state: parked: waits for ai-soc's view of what holds the memory
- release: later
- owner: -
- depends: -
- blocks: -
- links: -

#### Goal

Over three days of a consumer's run rho's heap grew in parts that no tier frees: the reference shard, the hot and
warm shards, demoted handles still open, the degree tracker, and the per-shard entity caches of decoded rows.

#### Current state

- Not measured since `MemoryStats` exists, which reports exactly these holders per tier.

#### Design

- Read `MemoryStats` per day on a three-day run. Each holder that grows per day gets a bound (a byte cap from
  the cache budget) or is named in RHO-3's section with its item.

#### Test

In ai-soc: the three-day run asserts that the sum `MemoryStats` reports for the reference, hot and warm tiers on
day 3 is within 1.2 of day 2.

#### Open points

- Overlaps RHO-4 for the per-entity parts; this item is the per-shard parts.

### RHO-9 A clean reopen of a store takes time that does not grow with the store

- area: RHO
- kind: perf
- provides: PERF
- state: parked: waits for the maintainer's word to read profiles on the test host
- release: later
- owner: -
- depends: -
- blocks: -
- links: -

#### Goal

A consumer's restart waits for `tiered.New`. On a production-sized store that took tens of seconds, most of it in
the reference shard, and it grew between opens. A restart must cost the same at any store size.

#### Current state

- Bounded already: the existence maps' reopen and the open walks. What the remaining seconds are is not profiled.

#### Design

- A CPU profile of `tiered.New` on the production-sized store at two sizes; the parts that scale become fixes here.

#### Test

`TestCleanOpenFlatInStoreSize` in `store/tiered` (Slow tier): stores with 1 and 10 million reference nodes; asserts
open time within 1.5 of each other.

#### Open points

- None.

### RHO-10 Where the the extra storage goes: the split by layer

- area: RHO
- kind: measure
- provides: MEM
- state: parked: waits for the maintainer's word and a free test host
- release: later
- owner: -
- depends: -
- blocks: -
- links: -

#### Goal

A stored event takes several times its raw size in storage and in memory. The memory split by layer (ai-soc,
Sigma, rho) is known; the storage split is not, so nobody knows which layer to change.

#### Current state

- No figure per committed line exists; RHO-33's run produces it.

#### Design

- From RHO-33's whole run: bytes per committed line split into event rows, adjacency, property index entries,
  history versions and reference nodes, each by key prefix from badger's table statistics.

#### Test

The report of that run.

#### Open points

- Default while unanswered: no change to the layout before the numbers.

### RHO-11 ai-soc's store layout is agreed: encoding per label and the tier of each kind of node

- area: RHO
- kind: design
- provides: MEM
- state: designed
- release: later
- owner: -
- depends: RHO-10
- blocks: -
- links: -

#### Goal

How a consumer lays its data out in rho decides rho's bytes: which labels use delta encoding, on which tier the
session's own nodes live, and how large the share of instance nodes is. Only one set of settings was ever
agreed.

#### Current state

- The session now writes only its Session and image nodes to rho; the earlier question of where derived facts
  live is gone. The rest is not read against ai-soc's current writer.
- `PropertyIndexCurrentOnlyLabels` (v4.107.17) lets a label's property index skip its membership entries; ai-soc
  lists no label yet.

#### Design

- Per label of ai-soc's writer: encoding, tier, which indexes, and whether it is read only at its current
  version (then it joins `PropertyIndexCurrentOnlyLabels`).

#### Test

In ai-soc: `TestStoreLayoutMatchesTheAgreedTable` asserts the store's configuration against the table.

#### Open points

- Needs the maintainer with ai-soc and Sigma.

### RHO-1014 A consumer drops the part of the memory store's change log it has read

- area: RHO
- kind: perf
- provides: MEM
- state: review
- release: next
- owner: the coordinating session
- depends: -
- blocks: -
- links: branch `changelog-drop-read`, merged into `dev`; its caller: a consumer's rule evaluation, which follows the
  feed and drops what it has evaluated: a production-sized dataset of 12 days takes 1,588 MB instead of 2,526

#### Goal

ai-soc's small program keeps its graph in the memory store with the change log on and follows the log with
`Replication().Watch`. On a whole run of a production-sized slice, the log's records held 39 % of the live heap
after GC, all of them already read. The log's RAM follows the unread part, not the whole run.

#### Current state

- Built on branch `changelog-drop-read`; waits for ai-soc's reasoner to call the door after each evaluated batch.
- Before this item the memory log was an append-only slice (`store/memory/memorystore_changelog.go` `logChangeLocked`,
  `CommitLogScope`; `memorystore_changelog_scoped.go` `CommitScopedLog`); nothing shortens it except `Clear`.
- `ForEachChange` copies every record after the cursor, payloads included, before its first callback
  (`snapshotChangesLocked` with limit 0). `Watch` (`replication/watch.go`) pulls through `ForEachChange` from its
  cursor, so a follower that is behind by k records holds a copy of those k records for one pull: a transient
  second copy of the unread part, not of the read part. Not in this item's way; left as it is.

#### Design

- `store.ChangeLogDropCapability` beside `ChangeFeedCapability`: `DropChangesThrough(lsn)` and `ChangeLogFloor()`.
  Only the memory store implements it; badger, tiered and sharded keep their log on disk and do not, so
  `g.Replication().DropChangesThrough(ctx, lsn)` and `ChangeLogFloor()` return `ErrCapabilityNotSupported` there.
- After a drop through n: the records with LSN at or below n are gone; the dropped slots are zeroed so the slice's
  dead prefix keeps no payload alive, and the next growth of the slice leaves that prefix behind. One call does
  work in the records it drops plus a binary search. `LastCommittedLSN` and the records above n are unchanged.
- A read below the floor (`ChangeFeed`, `ForEachChange` with afterLSN below it, `Watch` from an LSN at or below it,
  `ExportSince` from a cursor below it) fails with `store.ErrChangesDropped`; a read with afterLSN equal to the floor
  is the normal feed.
- Refused before any effect: n above `LastCommittedLSN`, a cancelled context, a log that is off
  (`ErrCapabilityNotSupported`, as `Watch` and `ExportSince` refuse it), a closed store. n at or below the floor is a
  no-op.
- Readers of the log after a drop: `snapshotChangesLocked` (via `ChangeFeed`, `ForEachChange`, `Watch`) refuses
  below the floor; `ExportSince` writes its header at its first record, after `ForEachChange` took its records
  under the store's lock, so below the floor it is refused with no byte written, also when a drop runs beside it
  (`TestExportSinceDroppedBesideItWritesNothing`); full `Export`,
  `Watermark` and `RegistrySnapshot` read only `LastCommittedLSN`, unchanged; `Clear` empties the log and appends
  its marker as before and leaves the floor; `ExactErase` refuses on any store with the log on, unchanged; replica
  apply writes a replica's own store and reads no log.

#### Test

In `store/memory/memorystore_changelog_drop_test.go`: `TestDropChangesThroughKeepsTheFeedAbove`,
`TestDropChangesThroughFreesDroppedPayloads`, `TestReadBelowDroppedFloorFails`,
`TestDropChangesThroughRefusesBeforeAnyEffect`, `TestDropChangesThroughConcurrentWithWriter` (also with `-race`)
and `TestDroppedLogFollowsTheUnreadPart` (10 times the records with a consumer that follows and drops: the
records and slots the log holds at the end are at most 1.2 times those of the short run). In `pkg/graph`:
`TestReplicationDropChangesThrough` (the door, `Watch` and `ExportSince` below the floor) and
`TestReplicationDropRefusedOnShardedStore` (sharded; badger and tiered drop since RHO-1018).

#### Open points

- ai-soc's reasoner calls the door after each batch it has evaluated; that change is ai-soc's.

### RHO-1018 A consumer drops the part of a disk store's change log it has read

ai-soc's small program keeps its graph in the tiered store of day shards and follows the log with
`Replication().Watch`. On its 12-day example (1.1 million lines) the change log is 916 MB of the 2,539 MB on disk:
429 MB in the reference shard, which never closes, and 487 MB in the day shards. Every record holds its row a second
time and is read once. The store on disk follows the lines ever written, where the log's part should follow the
unread records. The owner ordered it on 1 Dec 2026 as the first of three steps on the part that never closes.

#### Current state

- Built on branch `rho-1018-drop`; waits for review and merge. `badger.Store` and `tiered.Store` implement
  `store.ChangeLogDropCapability` (`store/badger/badgerstore_changelog_drop.go`; `store/tiered/tieredstore_changelog.go`
  `DropChangesThrough`, `ChangeLogFloor`, `dropReadLog`); `sharded` refuses
  (`TestReplicationDropRefusedOnShardedStore`).
- Badger: the floor is `ChangeLogFloorKey` in meta, the first entry of the batch that deletes the records at or below
  the drop; a feed page reads it in its own transaction and refuses a start below it. The first drop of an open deletes
  from the log's start, so records a crash left below the floor go then. `Clear` keeps the floor. `LastLSNKey` and the
  allocator are untouched; `seedLogLSN` skips the max-key scan when the watermark is at or below the floor.
- Tiered: the store's floor is the reference shard's; a drop writes it there first, then deletes in every other open,
  writable shard that holds a record, and opens no closed shard. The feed's first page of the reference shard refuses a
  start below the floor. A writable day shard whose records all lie at or below the floor drops its log keyspace
  (`DropPrefix`) at its seal and seals highest LSN 0. A day sealed before the consumer passed it keeps its records until
  it next opens writable.
- ai-soc's reasoner already calls the door after each evaluated batch when the store supports it, so no change of
  the consumer is needed.
- Open: tombstones of deleted records stay until badger compacts them (the reference shard never seals); the first
  drop after an open walks the tombstones below the floor not yet compacted; a drop beside a disk feed read of more than
  one page (256 records) fails that read, an `ExportSince` too, after what it already handed out.

#### Design

- `badger.Store` and `tiered.Store` implement `ChangeLogDropCapability` with the contract RHO-1014 set: after
  `DropChangesThrough(n)` the records at or below n are gone, a feed read below the floor fails with
  `store.ErrChangesDropped`, `LastCommittedLSN` and the records above n are unchanged, n above `LastCommittedLSN`
  is refused before any effect, n at or below the floor is a no-op. `sharded` keeps refusing.
- The floor is durable: one meta key, written before any record is removed (badger: in the batch of the deletes;
  tiered: in the reference shard first). A crash between the floor and a delete leaves records below the floor
  that no read returns; the next drop removes them. A reopen reads the floor and keeps `LastCommittedLSN`.
- `badger`: the records in (floor, n] are deleted by key in one batch per call; the work of a call is the records
  it drops plus one seek.
- `tiered`: a drop deletes in the shards whose store is open (the reference shard, the archive when open, the open
  day shards) and opens no closed shard. A day shard that seals with its highest LSN at or below the floor drops
  its whole log keyspace before it seals, so a closed day holds no read record. A day sealed before the consumer
  passed it keeps its records until it next opens writable; that is counted in the test, not hidden.
- Readers of the log after a drop are RHO-1014's list, checked again for the disk stores: `ChangeFeed`,
  `ForEachChange`, `Watch`, `ExportSince` refuse below the floor; a full `Export`, `Watermark`, the allocator's
  reseed and `RecoverChangeLog` read only watermarks; a replica that starts below the floor is refused and takes
  a full export.

#### Test

- One per behaviour, on `badger` and on `tiered` with day shards: the feed above the floor equals the same run's
  without a drop; a read below the floor fails; a refusal has no effect; after a reopen the floor, the feed above
  it and `LastCommittedLSN` are the same; a day that seals after the consumer passed it holds no log key.
- The bound as a relation over scale, on a count no load moves: with a consumer that follows and drops, the
  change-log keys the store holds after 10 times the records are at most 1.2 times those of the short run.
- In ai-soc's program, after the release: the 12-day example on day shards gives the same findings, and the log's
  part of the store on disk is the unread tail instead of 916 MB.

#### Open points

- A deleted record is a tombstone until badger compacts it; how much of the 429 MB the reference shard gives back,
  and when, is measured on the 12-day example before the item closes.
- Whether a record needs its row at all for a consumer that reads the current state by ID is a second, larger
  question (the replica needs it); not this item.

### RHO-1022 A tiered store that closes leaves no read change-log record on a shard that never sealed

- area: RHO
- kind: fix
- provides: MEM, STABLE
- state: building
- release: next
- owner: the coordinating session
- depends: RHO-1018
- blocks: -
- links: branch `rho-log-drop-at-close`

#### Goal

A consumer's drop deletes the read records by key (RHO-1018); the records and their delete marks stay in the files
until badger compacts them. A day that seals after the consumer passed it drops its whole log, but the reference
shard never seals and neither do the last days of a run. Counted on ai-soc's program: the 12-day example's
reference shard keeps 13.98 MB of them, its two unsealed days 6.25 and 18.90 MB; on the one-day example the
reference shard's files are 72 or 133 MB after the same run, as a compaction during the close happened to run or not.

#### Design

- At `Close`, a writable store whose consumer has dropped through a floor removes, on the reference shard and on every
  open, writable event shard that does not seal in that close, the whole change-log keyspace when every record the
  shard holds lies at or below the floor: the door the sealing day uses (`DropChangeLogAtOrBelow`). The event shards
  go in their close loop, before each one's own close; the reference shard last, before its close.
- A shard that holds a record above the floor keeps its log: the prefix drop cannot be bounded by an LSN, and the
  feed from the floor on stays complete after a reopen. A floor of 0, a read-only store or one without a change
  log: nothing. No option.

#### Test

- `TestTieredCloseLeavesNoReadLogOnShardsThatNeverSealed`: after a consumer dropped through a floor, a close and a
  reopen, the feed from the floor gives exactly the records above it, and the reference shard and the day the
  consumer passed hold no change-log key, not even a deleted one.
- In ai-soc's program: BA medium twice and the 12-day example once give the same findings; the dead change-log bytes
  of the reference shard and the last two days, and the reference shard's file size, before and after.
