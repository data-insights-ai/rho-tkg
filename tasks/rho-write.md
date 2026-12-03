# rho-write

the write path: bytes and CPU per committed line, write rate, purges and retention, durability defects.

Items of this topic; the head of [index.md](index.md) says how to use them. Fields: [index.md](index.md#fields).
Code facts are read at origin/main f837590b (v4.107.17); paths without a prefix are under `pkg/graph/`..

### RHO-33 rho's bytes and commit cost per committed line are measured over a whole run

- area: RHO
- kind: measure
- provides: PERF
- state: designed
- release: 5.18
- owner: -
- depends: the release runs on the test host are finished
- blocks: RHO-10; a consumer's disk sizing
- links: -

#### Goal

Disk for raw events is rate times retention times bytes per line. Bytes per committed line has never been
measured to the end of a run; the only figures are a synthetic estimate and an upper bound from a run that was
stopped. The real figure sizes every installation's disk and decides how long history can be kept; the commit
cost per line says what share of a cut's time is rho's.

#### Current state

- One partial run on a 12-day production-sized dataset was stopped before its end. The number of committed lines
  was not read and the run log did not close, so neither figure per committed line exists.
- The run's driver is a consumer's script that is in no repository; ai-soc serves under a fixed memory bound and
  rows are pushed in time order.

#### Design

- One whole run (twice at most) of the same set on the released pair, to the end, with the run log closed.
- Reported: committed lines; store bytes per committed line split into events, reference and index; commit
  seconds per line from the run log's commit phase; `MemoryStats` at the end.
- The split by key kind is RHO-10's and is taken from this run's store.

#### Test

The run is the test; it is complete when the run log closes and the committed count equals the rows pushed minus
the rows the reader refused, which the report states.

#### Open points

- A run on the test host needs the maintainer's word and a free machine; release runs go first.
- The script should be in ai-soc's repository with the run's other drivers; that is ai-soc's change.

### RHO-34 A hot shard takes more than one writer's rate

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

The standing goal is ingest at about 2 TB a day (AGENTS.md). One writer through the durable commit path takes
16,000 to 38,000 facts a second in rho's own write-rate benchmark; the goal needs 46,000 a second sustained and
several times that at peaks. Today the consumers' own rate is lower than one writer's, so rho is not the limit.

#### Current state

- A hot shard is written through one serial flush path. In a consumer's profile of the writer about a quarter of
  the time is fsync; the rest is badger's memtable and value log and goroutine hand-offs.
- ai-soc has a writer-ceiling test over its durable commit path; rho's benchmark is `make bench`.
- No design exists. ai-soc's direction for scale-out is several processes, each with its own graph; a
  partitioned writer inside one process is not planned.

#### Design

- None yet. The two levers to price before any design: group commit across cuts (one fsync for several commits),
  and badger's write hand-off (batches handed to the write loop without a channel wake-up per batch).
- Nothing is built while Sigma's rate stays below one writer's.

#### Test

The consumer's writer-ceiling test is the first test: lines per second through the durable commit path, before
and after; then a part benchmark at the flush path.

#### Open points

- Whether this item is needed at all if scale-out is several processes: the maintainer's word.

### RHO-35 Raw rows older than the installation's retention are purged, so rho's disk stays flat

- area: RHO
- kind: feature
- provides: MEM,PROD
- state: building
- release: 5.13.4
- owner: -
- depends: ai-soc's retention setting and its purge job
- blocks: -
- links: -

#### Goal

rho keeps one day shard per day of valid time for ever. Nothing in ai-soc calls a purge, so the disk of an
installation grows without end. The owner's decision: one retention setting per installation, default 30 days,
taken by both Sigma's state and rho's raw rows.

#### Current state

- Built: rho's doors with the whole-day-shard drop (b4b662ec, `TestPurgeDropsAWholeDayShard`, v4.107.20) and ai-soc's
  purge job (`pkg/live/purge.go`, SOC-73, v5.13.1). Left: ai-soc's 40-day test of the bytes on disk (Test).
- rho has the purge doors: `Admin().PurgeExpiredRels(ctx, RelPurgePolicy{Types, Before})` and
  `PurgeExpiredNodes` (`admin/api.go:265,280`, `internal/core/retention_purge*.go`). They need
  `Config.AllowRetentionPurge`, set the type's retention watermark first (a read pinned below it fails closed
  with `ErrRetentionExpired`), then remove rows in chunks of 256, resumable. On a read-only store they return
  `tiered.ErrReadOnly`.
- On the tiered store the relationship purge drops whole a rotated day shard behind the line that holds only the
  named types' relationships (`DropRelShardsBefore`, `store/tiered/rel_retention_purge.go`; tests in
  `rel_shard_drop_test.go`); a kill between catalog save and directory removal is finished at the next open
  (catalog `dropped`). Other shards are purged by rows.
- ai-soc sets `AllowRetentionPurge` and has a retention setting; it calls no purge.
- Event relationships are written once, so their version chains are one version long; the bytes to free are the
  day shards themselves.

#### Design

- ai-soc runs one purge job between cuts with the line `now - retention`: for each event type it calls
  `PurgeExpiredRels`, for each event label `PurgeExpiredNodes`. Sigma's state drops behind the same line in the
  same step, so no session reads a row rho has purged.
- In rho the tiered purge drops a day shard whole when its ID span ends before the line and it holds no row of
  a type or label outside the purge: the watermark first, then the catalog entry removed and saved, then the
  directory deleted; a crash between the two is finished at the next open. Other shards are purged by rows as
  today.
- Reference nodes are not purged by age.
- The job charges its opens and its rows to a meter of its own and takes a bounded number of shards per run.

#### Test

First, in ai-soc: a store with 40 days of test rows under a retention of 30 days; after the job the store's
bytes on disk are within 1.1 of a store fed only the last 30 days, a read pinned below the line returns
`ErrRetentionExpired`, and the session's answers inside the window equal the answers before the purge. In rho:
`TestPurgeDropsAWholeDayShard` in `store/tiered` with a kill between catalog save and directory removal and a
reopen, and the purge refused with `ErrReadOnly` on a read-only store.

#### Open points

- Dropping a shard whole is the stated aim; the condition "holds no other type or label" is this rewrite's
  proposal and needs the design review.
- The bytes freed per day are not measured (RHO-33 gives bytes per line).

### RHO-36 The flush pass over every open writable shard has a bounded cost

- area: RHO
- kind: measure
- provides: PERF
- state: idea
- release: 5.20
- owner: -
- depends: -
- blocks: -
- links: -

#### Goal

The tiered store commits the reference shard last, so a kill cannot leave a cut's record without its rows. For
that, every reference flush that carries rows first runs a flush pass over each open writable shard. Nothing
bounds what that costs as the number of open shards grows.

#### Current state

- The order is released (v4.107.9). No test measures the pass against the number of open shards.

#### Design

- A cost test: reference flushes with rows at 2, 8 and 32 open writable shards of which one has pending rows.
  The pass must skip a shard with nothing pending at the cost of a check, not of a badger flush.
- If it does not, the pass keeps a set of shards with pending rows and visits only those.

#### Test

`TestReferenceFlushCostFlatInOpenShards` in `store/tiered`: the three sizes above; asserts badger flush calls equal
to the shards with pending rows plus one, by a counter at the flush hook.

#### Open points

- None.

### RHO-37 badger's Clear invalidates every cached relationship column

- area: RHO
- kind: fix
- provides: CORRECT
- state: parked: not on ai-soc's path, not reproduced
- release: later
- owner: -
- depends: -
- blocks: -
- links: -

#### Goal

After `Clear` a store is empty. A column snapshot of a relationship type built before the Clear must not be served
as fresh afterwards, or a read returns rows of the cleared store.

#### Current state

- `Store.Clear` (`store/badger/badgerstore.go:2798`) advances `nodeEpoch`, `relEpoch`, the shared epochs and the
  history epochs and drops the document columns. It does not advance `relEpochCoarse` and does not drop
  `relColumns`; the memory store's Clear does drop `relColumns` (`store/memory/memorystore.go:377`).
- Whether a stale column can actually be read was not reproduced.

#### Design

- Clear advances `relEpochCoarse` and every relationship-type stripe and sets `relColumns` to nil, as the memory
  store does.

#### Test

`TestClearInvalidatesRelColumns` in `store/badger`: build a relationship type's column, Clear, write one
relationship of the type, read the column; asserts exactly the new relationship.

#### Open points

- ai-soc does not call Clear in production.

### RHO-1017 What the change feed's and the gate's fixes left open on the tiered store

- area: RHO
- kind: fix
- provides: CORRECT
- state: parked: each point waits for a failing run or a consumer's request
- release: later
- owner: -
- depends: -
- blocks: -
- links: `TestChangeFeedRandom`, `TestChangeFeedClassTable`, `TestTieredSoakBesideMovers`

#### Goal

The points the change feed's fix (records with their rows, no scope) and the gate's fix (a wait for a shard's pins
never stops a holder of a pin) left open are each shown by a run or closed.

#### Current state

- Closed: `TestChangeFeedRandom`'s red runs on the tiered store. The first (seed 8, the case ended after 6.7 s of
  about 45 s, `tasks/evidence/RHO-1015/step5-random-four-green.txt`; its message was not kept) ran on the tree that
  had just taken the writable upgrade's gap in; a later red of 4.107.27 under load (seed 1) gave the message: the
  follower's pull, "store already closed". The upgrade closed a read-only handle that a fold over the open shards
  had pinned after the upgrade's gate closed; fixed, `TestColdUpgradeClosesNoPinnedHandle`. That the first red was
  the same one fits everything kept and cannot be proven without its message. README says where to look.
- `Clear` waits for a shard's pins under the shard's lock without a bound; it sets no gate.
- A write to a moving shard waits for the copy: 300 committed transactions on a day whose shard moves all the time
  take about 57 s, 50 to 54 ms without the mover, before and after the gate's fix
  (`go test -tags measure -run TestMeasureCommitsBesideMover ./pkg/graph/`).
- Readers that hold a shard's pins without a gap keep a move out until its bound; the idle tick tries again. Under
  load made in the test process (2 cores, spinning goroutines, writers fsyncing), 20 moves beside a reader with no gap
  took 174 s, several refusals each; none was refused for ever.
- The gate of 4.107.27, on a loaded host, was red in `TestTieredDeletedHistoryReadBesideMover/two_days` (a move refused
  after its 2 s bound, which the test counted as a failure) and `TestTieredSoakBesideMovers/seed=2` (a transaction
  waited 5 s behind moves slowed by fsync); the stack showed the mover in an fsync and everything else waiting on it,
  not a deadlock. The tiered hang tests' watchdog (`pwWatch`) now counts instead of timing a step: an actor that is
  not a mover fails when more mover calls return since its last finished step than its allowance (20, a write that
  waits for each day it touches), a mover when it is refused (`tiered.ErrShardPinned`, tried again) more than 20 times
  in a row, and any single call that runs 60 s; once the actors stop, each moved day must move on its first call (a
  pin left behind). A rollback trims the history of each entity it created on every day written since the
  transaction began (`GraphTx.Rollback`, `ScopeCreatedSince`), so the soak's transactions are allowed operations ×
  entities an operation creates × days + operations = 10 × 1 × 6 + 10 = 70 calls; with 20 a seed went red at 21.
  `TestPinWaitWatchdog` shows each rule on stand-in actors. Green runs at load 6 to 7 on 32 cores: transactions at
  most 12 and 10 of 70, every other actor at most 6 of 20; longest call 2.2 s. Open: the counts and the 60 s are
  estimates until a loaded run logs its margins (logged per run); a move that became slower is not these tests'
  claim and needs its own item.
- The class table runs its events before or after a unit. Columns where a background actor runs during the unit
  (the mover, the store's own tick, a handle closed in between, a standalone writer, a history reader) are written
  and not run (local evidence of RHO-1015).
- A sharded or tiered store written by v4.107.25 keeps the released defects in its old log: a replica from LSN 0
  fails in those records. A replica of such a store starts from an export.
- The Slow tests of `pkg/graph` take about 330 s, mostly the change feed's random run and class table and the tiered
  hang tests. The gate skips them; they run after the tag, in the race run and the tag's CI.

#### Design

- Not designed. The first point needs the red run's message before anything else.

#### Test

- The red run of the first point, kept with its message; then the case as a test.

### RHO-38 A catalog rollback restores only what its own operation changed

- area: RHO
- kind: fix
- provides: CORRECT
- state: parked: waits for a failing test or a consumer's request
- release: later
- owner: -
- depends: -
- blocks: -
- links: -

#### Goal

When a shard-catalog operation fails, it puts back a snapshot of the catalog taken at its start. If another lock
holder changed or added an entry in between, the rollback overwrites the change and drops the addition.

#### Current state

- `ShardCatalog.restoreShards(snapshot)` (`store/tiered/shard_catalog.go:447`) replaces the entries with the
  snapshot. Whether two holders can interleave there was not traced.

#### Design

- The rollback undoes the entries its operation touched (by name), not the whole list; or the operation holds
  the catalog lock from snapshot to rollback, if the trace shows that is already so, and then this item is
  deleted.

#### Test

`TestCatalogRollbackKeepsOthersChanges` in `store/tiered`: operation A snapshots, operation B adds a shard and
commits, A fails and rolls back; asserts B's shard is in the catalog.

#### Open points

- None.

### RHO-39 A second `WaitApplied` on a failed asynchronous token returns the failure

- area: RHO
- kind: fix
- provides: CORRECT
- state: parked: no consumer uses asynchronous sessions
- release: later
- owner: -
- depends: -
- blocks: -
- links: -

#### Goal

`WaitApplied(token)` returns the apply error of an asynchronous submit. The failure record is removed by the first
call, so a second call for the same token returns nil: the caller is told a rejected write succeeded.

#### Current state

- `IngestOps.WaitApplied` (`internal/core/ingest.go:691`); its comment states the behaviour ("pruned on read: a
  second WaitApplied for the same token returns nil"). ai-soc submits synchronously.

#### Design

- The failure record stays until the token is below the lane's pruning horizon (a bounded number of tokens), not
  until its first read; the cap on retained failures stays.

#### Test

`TestWaitAppliedTwiceReturnsTheFailureTwice` in `internal/core`: an asynchronous submit that violates a unique
constraint; asserts the same error from two calls.

#### Open points

- None.

### RHO-40 A node property that is an append-only list is appended without rewriting the list

- area: RHO
- kind: feature
- provides: PERF
- state: parked: needs ai-soc's specification and the maintainer's word
- release: later
- owner: -
- depends: -
- blocks: -
- links: -

#### Goal

Appending one element to a list property through `Nodes().Update` writes the whole list twice (the new version and
the history row). A caller that only ever appends pays bytes and CPU in proportion to the list on every append.

#### Current state

- No append door exists. Estimated at 5 to 8 days.

#### Design

- None until ai-soc states what it needs (which lists, how they are read, whether history per append is
  required). Direction: a list stored as a header and segments, an append writing one segment.

#### Test

To be named with the specification; first in ai-soc on the list it names.

#### Open points

- Whether any caller still appends lists since the session's state left rho.

### RHO-41 The transaction-time seek index's cost on the write path is shown by a profile or left

- area: RHO
- kind: perf
- provides: PERF
- state: parked: waits for a write-path profile of ai-soc's that shows it
- release: later
- owner: -
- depends: -
- blocks: -
- links: -

#### Goal

Since v4.107.3 every history append also writes a seek index for as-of reads: 52 bytes per indexed history row and
51 per entity proof on disk, and on rho's 512-byte in-memory append fixture an append went from 2.0 to 7.9 µs per
node and from 2.5 to 6.3 µs per relationship (CHANGELOG 4.107.3). On a consumer's write path that may or may not
be visible.

#### Current state

- The index is built on every badger history append. No profile of ai-soc's writer names it.

#### Design

- From a CPU profile of the consumer's writer-ceiling test: the share of the seek index's writes. Under 5 % of
  the writer's CPU: delete this item. Above: the index entry is written with the history row in one encode, or
  built lazily for entities that are read as of a pin.

#### Test

The profile; then a part benchmark of the history append.

#### Open points

- None.

### RHO-42 The value-log threshold for large values on the tiered store is measured on a current run

- area: RHO
- kind: measure
- provides: PERF
- state: designed
- release: later
- owner: -
- depends: -
- blocks: -
- links: -

#### Goal

A threshold of 32 KiB was expected to take 64 KiB page values out of badger's compaction, which was a large part
of the extra CPU in one consumer profile, at the price of an uncompressed value log. The values in question were
Sigma's derived pages.

#### Current state

- The threshold is configurable (released in v4.104.0). The measurement never ran.
- Sigma's session no longer writes its derived rows to rho as pages; whether any value near 64 KiB is still
  written on ai-soc's path was not read.

#### Design

- From a current ai-soc run: the histogram of value sizes written to rho. No value above 32 KiB: delete this
  item. Otherwise the two-day profile with the threshold at 32 KiB against the default.

#### Test

The run's report: compaction CPU seconds and store bytes at both settings.

#### Open points

- None.

### RHO-43 Compaction settings per tier follow a measured write amplification

- area: RHO
- kind: measure
- provides: PERF
- state: parked: waits for a quiet machine and an ai-soc run on the tiered store
- release: later
- owner: -
- depends: -
- blocks: -
- links: -

#### Goal

How many bytes badger's compaction rewrites per byte flushed depends on `BaseLevelSize`, `BaseTableSize` and
`MemTableSize`. They are the same for every tier; a hot shard written in cut-sized bursts and a warm shard that is
rarely written want different values. Nobody has measured the amplification.

#### Current state

- No per-tier setting for the level sizes; `WarmMemTableSize` exists for the memtable.

#### Design

- Measure compaction input bytes over flushed bytes per shard on an ai-soc run of two days; then choose the three
  values per tier and measure again.

#### Test

The run's report before and after; store bytes and commit seconds per line must not rise.

#### Open points

- None.

### RHO-44 Sigma's page purge reaches rho's purge by ID on ai-soc's path

- area: RHO
- kind: feature
- provides: MEM
- state: parked: Sigma's page purge finds only pages an earlier version wrote; it waits for Sigma units of its own to purge
- release: later
- owner: -
- depends: Sigma's purge of its dead units
- blocks: -
- links: -

#### Goal

`Nodes().PurgeByIDsCtx` was built so Sigma can remove the nodes of pages it no longer reads. By the system's rule
it counts as done only when ai-soc's production path calls it.

#### Current state

- `PurgeByIDsCtx(ctx, ids)` (`nodes/api.go:1480`, `internal/core/retention_purge.go:286`) removes up to 256 IDs a
  call with their history, metered before any shard open.
- Sigma calls it from one place, its page purge. Since Sigma's derived rows left rho that purge finds only pages
  an earlier version wrote; it needs units of its own to purge before the call does work again.

#### Design

- No rho change. The item ends when Sigma's purge of its dead units runs on ai-soc's path, or is deleted if Sigma
  stops writing units to rho altogether.

#### Test

Sigma's test that a reopened session leaves no dead unit in its namespace, run through ai-soc's graph manager.

#### Open points

- None.

### RHO-45 Whether a backfill with valid times before 2026-01-01 is accepted

- area: RHO
- kind: decision
- provides: PROD
- state: parked: default stands (refused)
- release: later
- owner: -
- depends: -
- blocks: -
- links: -

#### Goal

rho's IDs carry the valid start in their time part, which begins on 2026-01-01. A consumer that loads older
events gets every such row refused. It is a product question: does an installation need history from before
2026?

#### Current state

- `ErrValidFromOutsideIDRange` (`store/valid_time_mint.go:13`): "ValidFrom outside the ID time range 2026-01-01
  to 2034-12-02 cannot be minted".

#### Design

- Default while the maintainer has not answered (Q-25): stays refused. Accepting older times means a second ID layout
  or an
  earlier epoch, which is a major version's change.

#### Test

None; a decision.

#### Open points

- Q-25.

### RHO-1005 A purge by ID that reaches an edge on another shard charges that open and can be resumed

- area: RHO
- kind: fix
- provides: CORRECT,MEM
- state: parked: waits for a caller whose purged nodes have such edges
- release: later
- owner: -
- depends: -
- blocks: -
- links: -

#### Goal

On the tiered store, purging a node by ID also removes its edges. When an edge's other end is on another shard,
that shard is opened after the purge without being charged, and if the purge stops between the two shards the
edge's other half stays for good: a rerun skips the node because it is already gone.

#### Current state

- `Store.PurgeNodesByIDs(ids, opens)` (`store/tiered/retention_purge.go:143`). The nodes Sigma purges carry no
  edges, so the case is not reached today.

#### Design

- The purge lists the other shards from the node's adjacency before it removes anything, charges their opens
  with the first, and records the pending edge halves durably in the node's shard so a rerun finishes them.

#### Test

`TestPurgeByIDsFinishesACrossShardEdgeAfterAStop` in `store/tiered`: a node with an edge to a node on another day
shard; the purge is stopped after the first shard and run again; asserts no adjacency entry of the edge is left on
either shard, and that a shard-open limit of 1 refuses the purge before it removes anything.

#### Open points

- None.

### RHO-1030 A commit on a store whose feed reads flush does not wait for the store's writes

- area: RHO
- kind: perf
- provides: PERF
- state: review
- release: next
- owner: the coordinating session
- depends: -
- blocks: -
- links: branch `rho-1030`; `TestWriterTimeDoesNotFollowCommitCount`, `TestFeedHoldsEveryRecordUpToCommittedLSN`;
  RHO-36

#### Goal

A single writer on the tiered store spends its time writing, not waiting at each commit. Before, about a fifth of
the writer's time on a consumer's ingest went to four waits at the commit, all of them one full-store flush.

#### What was found

Runtime traces of a consumer's single writer (one transaction per reader part), split by who ended each wait:

- badger's write goroutine writing the flush (`request.Wait`, 6.6 % of the writer's time);
- the global index's `msync` before every row flush (`syncOwnerIndexBeforeRows`, 6.0 %);
- the shard's own 100 ms flush loop holding `flushMu`, doing the same flush (5.9 %);
- `readTs` waits: a WriteBatch waiting for its own commit, and reads waiting for the flush loop's commits (5.0 %).

The commit flushed so that the unit's records were in the feed on return, but every tiered and sharded feed read
(`ForEachChange`, `ChangeFeed`, `LastCommittedLSN`, `DropChangesThrough`) flushes before it reads.

#### What was built

- `store.MintedLSNCapability` is `MintedLSN()`: the highest LSN minted, without a flush (tiered, sharded).
  `store.FeedFlushCapability` stays as it was and has no caller in rho now; it goes at the next minor release.
- `Core.flushUnitLocked` returns that head for such a store and does not flush; plain badger and memory flush as
  before; `DurableCommit` still flushes durably after the commit.
- Promise: every feed read after a unit holds its records up to its `CommittedLSN`. A process kill can lose a
  committed unit of the last ~100 ms (the default async window, `docs/persistence.md`).
- Tests: `TestWriterTimeDoesNotFollowCommitCount` (20,000 edges in transactions of 100 take at most 1.2 times
  those of 10,000, with a follower pulling; before 1.93 times, after 1.02), `TestFeedHoldsEveryRecordUpToCommittedLSN`.

#### Open steps

- M1, reads without the `readTs` wait: `GetNode`, `GatherAdjacentByValidStart`, the by-start day read and
  `UniqueOwner` open a badger transaction, which waits for every commit in flight (badger `txn.go:78-95`); in the
  traces 2.3 to 2.6 % of the writer's time, and more once the flushes run in the background (2.9 % in a synthetic
  run without commit flushes). They can read pending, flushing, then the view a flush installs after its commit, as
  the as-of index does (`badgerstore_asof_index_snap.go`); the global index needs its own view.
- S2, the global index's sync: a non-durable store with the by-start adjacency syncs the index before every row
  flush (`owner_index.go:623`), so no row is on disk without its day entry after a power loss. badger's `Sync`
  covers only the active memtable WAL (`db.go:705-710`): entries written before an index memtable switch can
  still be lost while their rows stay, and nothing detects it; the by-start read then misses those rows. Proposal:
  sync only before a durable flush; the index stamps a batch sequence, each row flush the sequence it needs, and a
  writable open refuses (or rebuilds from that shard's rows) a shard that needs more than the index holds.

### RHO-1012 A caller sets the clock new IDs are minted at

- area: RHO
- kind: feature
- provides: CORRECT
- state: review
- release: next
- owner: -
- depends: -
- blocks: a consumer's test that needs a day's edge IDs in one mark bucket without waiting on the wall clock
- links: branch idclock

#### Goal

A minted node or relationship ID carries the wall-clock microsecond of its mint. A consumer's test that needs the
IDs a simulated day writes to fall in one time bucket can only wait on the wall clock today.

#### Design

- `Config.IDClock func() time.Time`; nil is the wall clock, unchanged. It drives every ID slot (interactive pair and
  ingest lanes); transaction time is not touched.
- Per slot the minter keeps the last time and step: a time at or below the last reuses it with the next step, and a
  full step moves one microsecond on, so IDs stay unique and rising without waiting on the clock.

#### Test

`TestIDClockMintsAtCallersTime` (`pkg/graph/id_clock_test.go`): 3,001 nodes and 3,000 relationships under a fixed
clock mint at that instant, each relationship ID above the one before.

### RHO-1029 rho reads its clock from the CPU's counter on Linux as on Apple Silicon

- area: RHO
- kind: perf
- provides: PERF
- state: review
- release: next
- owner: the coordinating session
- depends: rho-mclock v0.3.0 (its Linux fast path and `Wall`), released; `go.mod` requires it
- blocks: -
- links: RHO-1012 (the clock new IDs are minted at); branch `rho-1029`; rho-mclock branch `linux-fast-path`

#### Goal

On a Linux host whose kernel clock source is HPET, one `time.Now` costs 2,079 ns and one `time.Since` 1,071 ns,
where a host on the TSC clock source pays 38 and 21 ns (same CPU and board, measured 3 Dec 2026 with a scratch
probe, 2 million calls each). rho paid this on every mutation: `Core.now` (`pkg/graph/internal/core/context.go`)
called `time.Now`, and ID minting reads rho-mclock, whose fast path existed only on darwin/arm64 and fell back to
`time.Since` elsewhere. On a writer of 8,000 edges a second this was about 7 % of the writer thread (25.5 s of clock
reads in 355 s, CPU profile: 21.1 s under `Core.now`, 2.9 s under ID minting, the rest Badger's cache). One RDTSC
read on the same host costs 6.8 ns.

Two parts, in owner order:

1. **rho-mclock: a fast path on linux/amd64.** It reads the TSC (`LFENCE; RDTSC`) when the CPU reports an invariant
   TSC (CPUID `0x80000007` EDX bit 8). The rate is measured once per process at the first clock against the
   kernel's monotonic clock, to 10 ppm or for at most 250 ms; above 100 ppm, and with `MCLOCK_FALLBACK=1` (a
   virtual machine may emulate the counter or change it on migration), the fallback stays. New: `Wall`, a counter
   clock that re-reads the system clock at an interval the caller gives. linux/arm64 is not built: it waits for an
   ARM host to run it on.
2. **rho: `Core.now` takes its instant from `mclock.Wall`** (re-read every second, `wallClockEvery`) instead of
   `time.Now`, keeping its monotonic floor: a step back of the system clock is absorbed by the floor, a step forward
   is followed at the next re-reading. ID minting gets the fast path from the rho-mclock version alone
   (rho-snowflake calls `mclock.New`).

Not part of this item: the host's own clock source, and the clock reads of the Go runtime and of Badger.

#### Test

In rho-mclock: the fast path's reading stays within one millisecond of the system clock over 3 s, never steps back
with 32 goroutines or when one thread reads on every core in turn, the forced fallback gives `time.Since`'s
readings, and `Wall` follows a step of its reference at the next re-reading. In rho:
`TestTxStampsRiseWithTheSystemClock` (`internal/core/txtime_test.go`): under the default clock the instants of
consecutive mutations rise and lie within the system clock's reads around them; the floor across a repeated or
stepped clock stays with `TestTxTimeMonotonicWhenClockRepeats`. A pin a caller takes from the system clock passes
although the commit clock may read up to a millisecond behind it, and no later write is stamped at or below it
(`TestAPinFromTheSystemClockIsNotTooNew`). As a relation, not a count:
the clock's share of a writer's CPU profile on an HPET host is at most a tenth of today's (to be measured there).

#### Open points

- On darwin/arm64 the monotonic `mclock.Clock` that mints IDs runs on the counter's nominal rate and is not
  corrected against the system clock, so it drifts by the counter's rate error times the process's uptime. On
  linux/amd64 it follows the kernel's monotonic clock within ε·1 s + w/2 for any uptime (rho-mclock 0.3.0).
