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

### RHO-1033 A row on disk without its day entry is detected, and the global index syncs only for a durable flush

- area: RHO
- kind: fix
- provides: CORRECT, PERF
- state: idea
- release: later
- owner: -
- depends: -
- blocks: -
- links: found in the analysis of RHO-1030

#### Goal

A non-durable store with the by-start adjacency syncs the global index before every row flush
(`store/tiered/owner_index.go`, `syncOwnerIndexBeforeRows`), so no row is on disk without its day entry after a
power loss. badger's `Sync` covers only the active memtable's WAL (`db.go:705-710`): entries written before an
index memtable switch can still be lost while their rows stay, nothing detects it, and the by-start read then
misses those rows. Proposal: sync only before a durable flush; the index stamps a batch sequence, each row flush
the sequence it needs, and a writable open refuses, or rebuilds from that shard's rows, a shard that needs more
than the index holds.

### RHO-1034 The counter clock on darwin/arm64 is corrected, and linux/arm64 reads the counter

- area: RHO
- kind: perf
- provides: CORRECT, PERF
- state: parked: waits for a host of each kind to run it on
- release: later
- owner: -
- depends: the code changes in `github.com/bds421/rho-mclock`
- blocks: -
- links: RHO-1029 (released in 4.107.31: the commit clock and ID minting read the counter on linux/amd64)

#### Goal

On darwin/arm64 the monotonic `mclock.Clock` that mints IDs runs on the counter's nominal rate and is not corrected
against the system clock, so it drifts by the counter's rate error times the process's uptime; `Wall` reads the
system clock there. On linux/amd64 both follow the kernel's clocks (rho-mclock 0.3.0). The same correction on
darwin/arm64, and the counter path on linux/arm64, each built and run on a host of its kind.

### RHO-1038 Two open points of the change log in memory

- area: RHO
- kind: fix
- provides: CORRECT
- state: idea
- release: later
- owner: -
- depends: -
- blocks: -
- links: RHO-1035 (released in 4.107.33: `ChangeLogInMemory`)

#### Goal

1. Records whose write fails at a shard's close are lost while the process lives: the store's floor rises over
   them and a resume below it is refused (`ErrChangesDropped`), but they are not kept for a retry, because every
   tiered close path detaches the handle whatever its error.
2. Not proven, from the review: the reference shard's first log-bearing flush of an open could land between the
   clean close's clear of the store marker and the reference shard's close; `markLogInMemory` would then write the
   marker again (it checks only `ref.Closing()`, `store/tiered/tieredstore_changelog_mem.go:20-23`), and the next
   open would refuse a cursor although nothing was lost.

### RHO-1043 Several write transactions open at once

- area: RHO
- kind: design
- provides: SPEED
- state: design
- release: next
- owner: -
- depends: -
- blocks: -
- links: RHO-1037 (the entity-lock stripes and the type cache, released in 4.107.37), RHO-34

#### Goal

One transaction or batch is open at a time (`txMu`, `internal/core/core.go`, taken at `BeginTx`, released at the
commit or the rollback). A consumer that does all its work inside transactions runs on one thread, whatever the
store could take: plain writes reach several times its rate on one shard, and transactions that touch different
nodes and relationships have nothing to wait for in the data. The design names what the lock protects today (the
rollback's snapshot, the pending events, the open transaction's start, a batch) and what each needs when several
transactions are open: an undo of the transaction's own entities, a rule for two transactions that meet on one
entity, the order of the change log, the registries.

#### Test

First, before any mechanism: two goroutines, each with its own transactions on its own nodes, reach more than one
goroutine's rate (today 0.9 to 1.0 times). The design states the bar.

### RHO-1048 Writers on different nodes do not wait for one lock of the store

- area: RHO
- kind: design
- provides: SPEED
- state: designed
- release: next
- owner: -
- depends: -
- blocks: RHO-1043
- links: RHO-1044 (fewer takes of the same lock), RHO-1037 (the entity-lock stripes above the store), RHO-1043;
  branch `rho-1048` (this design and `TestMeasureWritersOnOneStore`, red); the prototype's runs and its patch are in
  `tasks/evidence/RHO-1048/` (local)

#### Result of the design pass

The store's index lock (`idxMu`, `store/badger/badgerstore.go:547`) is where plain writers queue, and it is not what
bounds them. Measured on the tree with RHO-1044 and RHO-1037, badger v4.9.2, `TestMeasureWritersOnOneStore`
(`go test -tags measure`, stores on a tmpfs, eight writers against one, two runs back to back with the test host's
load at 8 to 30), and a throwaway prototype in which a plain create takes the lock shared:

| shape | today | prototype | what bounds it then |
|---|---|---|---|
| each writer on a day of its own, edges | 4.4 times | 4.2 to 4.7 | nothing shared but the reference shard's reads |
| each writer on a day of its own, a new node before every second edge | 1.4 | 2.8 to 2.9 | flushes, the key locks |
| all writers on one day, edges | 1.05 to 1.2 | 1.0 to 1.2 | one flush at a time on the day's shard |
| all writers on one day, a new node before every second edge | 1.2 to 1.3 | 1.3 to 1.4 | the same |
| one writer beside four readers at a node by type and start | 9,300 to 10,600 edges/s | 45,000 to 58,000 | - |

The released tree with badger v4.9.6 and the same two lock changes gives the same picture: a day per writer 3.8 to
4.1 and 1.3 to 1.5 today, 2.7 to 2.8 with nodes in the prototype; one day 0.9 to 1.4 before and 1.2 to 1.5 after.

1. **One day.** A shard commits one flush at a time (`flushMu`, `badgerstore_flush.go:321`), and badger writes a
   store's log and memtable in one goroutine (`doWrites`, `db.go:915`, and `writeToLSM`, `db.go:797`, of badger
   v4.9.2). A flush costs 9 to 12 µs per edge (17 to 25 with a node before every second edge), counted in the flush;
   the CPU profile splits it into 6.8 µs in badger's write goroutine and 2.9 µs in the flush itself. One writer needs
   13 to 15 µs per edge beside it, so more writers on one shard cannot pass about 1.5 times one writer whatever the
   index lock does: with the lock shared, eight writers wait at `flushMu` (52 % of all lock wait) and at the write
   buffer's lock (38 %), and the rate does not move. The bar of four times on one day is not this item's; see
   "Not in this item".
2. **A day per writer.** Each day shard flushes by itself, so edges already add up. Nodes go to the reference shard:
   there the index lock is the first wall (83 to 86 % of all lock wait), then the ID set's lock, then the lock of the
   tiered store's pending owner-index entries; lifting the three takes creates of nodes from 1.4 to 2.8 to 2.9 times.
3. **Readers.** A read at a node by type and start holds the index lock shared for each page
   (`badgerstore_adjacency_by_start.go:172`, `:213`), every create holds it alone: four such readers take one writer
   from 76,000 edges a second down to 9,300 to 10,600, and a read takes 0.45 to 0.51 ms. With creates sharing the
   lock: 45,000 to 58,000 edges a second and 0.13 to 0.19 ms a read. This is the larger gain of step 1.

Counted per create on today's tree (a counter in the lock, one run): an edge takes the day shard's lock once alone
and the reference shard's once shared, and holds it alone 3.6 to 3.8 µs (4.7 to 5.5 µs beside seven other writers);
with a node before every second edge 1.5 takes alone and 2.0 shared per edge, 4.7 to 5.2 µs alone (7.1 to 7.3).

#### Inventory

What `idxMu` guards, by field of `Store` (`store/badger/badgerstore.go`, the line in brackets). Writers "alone" hold
`idxMu.Lock`; readers hold `idxMu.RLock`. The lock is taken alone at 108 places and shared at 167. "Create" is
`putNode` (`badgerstore_node.go:22`) and `putRelationship` (`badgerstore_rel.go:41`).

| field | what | unit | written by | read under the shared lock by | what a create does to it |
|---|---|---|---|---|---|
| `nodeIDs` [548], `relIDs` [555] | live IDs, gap-coded blocks | the store, one ascending order | create, batch create, delete, cascade, purge, erasure, partial relationship doors, open, `Clear` | 60 and 37 functions: every existence test (`liveNodeRevLocked`, `RelEndHashes`, `HasNodeID`), the scans (`AllNodes`, `AllRelIDs`, `NodesAsOf`), the open image | adds one ID |
| `nodeRevs` [554], `relRevs` [556] | row revisions, 16,384 stripes | a stripe of the ID | every row write and delete (`bumpNodeRevLocked`, `bumpRelRevLocked`) | the prefetch doors, `NodeIntegrityHash`, `liveNodeRevLocked` | bumps one stripe |
| `nodeHashes` [549], `nodeHashDoor` [551] | cache of node hashes | a node | filled under the shared lock with `hashMu` [552]; dropped by every node row write | `NodeIntegrityHash`, `RelEndHashes` | drops the new node's entry |
| `nodeCache`, `relCache` [750, 751] | rows, dirty until flushed | an entity (own locks per part) | every row write; a flush marks clean | every point read, without `idxMu` on a hit | puts the row |
| `labelIdx` [557], `labelOrder` [588], `lazyLabelSets` [563] | label members in memory | a label | node create, label doors, delete | label scans, columns | adds, only without `LabelIndexOnDisk` |
| `typeIdx` [587], `typeOrder` [589] | type members in memory | a type | relationship create and delete | type scans, degrees | adds, only without `AdjacencyIndexOnDisk` |
| `outIdx`, `inIdx` [590, 591] | adjacency in memory | a node | relationship create, delete, partial doors | adjacency reads, degrees | adds, only without `AdjacencyIndexOnDisk` |
| `relValidIdx` [592] | valid stamps of relationships | a relationship; nil until a traversal at an instant builds it | create, replace, delete | `ForEachAdjacentRelAt`, `ForEachAdjacentEndpointAt` | sets one entry once built |
| `labelTxMembers`, `relTypeTxMembers` [599, 601], `relPropTx`, `nodePropTx` [608, 609] | former members by transaction time | a label, a type, an index; nil until a pinned scan builds them | every row write once built | the membership reads | records the row once built |
| `nodeBeliefWatermark`, `relBeliefWatermark` [618, 620] | newest transaction time per ID | an entity; nil until first asked | every row write once built | `NodeBeliefWatermark`, `RelBeliefWatermark` | sets one entry once built |
| `propertyIndexes` [959], `relPropertyIndexes` [991], `compositeIndexes` [996] and their on-disk lists `propDiskDefs` [963], `relDiskDefs` [975], `compositeDiskDefs` [998], `nodeMemberDisk`, `nodeCurrentOnly`, `propDiskInexact` | index definitions; values in memory unless on disk | a (label or type, property key) | create and drop of an index alone; value maps by every row write | lookups, range scans, listings | reads the definitions; adds a value in memory, or marks a definition that is being built |
| `temporalIndexes` [1001], `relTypeTemporalIndexes` [1006], `hfIndexes` [1065], `vectorIndexes` [1068] | envelopes and vectors in memory | a label or type | every row write of that label or type; create and drop of the index | the prunes, the searches | extends one entry when the label or type has an index |
| `propertyStats` [858], `relPropertyStats` [870] | sketches per property key | a (label or type, key) | every row write unless `DisablePlannerStats` | the statistics reads | folds the row's values in |
| `labelCounts`, `typeCounts`, `propertyKeyCounts` [834 to 840], `nodeCount`, `relCount` [756, 757], the epochs [681, 713] | counters | atomic | every row write | the counts; a flush writes `nodeCount` and `relCount` with the rows | adds one |
| `pending`, `pendingByPrefix`, `pendingBytes`, `pendingLog`, `flushing`, `relHull` [788 to 810, 1167] | the write buffer and the buffered log records | the store; under their own lock `wbMu` [787] | every write appends; a flush swaps | overlay readers (`lookupPending`, `walkPendingPrefixes`, `bufferedAdjByStart`) | appends its ops and its record |
| `logSeq` [1166], the tiered store's allocator | the next log position | atomic, one order per store | minted under `wbMu` with the record | followers | mints one |

`idxMu` adds two things no field shows: one writer of an entity at a time (the duplicate check and the write are
one hold), and no writer in flight while a flush or an open image takes its snapshot (`flushIndexLocked`,
`badgerstore_flush.go:337`; `writeOpenImage` and `checkpointOpenImage`, `badgerstore_open_image.go:243`, `:268`).

Not takers: badger's compaction and value-log collection; the tiered store, which reaches the lock only through
the shard's doors (`RelEndHashes`, `HasNodeID`, `GatherAdjacentByValidStart`, the put doors); a tier move, which
closes and reopens the shard (the final flush, then `loadIndexes` alone, `badgerstore.go:1669`).

With adjacency, labels and property indexes on disk, no planner statistics and no sidecar built, as a consumer's
writer has it, a create writes only the first four rows and the last three: structures that each have a unit
smaller than the store or a lock of their own. Every other row is written by a create only in a configuration that
keeps that index in memory.

#### Order

- **The change log** needs no order between writers of different entities. It needs, per shard: the position is
  minted and the record buffered in one hold that a flush's snapshot of that shard cannot split, and the record lies
  in the same snapshot as its ops. The tiered store's committed position relies on exactly this
  (`tiered/tieredstore_changelog.go:266-288`: it reads the highest minted position, then flushes every shard; every
  position at or below it was buffered on some shard before). Across shards the allocator's atomic add is the order.
  A flush sorts its records by position (`badgerstore_flush.go:464`), so the buffer's own order carries nothing.
  Two records of one entity keep their order because a create is alone on its ID and every later write of the
  entity takes the lock alone.
- **The write buffer** needs: an entity's row, index keys and record enter one flush together; the counters a flush
  writes match the rows in it; a row put into the cache as dirty has its op in the buffer before a flush can mark it
  clean, else a read after an eviction finds a live ID without a row (`errLiveRowMissing`,
  `badgerstore_row_missing.go:47`). All three are "no create in flight at a flush's snapshot", not an order between creates.
- **Committed-view reads** (`viewCommitted`, the as-of view replaced with `commitGen` in one hold of `wbMu`,
  `badgerstore_flush.go:532-536`) depend on the flush alone and are untouched.
- **By-start rows** are ops of the create's own batch (`adjByStartOps`); a reader takes the buffered entries, then
  one read transaction (`gatherAdjacentByStartLocked`). It relies on: an entry it sees has a readable row. A create
  puts the row into the cache and the ID into the set before its ops enter the buffer; that order stays. A read that
  overlaps a create sees the edge or not, as it would a moment earlier or later.
- **Day entries and owner claims** of the tiered store are made pending before the row's ops and written before any
  shard's rows (`writeDayEntries`, `tiered/tieredstore_adjacency_by_start.go:296`; `syncOwnerIndexBeforeRows`,
  `tiered/owner_index.go:687`): an order per relationship, kept by the create's own sequence.
- **Integrity hashes** are per node: read under the entity locks of both ends, cached under `hashMu`, dropped by a
  write of that node.
- **What interleaving breaks, and the test that catches it:** two creates of one ID both passing the duplicate
  check (test 4); a flush between a create's cache put and its ops (test 5); two adds tearing the ID set or a
  revision stripe (tests 2 and 3 under `-race`); an open image holding an ID whose row its flush did not hold
  (test 8); a reader finding an index key before its row (test 3).

#### Steps

Each step is built, reviewed and released alone. Rates are eight writers against one, from the prototype, on the
busy test host; the steps' own tests restate them on a quiet one. A single writer keeps at least 0.97 times
today's rate in every step (the prototype's pairs: 0.90 to 1.13, the host's noise; the step's test shows it).

| step | what changes | a day per writer: edges 2 / 4 / 8 | a day per writer: with nodes 2 / 4 / 8 | one day, 8 | memory per open shard | risk |
|---|---|---|---|---|---|---|
| today | - | 1.6 / 2.7 / 4.4 | 1.2 / 1.4 / 1.4 | 1.05 to 1.2; 1.2 to 1.3 with nodes | - | - |
| 1 | a plain create holds `idxMu` shared (store) | 1.65 / 2.85 / 4.2 to 4.65 | 1.5 to 1.6 / 2.0 to 2.1 / 2.2 | 1.1 to 1.2; 1.3 with nodes | 2.1 KB | the 167 shared takes: which need creates excluded |
| 2 | the pending owner-index entries under a plain lock (tiered store) | 1.6 to 1.9 / 3.0 to 3.4 / 4.3 to 5.2 | 1.5 to 1.6 / 2.3 to 2.5 / 2.8 to 2.9 | 1.0 to 1.2; 1.3 to 1.4 with nodes | 0 | low |

1. **A plain create holds the lock shared.** `putNode` and `putRelationship` take `idxMu.RLock`, a create gate
   shared and the lock stripe of the new ID (256 plain locks by a hash of the ID), when the create writes nothing
   of the inventory but the ID set, the revisions, the hash cache, the row cache, the buffer and the counters:
   adjacency, labels and property indexes on disk; no planner statistics; no temporal, high-frequency, vector or
   composite index on the label or type; no property index being built; no sidecar built. The test runs under the
   shared lock, and each of its inputs changes only under the lock alone, so it holds for the create. Any other
   create takes the lock alone as today. The order inside the create stays: duplicate check, row into the cache,
   ID into the set, revision, ops and record, counters.
   - `revTable.bump` and `get` become atomic (`badgerstore_revtable.go:63`, `:52`); the hash drop takes `hashMu`.
   - `index.IDSet` gets a plain lock of its own and walks in parts, so a long walk holds it for a part only
     (`internal/index/id_set.go`). A read-write lock there reached 1.9 to 2.0 where the plain one reached 2.2.
   - After the step at most 7 % of all lock wait is at the index locks in every shape (today 57 to 86 %, but 1 to
     2 % for edges on a day per writer).
   - A flush's snapshot (`flushIndexLocked`) and both open images take the create gate alone. The review's class
     table has the 167 shared takes as rows and the six things a create writes as columns; a take that needs two
     of them to agree takes the gate alone too.
   - The store counts creates by mode (shared, alone) in its memory account, so a consumer's test can require
     that none of its creates takes the lock alone.
   - Files: `badgerstore_node.go`, `badgerstore_rel.go`, `badgerstore_shard_lock.go`, `badgerstore_revtable.go`,
     `badgerstore_flush.go`, `badgerstore_open_image.go`, `badgerstore_memory_account.go`, `internal/index/id_set.go`.
   - Memory: the gate 24 B, the stripes 2,048 B, two ID-set locks 16 B, two counters 16 B: 2.1 KB per open shard,
     19 KB for a reference shard and eight day shards.
   - Needed for a consumer's plain creates by several writers and for its readers beside them.
2. **The tiered store's pending owner-index entries under a plain lock** (`ownerPending.mu`,
   `tiered/owner_index.go:131`): claims and day entries are put there by every node create by key and every first
   edge of a node on a day, and read by every lookup by key. With the read-write lock 21 % and 15 % of all lock
   wait was there after step 1. Needed for a consumer whose writers create nodes by key.

Only for more than a consumer's planned path: creates that feed an index kept in memory or a built sidecar stay
alone until that structure gets a lock of its unit (a label, a type, a node); updates, deletes and batches stay alone.

**Not in this item: one shard takes one flush at a time.** After both steps this bounds every shape with more
than one writer on a shard. What the pass measured for the maintainer's decision (an item of its own):
- A flush is serial twice: `flushMu` around preparation, commit and the cache marks, and badger's one write
  goroutine. Letting the next flush prepare while badger writes would lower 9.7 µs per edge to badger's 6.8 (from
  the profile, not built).
- Inside badger (a patched copy, thrown away): the memtable filled by eight goroutines lowers the flush from 9.5
  to 7 µs per edge and raises the rate by a fifth to a third; committing the entries in key order gives a tenth or
  less. Both need a fork of the dependency.
- An edge is six entries (the row, the type key, two adjacency keys, two by-start keys) and its log record.
- Several shards add up (a day per writer: 4.4 times). More than one badger store per day inside one
  tiered store is the only lever found that scales with the writers; it costs memory per open shard and a read at
  a node over the day's shards.

**What a consumer does.** Plain doors run beside an open transaction (`internal/core/core.go:357-365`); only
transactions wait for each other (`txMu`, taken in `BeginTx`, `internal/core/tx.go:178`). A writer that stays inside transactions gains
nothing on the write side from this item while `txMu` stays (RHO-1043); its creates stop blocking readers all the
same. The planned path, edges and nodes through the plain doors by several writers, gains: a day per writer, 4.4
times for edges today and 2.8 to 2.9 times with nodes after steps 1 and 2; all writers on one day, at most about
1.5 times until the flush item; a reader beside them, five times the writer's rate and three times its own. The consumer asserts in its own test that its creates run shared.

#### Tests

1. `TestMeasureWritersOnOneStore` (`pkg/graph/tiered_store_lock_writers_measure_test.go`, `-tags measure`, by
   hand; red on this branch): eight plain writers against one, a day per writer and one day, edges alone and a
   new node before every second edge. Bars: a day per writer at least 3.5 times for edges and 2.5 with nodes;
   in all four shapes at most a fifth of all lock wait at the stores' index locks. The one-day rates are printed.
   Step 1 turns the lock shares green, step 2 the rate with nodes.
2. Differential, in the short run: K writers apply a seeded set of node and edge creates in random interleavings,
   one writer applies the same set; equal are the rows by ID, the counts per label and type, the change log as a
   set with every position once and no gap, the by-start and adjacency reads per node and type, the node hashes;
   and again after a flush and a reopen. On a badger store and on a tiered store.
3. The same writers under `-race` beside: by-start readers, point reads of every ID a create returned (never
   absent, never a live ID without a row), a follower that sees no gap up to the committed position, a writer
   that replaces and deletes older entities, the flush loop and a periodic open image.
4. Two creates of one ID at once: one wins, the other gets `ErrNodeExists` or `ErrRelExists`, the store holds one.
5. A flush started while a create sits between its cache put and its ops (a test hook there) waits for the
   create; after it and an eviction the row reads back.
6. A store with an index in memory or a built sidecar takes the lock alone for its creates (counted through the
   lock's test hook), and test 2 passes on it.
7. Lock takes per edge create on the consumer's configuration, counted: none alone, the same for the first and
   the last edge. `TestEdgeCreateShardLockTakes` (`pkg/graph/tiered_edge_create_locks_test.go`) expects the row's
   one take alone on the day shard today and is the one short test the prototype turned red; step 1 changes it.
8. A periodic open image beside creates, then a read-only open: the same IDs and counts as the row scan.

#### Ruled out

- One store per writer, or lanes of stores: measured by a consumer and dropped (reads across stores, 44.5 MB per
  open store).
- `idxMu` in stripes by ID: every reader of whole-store state would take all stripes, and the ID sets and the
  write buffer would need their own locks all the same; creates do not conflict with each other anywhere else.
- A read-write lock on the ID set or on the pending owner-index entries: measured slower than a plain lock under
  writers (1.9 to 2.0 against 2.2; 2.2 against 2.7 to 3.0). The cause, a writer parked whenever a reader is
  inside where a plain lock spins, is a hypothesis.
- Splitting `wbMu` or per-writer op buffers now: with the lock shared the rate on one day did not move; the flush
  bounds the shard first. It belongs to the flush item.
- Flushing the day shards side by side from a reference flush (`flushRowShardsBeforeReference`): built in the
  prototype, no gain (3.0 and 2.9 against 3.1 and 2.7, on the busier host).
- A patched badger: a fork for a fifth to a third.
- A lock-free rewrite of the store's indexes: the measured walls after step 2 are flushes, not index structures.

### RHO-1050 A transaction beside plain writes to the same nodes loses an update and can fail its rollback

- area: RHO
- kind: bug
- provides: CORRECT
- state: idea
- release: next
- owner: -
- depends: RHO-1048 (built after its design, the owner's word of 4 Dec)
- blocks: plain writers beside transactions on one graph (RHO-1048's consumer path)
- links: RHO-1043, RHO-1048

#### Goal

A `GraphTx` that runs while other goroutines make plain (non-transaction) updates, deletes or relationship creates
on the same nodes leaves a store that no serial order of the same operations gives: a plain node update made
during the transaction is gone after it, a rollback returns "node not found" or "relationship not found", and a
relationship can carry an end hash that matches no stored version of that end. It is there before the lock
changes of 4.107.37 and after them, on the memory store and on the tiered store. Not traced; the hypothesis is
the rollback's snapshot restoring a node over a plain write made after the snapshot. The item traces it and
either orders plain writes against an open transaction's entities or documents and enforces the limit.

#### Test

Random interleavings of plain writes and transactions (committed and rolled back) by four writers on shared nodes,
each run compared with a serial run of the same operations in a valid order: nodes and properties, relationships
with both end keys, adjacency in both directions, by-start reads, the integrity chains, each end hash matched to a
stored node version. Red today: 2 of 6 seeds differ on each store, with failed rollbacks.

### RHO-1051 One graph is written through several write streams, under one allowance for write buffers

- area: RHO
- kind: feature
- provides: PERF, MEM
- state: review
- release: next
- owner: the coordinating session
- depends: -
- blocks: a consumer's workers writing one graph side by side
- links: branch `streams-l1`; `pkg/graph/streams_test.go`, `pkg/graph/streams_writers_test.go`,
  `pkg/graph/streams_buffers_test.go`; RHO-1048 (the lock inside one store, which this item goes around)

#### Goal

K writers of one consumer write one graph at K times one writer's rate, or as near as their shared nodes allow,
without a second copy of any fact and without memory that grows with K beyond one allowance. rho/sigma: write
rate (eight writers 3.5 to 4.5 times one), memory (the write buffers under one allowance, the caches split).

#### Built

- `tiered.Config.Streams`: N stores below a router with no shard of its own; `store.WithStream` names a create's
  stream; the stream mints on node field 31 - i. Every door is in the class table of `streams_test.go`: routed,
  folded, sent to all, refused by name (`store.ErrStreamsRefused`), or a marker.
- A shared node's legs: a 4-byte meta entry at the node's own stream per node another stream points at, written
  before the relationship; at most 65,536 of them cached.
- `store.WriteBuffers`: taken before every writable badger open, given back at its close, refusal by name.
  `MemTableSize` from 1 MB with a `ValueThreshold`.
- One entity cache budget per store: each stream's shards take the N-th part of the rows and of the bytes.
- The index-options read without the index lock (a table published at every declaration; this package's tests
  check it at every release of the lock).

#### Measured, and what it leaves open

A stream is a whole store: settled it holds four open parts (reference, owner index, two days), each with its own
write buffers, node hash cache (up to 65,536 hashes), revision tables and badger handle, and per stream two create
lock tables and a day entry table. On a consumer's production-sized day at sixteen writers the settled heap is 1.9
times one store's with 2 MB memtables, and at the peak badger's table-builder pools hold one or two 4 MB buffers
per open part. Memory therefore still follows the stream count; the allowance bounds the write buffers only.
Open: every such structure shared between the streams or sized from one budget; one owner index for all streams;
a cap on the pooled table-builder buffers of a process; streams opened when a writer first names them.

#### Open, each refused by name today

- Reopen: the stream count in the store's meta, another count refused; the crash order of a leg mark and its row.
- Transactions, batches over several streams and the change log on a store with streams.
- Folds that need a merge by value: ordered walks, column reads, vector search, the planner's sketches, history
  compaction. Streaming walks (`ForEachNodeID` and its kin) visit stream after stream, not in the order of the IDs.
- A relationship create still takes its two ends' entity stripes alone, so writers that meet at one node wait for
  each other there; holding them shared needs the class table of every taker of an end stripe.

#### Tests

1. `TestStreams_WritersLeaveTheGraphOfOneStore` (slow tier): four writers on four and on two streams leave the
   graph one store holds, read back by key, by ID and from both ends of every edge.
2. `TestStreams_EightWritersWriteThreeTimesOneStore` (slow tier): eight writers on eight streams against one
   writer on one store, bar 3; the rate of eight writers on one store is printed beside it.
3. `TestStreams_OneAllowanceBoundsTheWriteBuffers`, `TestStreams_CachesHoldWhatOneStoreHolds`,
   `TestWriteBuffersAreTakenBeforeTheOpenAndGivenBackAtClose`,
   `TestWriteBufferBytesIsTheArenaBadgerAllocates`, `TestValidateMemTableSize`.
4. `TestIndexOptionsAnswerWhileTheIndexLockIsHeld`.
5. `TestStreams_EveryDoorAnswersAsItsColumn`, `TestStreams_RefusedBeyondTheDoors`,
   `TestStreams_LegStubSurvivesClose`, `TestStreams_OneGraphReadsAcrossStreams`.

### RHO-1052 No writer waits for the disk: one flush tick for the whole store

- area: RHO
- kind: perf
- provides: PERF, STABLE
- state: building
- release: next
- owner: the coordinating session
- depends: -
- blocks: RHO-1053, RHO-1054
- links: branch `parallel-rho`; RHO-1033 (the key-index sync it keeps), RHO-1048, RHO-1051

#### Goal

A consumer's run on a real disk takes 10 s or 67 s for the same input: the drive answers in under a millisecond or
in 10 to 120 ms, and rho puts that on the writers. Measured at sixteen writers on a slow stretch: writers 14.5 %
working, 38.6 % behind a flush that waits in a sync, 31.7 % in the sync themselves. Where the syncs come from: the
key index synced before every flush of every part 76 % (`store/tiered/owner_index.go`, `syncOwnerIndexBeforeRows`),
new tables 15 %, the ID lease in the writer 5.5 % (`store/tiered/valid_time_mint.go`, `saveVTLease`), registry
files 3.5 %. A writer whose buffer reaches half a badger transaction flushes it itself, sync included
(`store/badger/badgerstore_flush.go`, `flushIfNeeded`); with 2 MB write buffers that is every 157 kB. A new
relationship type saves the registry files with their syncs under the registry lock every writer takes.
Decision: the key-index sync stays, once per tick.

#### Design

- One tick per store (`store/tiered/tieredstore_tick.go`): every flush interval, or when a part's buffer reaches its
  bound, it takes the reference part's snapshot, then every other writable part's; then it saves the registries a
  writer changed, writes the key index's pending entries and syncs it once; then the parts write their rows side
  by side, the reference part last. A row buffered before a reference row is in the same tick.
- A writer never flushes (`badger.Config.FlushKick`): at the bound it wakes the tick and goes on; it waits only when
  its buffer reaches three quarters of a badger transaction, until the tick takes the buffer, and then gets the
  tick's error if the buffer is still full.
- The ID lease is a key-index entry (`'L'` and the window start), written and synced with the tick before any row
  that carries an ID of it; an open reads it there first.
- `SaveRegistries` and `SavePropertyKeyRegistry` keep the names for the next tick, which saves them before any row.

#### Test

1. `TestFlushTick_WritersGoOnWhileTheKeyIndexSyncs`: a tick held inside its sync, writers keep writing up to the
   buffer's bound; the key index is synced once per tick.
2. `TestFlushTick_LeaseInTheKeyIndexSurvivesReopen`: IDs minted before and after a reopen are distinct.
3. The consumer's write rig, one store, real disk, a midnight and a midday cut at 1 and 16 writers: sync calls do
   not grow with the writers; no writer sample is inside a sync.

### RHO-1053 One store takes several writers

- area: RHO
- kind: perf
- provides: PERF
- state: designed
- release: next
- owner: the coordinating session
- depends: RHO-1052
- blocks: RHO-1054
- links: RHO-1048 (steps 1 and 2 are built here, as designed there), RHO-1037, RHO-1050

#### Goal

Sixteen writers on one store reach 1.3 to 1.7 times one writer; 69 to 76 % of their time is at the index lock of
the reference part. The design is RHO-1048's steps 1 and 2 and three takes found since:
- a create holds the part's index lock shared (RHO-1048 step 1);
- the key index's pending entries under a plain lock (RHO-1048 step 2);
- a label or type that exists is looked up without the registry lock (`internal/core/registry_rollback.go`,
  `getOrCreateLabelPersisted` takes it on every keyed create);
- the core's read lock is taken per writer stripe (`internal/core/locks.go`);
- more than 256 unique-value stripes (`internal/core/unique_constraints.go`).

#### Test

The consumer's write rig on one store in RAM, 1, 4, 8 and 16 writers, four cuts: the share of writer time at the
index locks at most 5 %, 16 writers at least 2.2 times one; RHO-1048's tests 2 to 5 and 7.

### RHO-1054 A day is written in several parts

- area: RHO
- kind: feature
- provides: PERF, MEM
- state: designed
- release: next
- owner: the coordinating session
- depends: RHO-1053
- blocks: the removal of the write streams of RHO-1051
- links: RHO-1048 "Not in this item" (one flush at a time per part), RHO-1051

#### Goal

One part takes one flush at a time and badger writes it in one goroutine: one badger store takes about 100,000
edges a second whatever its writers, four take 600,000. A day is therefore written in several parts inside one
store, with nothing else doubled: the write streams of RHO-1051 doubled every structure per stream (sixteen streams
held 59 open badger stores against 4 and 1.4 to 1.8 times the settled heap).

#### Design

- A writer names itself (`store.WithWriter`); the store maps writers to parts, about one part per three or four
  writers, one part by default; a part opens at its first write.
- A relationship's ID carries its part; the day entry of a node already names its shard
  (`store/tiered/tieredstore_adjacency_by_start.go`), so a node's read on a day opens only the parts that hold it.
- One of each, shared by all parts: the reference part and the key index, the write-buffer allowance
  (`store/write_buffers.go`), one pool of table builders, the caches, the registries, the lock tables, the tick.
- Lasting relationships (the consumer's seat firsts, sightings and pairs) stay in the reference part, so a reader
  of them reads one place.

#### Test

A probe of K parts on made-up data: settled heap flat over the parts. The consumer's write rig on four cuts, RAM and
real disk: at 8 writers at least 0.85 of the rate of 8 separate processes measured the same day; heap and RSS at
16 writers at most 1.1 times those at 4.

### RHO-1055 An edge keeps no key that repeats a by-start key

- area: RHO
- kind: perf
- provides: PERF, MEM
- state: idea
- release: later
- owner: -
- depends: -
- blocks: -
- links: RHO-1048 (an edge is six keys)

#### Goal

An edge is written as six keys: its row, its type key, two adjacency keys and two by-start keys. With adjacency on
disk and by start, the two adjacency keys say what the by-start keys say. Dropping them takes a third of an edge's
keys out of every flush and compaction (3.5 kB written per edge for 0.9 kB stored). The item checks which reads
still use the adjacency keys and what a read by start costs in their place.
