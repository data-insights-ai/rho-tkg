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

### RHO-1015 Every change writes its change record with its row, so a reader of the feed arrives at the same graph

- area: RHO
- kind: fix
- provides: CORRECT
- state: built on the branch `rho-1015-records-with-rows`; review next
- release: next (a patch, the maintainer's word)
- owner: the coordinating session
- depends: -
- blocks: a consumer of the change feed (`Replication().Watch`, `ApplyChanges`, `ExportSince`)
- links: the design's report, its class table and the prototype's diff in `tasks/evidence/RHO-1015/design/` (local)

#### Goal

The change feed is the graph's own account of its changes. The promise:

- Every row change writes its record in the same batch as the row, with an LSN drawn when the row is written.
- A reader that has applied the records up to any LSN equals the primary's store at that LSN, also inside an open
  transaction or batch. No read of the feed waits for a transaction or a batch to end.
- A rolled-back transaction is in the feed: its changes, then the changes that undo them (the maintainer's
  decision: hiding them was a defect).

#### Current state

- Built on the branch: every door writes its record with its row; the core opens no scope; the sharded pull reads
  its bound before the flush; the tiered owner-index marker writes no record. The deprecated names keep the release
  a patch (`go run ./scripts/release kind` prints `patch`).
- Tests green, one run each: `TestChangeFeedClassTable` (106 cells; 49 red on the base), `TestChangeFeedRandom` on
  the four stores, `TestChangeFeedReaderInsideOpenTransaction` and `TestChangeFeedDeltaExport`.
- Stores both ways against v4.107.25 (badger, sharded, tiered; evidence, local): a store this version writes opens
  under v4.107.25 and under this version, equal, written on. A badger store v4.107.25 wrote does too. A sharded or
  tiered store v4.107.25 wrote fails a replica from LSN 0 under both versions, in its own old records (shard order,
  and on tiered the owner-index record under v4.107.25); this version skips that record and writes on.
- Not done: the cost comparison against v4.107.25 (the maintainer dropped it from this item).
- The released defects this removes: CHANGELOG, Unreleased, RHO-1015.

#### Design

- One mechanism on memory, badger, tiered and sharded: the door that writes the row writes the record, as a
  standalone write does today. The core opens no scope in `BeginTx`, `Commit`, `Rollback` or `Batch.Execute`; both
  scope mechanisms are deleted, with the core's scope wrappers. Their exported names (`store.TxChangeLogScope`,
  `store.ScopedTxChangeLog`, the `store.Scoped*Capability` interfaces, the stores' scope methods and `*Scoped` doors,
  `ChangeLog.TxScope`) stay as deprecated names until the next major: one file per package, `deprecated_scope.go`,
  no scope state behind them.
- A transaction's mutations take the shared graph lock on every store. `Commit` and a batch's end flush when the
  log is on and the unit wrote, so a committed transaction is in the feed when `Commit` returns.
- With the log on, a rollback keeps the token registries append-only, as a batch and an import already do.
- A record lies on the shard that holds its row and gets its LSN from the store's one allocator at the mutation:
  one order, a day's records leave with their day, and the pull's skip of closed days keeps working.
- The tiered owner-index marker is a fact about this store's files: it writes no record, and the replay skips the
  key in logs a released version wrote.
- No format change. A released store opens as it is; its old log keeps the released defects, and the promise holds
  from the first record this version writes.
- `GraphTx.CommittedLSN` and `BatchResult.CommittedLSN` become the highest LSN at the unit's end; 0 for a unit that
  wrote nothing.
- No feed read is bound by an open transaction or batch (the maintainer's decision). A consumer that wants whole
  units reads up to `CommittedLSN`.
- The sharded pull and `LastCommittedLSN` read their bound, the allocator's minted high water, before the flush, as
  tiered does: a bound read after the flush could lie above a record still in another shard's buffer, and the pull
  then skipped it.
- The earlier attempts (records carried to the commit; one store-wide list minted on the reference shard) are not on
  this branch and no code of them is kept.

#### Test

- First: a consumer's path with a replica that follows the feed and skips no error; red on the base at the
  owner-index record.
- The class table as a test of `pkg/graph`, results only. A cell: a follower applies the feed in steps and a replica
  is built from LSN 0; each equals the primary in nodes, relationships, histories and both adjacency reads. Rows: the
  kind of write (standalone, transaction, batch, rollback, import, a standalone write during an open transaction and
  during a rolled-back one). Columns: what happens meanwhile (nothing, idle close, cap close, move, reopen, a crash
  inside the unit, a crash after it). On each store the column applies to. Red first: 49 cells on the base.
- A random run on the four stores: a writer of transactions with rollbacks, a writer of standalone writes beside it,
  a follower pulling, short idle close and a cap of one cold day on tiered.
- A tiered store with a unique key gives a feed a replica applies; a log that holds the old record is applied too.
- A rolled-back new label keeps its token.
- A reader inside an open transaction equals the primary after every mutation, for a commit and for a rollback.
- A delta export after a commit, after a rollback, after a rollback that overwrote a standalone write, and one cut
  inside an open transaction and continued after it.
- A store written by v4.107.25 opens, gives an equal replica and is written on; v4.107.25 reads a store this
  version wrote.
- The tests that pin the two scopes are replaced by the table's rows.
- Cost against v4.107.25 on one workload (transactions of 200 lines, most on the current day, a follower pulling):
  time and allocations per line at most the released ones; live heap inside an open transaction at 40,000 lines at
  most 1.2 times that at 10,000; a pull after one transaction over 64 closed days at most 1.2 times that over 4.

#### Open points

- A crash inside a batch or an import, and between two shards' flushes, is not in the table.
- The sharded pull takes its bound after the flush; a retention drop of a day removes records a slow reader has not
  read. Both read from code, not shown red.

### RHO-1016 A wait for a tiered shard's pins never stops a holder of a pin

- area: RHO
- kind: fix
- provides: CORRECT
- state: built on the branch `rho-1015-records-with-rows`; review next
- release: next
- owner: the coordinating session
- depends: -
- blocks: RHO-1015 (its random run hangs on tiered); every caller of a tiered store that moves shards, or that reads
  a deleted entity's history beside a writer on a cold day
- links: the prototypes and the hang workload in `tasks/evidence/RHO-1016/design/` (local)

#### Goal

A caller of a tiered store never waits for ever. Whoever waits for a shard's pins does not, while it waits, stop a
holder of a pin on that shard.

#### Current state

- Built. A gate closes only where the pins allow it, in one step under the shard's lock (`tryGateLocked`,
  `handle_sweep.go`); the mover, the writable upgrade and the handle sweep wait with the gate open (`awaitGate`), the
  mover at most 2 s (a promotion's move without bound), the sweep at most 1 s; readers keep a moved shard's source
  until none holds it (`endMoveRead`). The settle step skips a pinned shard.
- Shown: the five hang cases stall on the base (`TestTieredRollbackBesideMover`,
  `TestTieredDeletedHistoryReadBesideMover`, `TestTieredDeletedHistoryReadBesideWriterOnClosedDay`) and finish after
  the change; the soak (`TestTieredSoakBesideMovers`) stalls on the base in one of two seeds and is green after;
  three readers pinning back to back keep neither a move nor a write out (`TestMoveBesideSteadyReaderCompletes`,
  `TestColdUpgradeBesideSteadyReaderCompletes`); over the tiered suite no caller asks for a pin that waits for one
  it holds (the package's `TestMain` under `RHO_GATE=1`).
- The tests that pinned a gate closed over a pin were changed: `TestHandleSweep_PinDefersSwap`,
  `TestRotation_MovedWindowWaitsForPinOutsideStoreLock`.
- Not done, as no result shows it: the history walk skipping the caller's shard before it pins it, and a
  relationship door asking for an endpoint's shard only when it differs. Their second pins are safe, since a gate
  never closes over a pin.

#### Design

- A gate closes only on a shard without pins: the check and the closing are one step under the shard's lock, as the
  idle close and the cap pass already skip a pinned shard.
- A mover that finds pins waits with the gate open and gives up after a bound; the idle tick tries again, as it does
  after a failed move.
- After the copy, readers keep the source's read-only handle until none holds it; only then is it withdrawn.
- A writer that needs a writable handle waits for the readers with the gate open; the swap runs under the shard's
  lock.
- The handle sweep follows the same rule.
- Beside it, as a saving and not as the fix: the history walk skips the caller's shard before it pins it, and a
  relationship door asks for an endpoint's shard only when it differs from the one it holds.

#### Test

- Each test fails when no unit finishes for 5 s, with every goroutine printed, and compares the result where there
  is one. Red first on the base: the rollback of a created node and of a created relationship beside a mover on
  the unit's day; a read of a deleted node's history beside it; two such readers on two days with a mover each; a
  reader of a deleted node's history beside a standalone writer on the same cold day with no move.
- A soak: transactions with rollbacks, standalone writes and a follower pulling, while every cold day moves all the
  time; the follower, a replica from 0 and the reopened store equal the primary.
- Over the tiered suite, no goroutine asks for a waiting pin on a shard it holds (the store's checkout hook).
- A mover is not starved: beside a steady reader a move still completes within a bound.
- The store's own move tests and the tiered suite stay green, also under the race detector.

#### Open points

- `Clear` waits for pins under the shard's lock without a bound; it sets no gate.
- A write to a moving shard waits for the copy: 300 committed transactions on a day whose shard moves all the time
  take 57.0 to 57.6 s, 50 to 54 ms without the mover (57.3 to 58.6 s and 52 to 54 ms before the change;
  `go test -tags measure -run TestMeasureCommitsBesideMover ./pkg/graph/`).
- Readers that hold a shard's pins without a gap keep a move out until its bound; the idle tick tries again.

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

