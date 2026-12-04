# Architecture — tkg/v4

rho-tkg is a pure Go library for temporal knowledge graphs: typed nodes and relationships whose every version is
kept, stamped in two time dimensions and hash-chained. It is a library, not a database: no binary, no server, no
query language. Consumers (sigma-tkgd, ai-soc) embed it and build their own query and serving layers on top.

```
Module:  github.com/data-insights-ai/rho-tkg/v4
Go:      1.26.9
License: Apache-2.0
```

This document explains how rho is built and which invariants hold. It does not list the API (`docs/api.md`), the
on-disk format and durability (`docs/persistence.md`), the query planners (`docs/query-planners.md`) or the error
sentinels (`docs/errors.md`). Working rules for contributors are in `docs/CONTRIBUTING.md`.

---

## 1. Layers

```
  consumer code
       │
  graph.Graph ── 16 sub-APIs: Nodes Rels Temporal Index Constraints Batch Tx Ingest IO Admin Tier Hash
       │          Resolve Events Stats Replication   (thin façade, pkg/graph)
       │
  internal/core.Core ── validation, string↔token resolution, temporal resolution, locking,
       │                version chains, hash chains, rollback, events
       │
  store.Store ── MandatoryStore + optional *Capability interfaces (pkg/graph/store)
       │
       ├── memory.Store    in-process maps (tests, ephemeral graphs, column segments)
       ├── badger.Store    one Badger DB: the persistent single-node backend
       ├── tiered.Store    many badger.Stores: a reference shard plus time-windowed event shards
       └── sharded.Store   N badger.Stores routed by the ID's slot (EXPERIMENTAL)
```

**Graph** is the only public entry point. It is a thin façade (`graph.go`) over `internal/core.Core`; each sub-API
package declares a small `Ops` interface for the methods it forwards, so the packages stay independent of the
core. A nil or zero-value graph or sub-API fails closed with `ErrNilGraph`.

**Core** owns everything that needs strings or cross-entity reasoning: the three token registries (labels,
relationship types, property keys), the two snowflake ID generators, the entity lock manager, temporal resolution,
hash chains, transactions and rollback. It talks to the store only through the `Store` interface.

**Store** is pure persistence over tokens and IDs. It never sees a label string and makes no temporal decision of
its own beyond the shared predicates in `internal/storeutil`. `MandatoryStore` (lifecycle, CRUD, adjacency, bulk
reads, batch, history, stats, iteration) is what core requires; about 160 optional `*Capability` interfaces
(indexes, change feed, history compaction, retention purge, durable flush, …) are type-asserted where needed, and a
door whose capability is missing fails with `ErrCapabilityNotSupported` or takes a correct generic path.
`pkg/graph/store/capabilities.go` and its siblings are the authority for the capability list.

---

## 2. Data model

- **Node**: an ID, a primary label plus extra labels, properties, a version number, temporal metadata and
  integrity metadata (hash, previous hash, provenance).
- **Relationship**: an ID, a type, start and end node IDs, properties, version, temporal and integrity metadata,
  plus the hashes of both endpoints at write time.
- **Entities are pure data.** `types.Node` / `types.Relationship` hold tokens, not strings, and no reference to the
  graph; core resolves names (`g.Nodes().Labels`, `g.Rels().Type`, `g.Resolve()`). No public door returns a token.
  Rows a store hands to scans are frozen and shared (mutating one fails with `ErrFrozenNode` / `ErrFrozenRelationship`); point reads return
  mutable copies.
- **Properties** are an allowlist: scalars, string/number/byte/bool slices, `map[string]any`,
  `map[string]string`, `types.TemporalValue` (and `time.Time`, stored as one), and registered structs.
  `ValidationLimits` bounds labels, properties, key and value sizes.
- **Shadow properties** are 22 read-only `tkg_*` keys resolved from metadata: `tkg_id` (the entity's own ID, since
  v4.80.0), `tkg_labels`, `tkg_type`,
  `tkg_valid_from`, `tkg_valid_to`, `tkg_tx_from`, `tkg_tx_to`, `tkg_created_at`, `tkg_updated_at`,
  `tkg_deleted_at`, `tkg_created_by`, `tkg_updated_by`, `tkg_version`, `tkg_hash`, `tkg_prev_hash`,
  `tkg_from_hash`, `tkg_to_hash`, `tkg_author_id`, `tkg_signature`, `tkg_authorized_by`, `tkg_auth_level`,
  `tkg_base_entity`. User properties may not start with `tkg_`.
- **Tokens.** Labels and relationship types are `uint16` tokens (max 65,535, token 0 reserved); a full label or
  type registry fails the write. A full property-key registry falls back to the raw key on the wire, so a property
  write never fails on registry exhaustion.

### Snowflake IDs

```
| 1 bit zero | 48 bits time (µs since 2026-01-01 UTC) | 5 bits node field | 10 bits step |
```

IDs are snowflakes, not counters: unique without coordination, time-ordered, decomposable, and stateless (no
counter to persist or recover). Nodes mint on node field `SnowflakeNodeID*2`, relationships on `*2+1`
(`SnowflakeNodeID` 0–15); `IngestLanes` adds lane generators on the remaining fields (`2 + IngestLanes ≤ 32`).
The time field is used for placement (tiered time windows, lock striping) and, through `idlayout.MintInstantMillis`
only, as the last fallback of an entity's start time. The time field runs out on 2034-12-02 (parked backlog 4).

---

## 3. Time model

rho is bitemporal. Every version carries two independent time dimensions:

| | Claim | Who sets it |
|---|---|---|
| **Valid time** `[ValidFrom, ValidTo)` | "this holds in the world during …" | the caller, from domain knowledge |
| **Transaction time** `TxFrom` (and `TxTo`) | "the graph recorded this belief at …" | the system, from a monotonic commit clock |

A writer must never default valid-from to "now": that leaks recording latency into world time.

**Versions are append-only.** An update writes a new version and moves the old one to history; a delete writes a
tombstone; a correction of the past (`SetNodeVersionInterval`, excise, `UpdateWithTx` / `DeleteWithTx` with a
caller instant under `AllowTxBackfill`) appends rows at a new `TxFrom`. No ordinary door removes a stored row,
and one rewrites the current row: `Nodes()` / `Rels().UpdateInPlace` (no new `TxFrom`, no history row; a pin before
it reads the rewritten row). Only opt-in admin doors remove history: `CompactHistory*`, `PurgeExpiredNodes/Rels`, `ExactErase` and
`Reset`; a read pinned before compacted knowledge fails with `ErrHistoryCompacted` instead of answering partially.

**The valid axis and untimed writes.** A write without a valid time stores a start chosen by the store's persisted
`UntimedValidStart` mode (api.md "Valid-time start"):

- `UntimedUnbounded` (default for new stores): the first version holds from −∞; later versions start at their
  `TxFrom`.
- `UntimedFromTxFrom` (stores before v4.57): every untimed version starts at its `TxFrom`.
- `UntimedWholeAxis`: no claim means the whole axis; rows live on the *literal* axis, where 0 is an ordinary
  instant and the open end is `InfiniteValidTo`.

On the two legacy-axis modes a stored 0 means "unset". Code compares valid times only through `types.ValidAxis`,
never against a literal 0.

**One start rule.** The effective valid-from of a row is its explicit `ValidFrom`, else its `TxFrom`, else (legacy
rows) `UpdatedAt`, else the ID's mint instant: `storeutil.EntityValidFrom`, shared by core, every store push-down,
the temporal indexes and the column filters. A version ends where the next version starts, so versions tile.

**Two kinds of temporal read.**

- *State doors* answer "what was valid at valid time t, as believed at transaction time p": `NodeAtTx`, `ByLabel`
  with `ValidAt` + `TxAt`, snapshots, the effective timeline.
- *Record doors* answer "what was the newest row recorded by p, whatever valid time it covers": `NodeAsOf`,
  `NodesAsOf`, `QueryOpts.TxPin`.
- Transaction time filters by `TxFrom ≤ p`; `TxTo` does not hide a row: superseded is not retracted.
- *Retraction* ends belief: a retracted life disappears from every read pinned after the retraction, while a
  delete only ends validity.
- *Excise* writes a void row: absence over an interval, not a delete.
- *Effective* relationship doors (snapshot, diff, neighbours, adjacency at t) show an edge only while it and both
  endpoints are valid; *declared* doors report the relationship's own validity.

**One resolution seam.** Every core temporal read selects its version through `resolveNodeChain` /
`resolveRelChain` (`internal/core/chain_resolver.go`), so visibility, tombstones, supersession, voids and retraction
cannot drift between doors. The Allen-relation doors (`NodesRelating`, `RelsRelating`) use the same seam.

**The commit clock.** Transaction time comes from a per-graph monotonic clock (`NowTx`) with a persisted floor, so
`TxFrom` never repeats or goes backwards, across restarts, replicas and resets, even when the wall clock does.
It reads the system clock through `mclock.Wall`: on linux/amd64 the CPU's counter, re-read from the system clock
every second, so a step of the system clock is followed within a second and a step back is absorbed by the floor.

---

## 4. Writes, transactions and concurrency

Four write doors share one validation and storage path:

| Door | Unit | Atomic against readers | Use for |
|---|---|---|---|
| standalone (`g.Nodes().Add`, …) | one entity | per entity | interactive writes |
| `g.Tx()` | many calls | no (write-through, compensating rollback) | multi-step logic that can roll back |
| `g.Batch()` | one queued group | yes (holds the graph write lock) | groups readers must never see partially |
| `g.Ingest()` | streamed groups | per group | high-throughput insert (prepare in parallel, apply in order) |

**Every write validates before any side effect**: before an ID is minted, a token interned, a snapshot taken or an
op queued. Relationship creation ends in one kernel (`relationship_create_kernel.go`); constraints and unique
properties are enforced at the finalized-state seam, not per door.

#### Transaction isolation — what v4 actually guarantees

`GraphTx` is a **write-through transaction with compensating rollback**, not an isolated one:

- Transactions and batches are serialized against each other (`txMu`).
- Each tx mutation reaches the store immediately: a concurrent standalone reader sees uncommitted rows (dirty read)
  and sees them vanish after `Rollback`.
- Entity locks are taken per call, not held to commit: a standalone write between two tx calls can be overwritten
  by `Rollback` (lost update).
- A crash before `Commit` can leave part of a transaction on disk, in every mode. `Config.DurableCommit` makes
  `Commit` return only after one durable flush of the whole group: durable on return, not atomic; tiered: the
  reference shard commits last (persistence.md, Durability).
- The change log follows the rows: each mutation writes its record with its row, a rolled-back transaction leaves its
  records and then those of its restores, and a feed reader may read records of a transaction or batch still open.

Use `g.Batch()` when readers must never see a partial group; serialize writers yourself when a tx must not lose
standalone writes. Isolated transactions are a v5 item.

A participating owner-fencing protocol can reuse `txMu`: run each head CAS in its own `Tx.RunContext`, and run
each finite payload part with its admitted head check in another `RunContext` on the same Graph. No participating
head writer can run between that check and the part's logical commit or rollback; unrelated standalone writes
remain concurrent. This does not enlist the standalone CAS in rollback, interrupt lock waits, or hold `txMu`
through the post-commit durable flush. See [api.md](api.md#transactions-gtx) for the complete protocol and errors.

**Locking.** One lock order, everywhere:

```
txMu → Core.mu → registryMu → entity locks → value locks → store locks
badger:  flushMu → idxMu → buildMu → wbMu;   idxMu (shared) → hashMu (leaf)
tiered:  lifecycleMu → ts.mu → shardIdxMu;   moveMu → ts.mu / archiveMu
         any of them or shardMu → catalog saveMu → catalog mu (leaves)
         reference shard flushMu → each row shard's flushMu;   rowWriters.mu (leaf)
```

In tiered, the reference shard flushes every open writable event shard and the archive before its own rows
(`flushRowShardsBeforeReference`); no row shard's flush, `Close` or hook takes the reference shard's `flushMu` (its
writes there are direct meta writes), so that edge has no reverse.

An edge create with a generated ID on the tiered store, under `Core.mu` and the entity locks of both ends, reads its
ends once on the reference shard (`ReadRelEnds`: both ends' existence and integrity hashes in one shared take of
`idxMu`; a hash it computes is filled in a second shared take, under `hashMu`), then mints the ID and writes the row
from that read. The entity locks keep the ends from being deleted or changed meanwhile, and `Core.mu` keeps them
from moving (archive and restore take it exclusive). The row takes the day shard's `idxMu` alone once. A create
whose ends are not both on the reference shard takes the routed path, which asks each shard.

In badger, `wbMu` (the write buffer's mutex) is the innermost lock, taken by every writer and overlay reader.
The as-of write hook, which runs under it, and the indexed as-of reads open no Badger transaction (one waits at
its open for every commit in flight): they read one committed view per store (`asOfSnapshot`,
[badger.md](badger.md) rule 7). A flush opens it under `flushMu` after its commit and installs it in the `wbMu`
section that moves `commitGen` and drops the flushed rows; `Clear` installs its view before it releases `idxMu`. An
indexed read takes `wbMu` once, to see that its chain has no buffered history and to take a reference on the view,
and reads with no lock held; the node and by-start read doors read the same view (`viewCommitted`). The tiered
store's global index keeps one view of its own, installed after each batch before its entries leave the pending
set (`ownerIndex.read`). One step leaves the blocking order: after a direct commit, `update` renews the view
under `flushMu.TryLock`, from any caller, whatever it holds. It never waits for `flushMu` (a caller inside a flush or
`Clear`, also one that holds `wbMu`, already holds it and the renewal is skipped), then takes only `wbMu`.

`Core.mu` is a striped read/write lock: standalone writes and reads take it shared; `Batch`, export, snapshots and
admin cascades take it exclusive. Entity locks are 65,536 stripes picked by a 64-bit mix of the whole ID (512 KB
per lock manager: the core's, and the tiered store's node-create and relationship-create managers), always taken in
ascending order, so writers on different nodes rarely meet whenever their IDs were minted (RHO-1037); unique
constraints add 256 value stripes keyed by (label, key, value). A holder of value locks never takes an entity lock.
The relationship-type cache is read shared; only a type it does not hold yet takes it exclusive.

**Integrity.** Each version's SHA-256 hash covers its canonical content and the previous version's hash, so a
version chain verifies end to end (`g.Hash().Verify*Chain`), across deletes, re-imports and compaction stubs.
Relationships also record their endpoints' hashes at write time. Transaction-time stamps are not hashed. Hashing
can be switched off per store (`DisableIntegrityHashes`, persisted).

**Events.** Mutations publish events after their locks are released, through a synchronous bus or an async bus
with five strict priorities and a chosen backpressure strategy.

---

## 5. Storage backends

### memory.Store (`pkg/graph/store/memory`)

Maps of frozen rows plus the same index and sidecar structures as badger, process-local. It is the reference
backend for tests and the home of column segments (ADR-0011).

### badger.Store (`pkg/graph/store/badger`)

One Badger LSM. Writes land in an in-memory write buffer and are flushed in one `WriteBatch` every `FlushInterval`,
together with the counters and the change-log records; `SyncWrites` flushes and fsyncs per write, and
`DurableCommit` groups a whole commit into one fsync. Readers see the buffer through an overlay, so a write is
visible before it is durable. Indexes (labels, adjacency, properties, temporal, vector) live in RAM by default and
optionally on disk; a clean `Close` writes an *open image* so the next open skips the rebuild scan, and an open after a crash
applies that older image and decodes only the entities written since it (OPENIMAGE); with `OpenImageInterval`
the store also writes one periodically while it runs, so a store that never closes cleanly reopens from the last
one. What stays in RAM
per entity is bounded (EXISTMAP): the live ID sets and the rel-type index are ascending blocks of gap-coded IDs (about
2 to 3 B an ID minted close together, a rel in two sets; RHO-1031), the write revisions a fixed striped table (128 KB per kind), the integrity-hash
cache at most 64 K entries, the label and rel-type tx-membership sidecars only the entities that left a label or type
(TXMEMBERS). With the label and adjacency indexes on disk a clean open walks no key per entity. A property
index kept on disk (nodes: `PropertyIndexOnDisk`, `PropertyIndexOnDiskLabels`; relationships:
`RelPropertyIndexOnDiskTypes`) answers its pinned reads from member entries on disk too, so it builds no
membership sidecar in RAM (RELDISK); each entry carries its row's valid-time envelope, so the windowed
membership door hands on the members whose envelope meets the window, as the RAM sidecar does, and holds no
more than the members it answers (RELDISKWIN); a second, time-ordered copy of the entries lets that door seek to the
window instead of walking every entry of the value (RELDISKWIN option B, kinds 7 and 8); a composite node index of such a label keeps its current entries on disk
(COMPDISK).
`docs/persistence.md` owns the key layout, the wire format, the durability guarantees and recovery.

### tiered.Store (`pkg/graph/store/tiered/`)

A reference shard plus a series of event shards, each a `badger.Store`, under one `DataDir`:

```
DataDir/
  meta/        shard catalog, registries, index definitions
  reference/   reference-class nodes (RefLabels), always open
  events/      one shard per time window (ShardWindow, default 1 week)
               hot  = the current window, written by new events
               warm = older windows, open and writable
               cold = older than ColdAfter, closed by the idle sweep, reopened (writable) on demand
  archive/     archived reference nodes
```

Tiers are catalog states, not places. Each catalog entry names its shard's volume: hot (`DataDir`, fast NVMe), warm
(`WarmDir`, SSD) or cold (`ColdDir`, block devices); a new store makes its reference shard on `ReferenceVolume` (hot or
warm) and its archive on `ArchiveVolume`, everything else starts on hot. Shards move between volumes
(`MoveShard`, `MoveShardOffline`, v4.78.0) and a global unique-owner index lives on the reference shard (v4.81.0):
ADR-0012.

- **Routing.** A node's label decides its *class* (reference or event) at creation. An event entity lives in the
  shard whose time window contains its ID's mint time. Lookup goes reference shard → archive → event shard by ID
  time. A relationship lives with its start node; when its end node is on another shard, its incoming leg is
  split-written there (the incoming leg first for event→reference, the entity first otherwise).
- **`RelsByMint`** puts a relationship between reference nodes on its mint shard instead, so reference-heavy graphs
  do not pile every edge into the reference shard. A type listed in `RefTypes` stays on the reference shard: a
  late write of an old fact's edge (Sigma's `DERIVED_IN`, `ABOUT`, minted at the fact's valid-from) would otherwise
  open, writable, one cold shard per fact day. An edge placed by mint before its type was listed stays where it is.
- **`AdjacencyByValidStart`** keeps each shard's relationships in the order of (type, valid start, ID) and lists in
  the global index the days on which a node has edges on a mint shard (keyspace `W`: direction, node, type, the
  window of the start, the window of the shard), written before the row. The read by valid start merges the node's
  own shard with those days' shards in order, so its shard opens do not grow with the distance in days; an entry no
  row backs costs one visit and is never deleted with the row. Split writes are refused in such a store.
- **Rotation** opens the next hot shard, saves the catalog, and only then flips the old hot shard to warm.
  Shards older than `ColdAfter` become cold. A newly demoted disk shard that `HoldsNoRows` proves empty (no entity,
  history, index or change-log key, pending writes included; uniqueness claims alone count as empty, since no reader
  trusts a claim without its row) closes at once and is sealed no-rows, unless a pin or a move holds it
  (RH02EMPTY). That cleanup runs on the write path after the rotation committed. A failed probe keeps
  the handle and fails no write. A failed close detaches the handle (a half-closed handle is never kept) and sets the
  background-error fence, as every close of an installed shard handle does (`closeStoreLocked`: the idle close, the cap
  pass, the check-in close, the writable upgrade, this close, the handle sweep, `MoveShard` and the idle mover, the
  retention drop and `Clear`; `Close` alone does not fence, it refuses everything after). A warm shard whose close
  failed in a move, a drop or a `Clear` is cold in memory, its catalog entry warm, and opens on its next access; the
  failed move leaves its source in place, and a failed close during drop links the shard back with its directory and
  entry. A failed `Clear` can be partial: earlier shards stay cleared. Its durable marker remains, and the next open
  finishes clearing every shard, including rows written after the failure or `RecoverBackgroundError`; a successful
  repeat `Clear` removes that marker. Calendar promotion restores a catalog-warm shard's writable warm-size handle
  and indexes first; an active cold-handle pin refuses that attempt. A future warm shard already moved off the hot
  volume returns through the shared move protocol before promotion. Here the write that
  triggered the rotation is refused with that fault: it commits nothing (no row, no change-log record, no shard made
  for it), the committed rotation stays, and
  every row committed before stays readable after a reopen or `RecoverBackgroundError` (R1). A uniqueness claim the
  graph layer wrote before the refused row stays (no reader trusts it without its row), but a `UniqueForever` claim's
  withdrawal is a write the fence refuses too, so its value stays barred to other entities until
  `Constraints().ReleaseOwnership`. A fenced store refuses every later write at its first step, before a rotation or a
  window shard, and a manual `RotateHotShard` / `ForceRotate` likewise; a write already past its checkout when the
  fault lands still commits. A
  demoted shard still on the handle it had while hot or warm has it closed by the handle sweep (below); every other demoted shard
  keeps its handle until the idle sweep closes it after `IdleTimeout` unused, counted from its last cold access (a demoted shard no cold read touched closes at the next
  sweep; hot and warm reads stamp no access). A fold over the open shards (`Flush`, `DurableFlush`, `LastCommittedLSN`,
  the feed's barrier, `DropChangesThrough`, `ListShards`, `PropertyIndexStats`) is no access, a flush passes over a
  read-only handle, and the feed does not page an open shard whose log holds nothing after its cursor, so a program
  that pulls the feed all the time keeps no untouched cold handle from going idle (RHO-1019). A read reopens a cold shard read-only (COLDRO: 1.3 ms against 27.6 ms writable; with
  `MaxOpenColdShards` 0 it closes again at check-in, so a burst of reads is one open each: 100 `GetNode` on a day shard of
  50,000 rows, 100 opens and 110 MB of allocation (704 MB before the handle was made cheap, below), 1 open and 8 MB at a
  cap of 2; the close seals the shard's counts and saves the catalog, a JSON rewrite and two fsyncs, only when the seal
  changed the entry. A handle that closes at check-in is configured for one read (`tiered.Store.coldReadCfg`,
  `badger.Config.TransientRead`; R3 cold open): a block cache of at most 16 MiB (ristretto sizes its counters by the
  configured 64 or 256 MiB at every open), no label maps at the open (a trusted image carries the per-label counts, so
  the label-key walk is spared and a label's map is read from its keys when a read first asks, once; the maps stay RAM
  maps, so the doc-values doors keep answering, which `LabelIndexOnDisk`'s lazy open would not), the image's node, rel
  and rel-type ID sets kept in the encoding they are stored in (`index.NewIDSetEncoded`: one validating pass and an
  anchor every 64 IDs, `Has` by a binary search and at most 63 gaps, the first write builds the chunks) and the
  revision tables unmade until a write bumps one. One open at 50,000 rows: 14.3 ms and 7.0 MB of allocation, 11 ms of
  user CPU (default config), 6.2 ms, 2.1 MB and 1.5 ms (ai-soc's), down to 1.1 MB and 0.5 to 0.6 ms of CPU in both.
  A handle a cap keeps and a writable one are configured and built as every other shard is, and a later writable open
  of the shard works as before. With `MaxOpenColdShards` > 0 the open picks the form
  and the form binds the handle's fate (R3-1 OVERCAP): a read that finds room
  (the open cold count below the cap, read at the open) opens full and is counted, and its check-in keeps it while the
  count is at most the cap; a read that finds the cap full opens the transient form, installed outside the count, and
  its check-in closes it. The count is the handles the cap governs (full read-only and writable ones), and the idle
  tick's cap pass lists only those, so the cap never keeps a transient handle and never evicts a kept one for a read
  in flight), a write or a
  checkout that may write reopens it writable (replacing a read-only handle once its readers finish), and at most
  `MaxOpenColdShards` stay open.
- **Pins and gates.** A pin (`EventShard.activeReqs`) is a caller's count on a shard that keeps its handle open; the
  idle close, the cap pass, a check-in close and a retention drop leave a pinned shard alone. A gate
  (`EventShard.moveDone`, `moving`) makes new pins on the shard wait; the mover, a writer that replaces a read-only
  cold handle with a writable one, and the handle sweep take it. The rule: whoever waits for a shard's pins does not,
  while it waits, stop a holder of a pin, since many doors ask again for a shard they hold (the history walk, a
  relationship's endpoints and its day). So a gate closes only where the pins allow it, the check and the closing one
  step under `shardMu` (`tryGateLocked`); a caller that finds pins waits with the gate open and looks again every
  millisecond, which three readers pinning the shard back to back do not keep out. A move waits at most 2 s (`MoveShard` and the idle mover; then it is refused and the idle tick tries again; a
  promotion's move, which a create door runs, waits without bound), the sweep at most 1 s, a writable upgrade until
  the readers are gone. After a move's copy, readers keep the source's read-only handle until none holds it. A
  writer to a moving shard still waits for the copy. `Clear` waits for pins under `shardMu` without a gate.
- **No RAM tier.** `DurableCommit` / `SyncWrites` need every write on a disk with a write-ahead log; RAM is each
  shard's cache (`MemTableSize`, `BlockCacheSize`, `CacheBudgetBytes`).
- **A writable handle costs its memtable arena whatever the shard's role** (about 1.3 x `MemTableSize` on the Go heap: 83.2 MiB
  at 64 MiB, 86.5 MiB live per handle with its other state), so a hot, warm and demoted-but-open shard weigh the same
  (R3). `WarmMemTableSize` sizes the memtable of a shard opened writable in a non-hot
  role (a warm shard at `New`, a window shard made on demand, a cold shard a late write opens, a shard reopened after a
  move or `Clear`; 8 MiB against 64 MiB: a restart over two warm shards 345.7 to 200.3 MiB of live heap, a window shard
  made on demand 86.2 to 13.4 MiB of allocation). Without it a disk shard cold at the open still opens writable at
  8 MiB (R3-3 LATEWRITE, `nonHotCfg`); in memory it keeps `MemTableSize`, since no sweep can grow it. A rotation
  restores a catalog-warm shard's warm-size handle before promoting it; it never promotes a small cold handle.
  Such a handle that has committed 32 MiB is closed by the handle sweep and the shard's next writable open takes
  `MemTableSize` (`coldGrowOwedLocked`, `EventShard.growNext`). Every writable cold checkout checks for this growth,
  including updates, deletes, labels and history writes. With `MaxOpenColdShards` 0, a by-ID write closes its handle
  at check-in, so committed bytes do not accumulate across writes and it does not grow. `WarmMemTableSize` equal to `MemTableSize` keeps
  `MemTableSize` on every writable open and owes no swap; one below it is kept as set.
- **The handle sweep** (R3, `handle_sweep.go`) shrinks the handles a rotation leaves: a goroutine started by `New`,
  kicked at the end of each rotation and on the idle tick. It visits only the shards that owe work, a pending set that
  a rotation fills with the old hot shard and the shards it demotes (a cold window shard made open joins it too) and
  that keeps a shard a pass could not settle (a pin past the deadline); a pass costs the work, not the
  shards the store retains (counted: one shard looked at among 10, 100 or 1,000 retained). It reopens the old hot
  shard, now warm, writable at `WarmMemTableSize` (when set and below `MemTableSize`; `EventShard.hotArena`, set only
  by a hot open, marks the handles owed a reopen), and closes a cold shard's handle unless a cold read or late write
  opened it (`EventShard.coldOpened`): the demoted chain is closed whatever its size, a cold read's or late write's
  handle is left to `IdleTimeout` until it has committed 32 MiB on the small cold memtable (the grow: a writable
  checkout pends it, the close sets `growNext`), so a shard with steady late writes is closed once per small handle,
  not on every kick. A swap is `MoveShard`
  without the copy: it waits for the shard's pins with the gate open, outside `ts.mu`, and takes the gate once none
  is held (at most 1 s: a longer pin makes it give up, the shard retried on the next kick; a shard with pins held is
  left to the end of the pass, so a pin delays only its own shard), closes, reopens and re-applies the store's
  registries as the gate drops. A swap whose reopen fails demotes a warm shard to
  cold (its next access opens it) and never changes the tier of a shard a rotation promoted meanwhile: that shard gets
  a hot-size handle before the gate drops, or, when even that open fails, the store's sticky fault, and the catalog
  keeps naming it hot. Writers to other shards never wait, the swapping shard's wait one swap (47-61 ms at 5,000 rows
  a shard, 150-193 ms at 50,000), and the rotation itself does not wait. It stops at `Close` (which waits for it) and does nothing in memory. Day 6 of the measure test at 64 MB hot
  and 8 MB warm: 204.5 MB of live heap at 5,000 rows a day and 225.8 MB at 50,000, against 610 before. A crash mid-swap leaves a hot-size WAL that the next writable open
  migrates, or a cleanly closed shard.
- **A cold shard's derived state** (CRASHFIX, `handle_sweep.go`, `ShardEntry.settled`) is four facts of its catalog
  entry: the recovery mark (`Recover`: the directory may need a writable open, for an unclean WAL or a close without
  its close image), the sealed counts with the relationship ID range, the no-rows mark and the former-label set. An
  entry with no mark, a seal and the set (or no rows) is settled: no metered open of the shard is refused, and counts,
  label and type doors, rel-ID routing and the ever-member gather answer or skip from the seal. A closed cold shard
  whose entry is not settled is owed to the handle sweep. Nothing else records that, so a kill leaves it as the next
  `New` reads it. Two rules keep the facts true. Every writable open of a cold shard first drops the seal and sets the
  mark, saved before the open (a late write, the sweep's repair, a rewarm), with two exceptions that hold them in
  memory: `Clear`, which saves once for all its shards before it removes its pending marker, and the reopen after a
  retention drop's failed catalog save, which the next save that succeeds writes (a kill before it leaves a shard the
  sweep's build finds refused, marks and repairs). A new hot or window shard's entry carries the mark from its first
  save, and `New` saves it on the hot and warm shards it opens. Every close seals what the open handle knows, and a
  writable handle's close that wrote its close image clears the mark (a cold shard's at run time, the handle sweep's
  close of a swapped handle it does not install included, every shard's at `Close`); so does a metered read's open
  that succeeds, since that open refuses every directory that needs a writable one. A close on a read's or a write's
  path (the check-in close) and `New`'s repair walk no history; a close that runs off every caller's path with the
  handle open (the idle close, the cap close, the sweep's demoted close, a move, `Close`) builds a former-label set
  nobody knows as it seals, so it leaves the shard settled. That build walks the shard's whole history while the
  shard's readers, writers and `Close` wait, about 1.4 µs a history row (1.35 s at 830,000 rows); accepted as it is
  (accepted by its consumer, 19 Nov). A catalog rollback after a failed save keeps these facts
  as they are: they belong to the holder of the shard's lock, not to the transaction. Three events queue a shard:
  `New`, for every cold shard whose loaded entry is not settled (the newest window first, no file read); a close that
  leaves the seal incomplete (`closeStoreLocked`, which every run-time close goes through; a mark is not a close's to
  hand over); and a metered read's open refused for a repair, which sets the mark in memory, puts the shard ahead of
  the queue (behind earlier refusals; it keeps that place when its reader is refused again and when a pass finds it
  behind a gate or during a `Clear`) and wakes the sweep at once (a numeric limit hands nothing off). The place of a
  shard in the queue is decided under the shard's lock, by the close, the refusal and the sweep's look alike, so no
  close is lost between a look and its unqueue. One step at a time pays: the repair of a marked shard (writable open,
  seal, close) or the build of any other (a read-only open as a metered read makes it, on a handle of the sweep's own
  that no gauge, cap slot or `ColdOpens` shows; one walk of the shard's history rows for the set; seal; close; an open
  refused for a repair, index definitions that are not the anchor's included, marks the shard, whose next step is the
  repair). The build's open carries a read tally of its own, unlimited and dropped with the step: it is the open's
  switch for refusing a repair, not a second allowance. What the build holds is store maintenance outside a cut's
  allowance, and it is a fixed, named size (BUILDHEAP): the walk is streaming (two forward iterators, one row decoded
  at a time, 0.8 to 1.5 KiB of garbage a history row) and keeps a set of label tokens, 8 KiB of bits plus 2 B a token it
  returns, never the shard's former members (`badger.BuildFormerLabelTokens`; a membership sidecar, 23 to 40 B a
  former member, is built only by a pinned scan at its cut's charge). Steps run one at a time, so the bound is 1 x
  (block cache of the step's handle, `BlockCacheSize` capped at 16 MiB + `IndexCacheSize` + token set 136 KiB + 4 MiB
  for the handle) = 20.1 MiB with the default caches, reported as `ShardAccessStats.SweepBuildBytes` (21,110,784; an
  upper bound from configured sizes, not live heap). Measured live heap of the step's handle after the walk, less the
  open image: 1.4 MiB at 1,000 history rows, 17.6 MiB at 100,000 and 17.7 MiB at 1,000,000, the same whether every
  row or none makes a former member (before: 2.3 MiB more at 100,000 former members, 39.7 MiB more at 1,000,000;
  ). Not fixed, and not in the figure: the open image of the one
  shard the step has open, which a read-only cold handle keeps encoded, 5 B a node (4.8 MiB at 1,000,000 nodes); it
  follows that shard's nodes, not its history rows or the archive, every metered read's open holds the same, and it
  is on the SCALE list (todo FIXED-MEMORY). The closes that build as they seal walk the same way on the handle they
  close. The former-label set itself is 2 B a label the shard's history names in the catalog's memory (3 to 5 B in
  its file; 10,000 labels: 20,000 B and 48,899 B), at most 128 KiB a sealed shard. `New` runs the repair in the foreground for the shards its catalog marks and opens no other cold shard,
  so open time follows the marked shards: the handles open writable at the kill, and a shard whose repair was owed or
  had failed when the process ended (such a mark survives a clean `Close`). A pass runs one step after its handle work
  and saves the catalog: a kill loses the step in flight, a rotation's swap waits for one step, and the sweep
  goroutine kicks itself while shards are queued, so a queue does not wait for idle ticks. A refused read's repair is
  the next step after the pass in flight (its step, and its handle work, which waits for a move's copy of a pending
  shard); a shard in the middle of its steps keeps its turn ahead of the shards not yet started, behind every refused
  read's. The build runs behind the shard's move gate, so a reader or writer of that shard waits for the step (one
  walk, not cancellable) and nothing that only looks at the shard does; `Close`, and under `ts.mu` a `Clear`, a
  `RebuildCatalog` and a rotation's rewarm of that shard, wait for the step in flight. No step starts while a `Clear`
  runs (one in flight ends first: `Clear` waits for it at that shard); `Clear` queues the cold shards it emptied at
  its end, and a `Clear` that fails wakes the sweep for the shards the passes put back meanwhile. A shard behind a
  move's gate is skipped, not waited for, and the gate's end wakes the sweep. After a write's check-in close the build waits until `IdleTimeout` has passed
  without another (as the idle close of a handle left open does), so a burst of by-ID writes into a cold day is one
  walk, not one behind each write; with `IdleTimeout` 0 (no idle close, no idle tick) there is no wait and the build
  follows each such close. A shard three steps in a row do not settle is left (logged) until an access opens it
  writable (a write's checkout, a plain read's repair), a refusal, a metered read's open that clears its mark, or a
  `Clear`. Not covered: a shard held open (a kept handle at
  `MaxOpenColdShards` > 0, a writable handle kept busy) or written without a pause of `IdleTimeout` is not built until
  then, and a gather through it builds the membership sidecar at its own charge. Catalog saves are ordered
  (`ShardCatalog.saveMu`, marshal to rename), so no older marshal lands last.
- **Shard pinning.** Every access pins a shard (`checkoutStore` / `checkinStore`); `Close` waits for pins to
  drain and the idle sweep and demotion cleanup skip pinned handles, so no reader ever holds a closed database.
- **Old entities stay writable** on their own shard after rotation; there is no read-only tier.
- **Retention** drops whole expired shards where possible and purges rows otherwise.
- **The reference shard** also holds the change-log watermark, the commit floor and the property-key registry.

### sharded.Store (`pkg/graph/store/sharded`, EXPERIMENTAL, ADR-0007)

N always-open badger shards, one per claimed snowflake slot (the ID's node field), in `slot-NN` directories. An
entity's shard is a pure function of its ID, fixed at mint, so a point operation touches one shard and there is no
move primitive. A relationship and both its adjacency legs live on the relationship's shard (a foreign-start stub
on the end node's shard is the ADR-0010 exception). Scans fold all shards in parallel. Batches are atomic per shard
group (per relationship for relationship batches) and fail loudly with `PartialBatchError`; a cascade delete
removes relationships first and the node last, so a crash leaves dangling relationships, never a ghost-edged node.
All shards draw change-log LSNs from one allocator, giving one total commit order.

---

## 6. Indexes, change-log and replication

**Indexes** are maintained by the store on every write path, created in phases so concurrent writes are never lost
(install a building index, build without the lock, merge and publish under it), and rebuilt on open from persisted
definitions. Property, composite, relationship-property, temporal-interval, high-frequency, unique and vector (HNSW
or brute force) indexes exist; `docs/query-planners.md` describes how reads choose them.

**ID-only equality lookup** (ELEMPROBE). `Nodes().IDsByLabelAndPropertyValues` returns the IDs that
`ByLabelAndPropertyValues` would return, without loading rows when the store can answer from its index alone
(`store.NodePropertyKeysIDsCapability`: memory, badger and tiered; memory answers from a published in-RAM index
without a time coordinate, RHOMEMIDS). The caller keeps its own decoded rows. In ai-soc's
60-minute a production-sized dataset run, sigma's page-block probe loaded and decoded each 64 KiB block about 14 times: 81 s of the
probe's 107 s CPU. A badger shard answers from its index when:
- the lookup names no time coordinate (valid time, `TxAt`, `TxPin`);
- the index is published (not building);
- for an on-disk scalar definition, no on-disk Elements definition shares the property key (its element keys would
  match a list value the scalar definition does not match);
- for an on-disk definition, no definition dropped on that key while another one still indexed it (the key is
  marked inexact: the dropped definition's entries stay until the key's next rebuild).

It keeps an index key's node when the node carries the label (a deleted node carries none): from `labelIdx`, or
with the label index on disk, from one iterator seeking each candidate's label key, plus the pending writes. An on-disk key is
the value's canonical key, so it matches under the lookup's equality. Under Elements a scalar matches as a
one-element list, so another label's scalar key on the same value matches too. Otherwise the shard says it cannot,
and the core loads rows as `ByLabelAndPropertyValues` does and returns their IDs. Tiered merges the shards' sorted
IDs, under the same move lock as the row lookup. A shard that cannot answer from its index returns the IDs of its
loaded rows.

**Batch lend on tiered** (TIERLEND). `LendByIDs` reads each chunk through `store.EntityLendBatchCapability`; tiered
implements it (`LendNodesSorted`, `LendRelationshipsSorted`) under one move read lock per call. The IDs are routed as
`LendNode` / `LendRelationship` route them: the reference shard, the archive, the event shard of the ID's timestamp
(a closed cold shard opens read-only), and for a relationship missing there every other event shard holding rows.
Each shard is pinned once for its IDs and read with its badger `LendNode` / `LendRelationship` per ID, so the
shard's cache promotes a hit and keeps a row read on a miss, as the per-ID lends up to v4.102.0 did (LENDCOST: callers
lend the same rows round after round; plain badger's batch lend keeps the scan rule, no promotion and no fill); the
relationship probe pins each event shard holding rows once more. Pins are taken one at a time, none
held while another is taken, as the per-ID lends do: a probe over many cold shards keeps one open handle pinned,
and no pin waits on a move gate while holding another shard. The answers are the per-ID lends', in the caller's
order. Before, each ID took the move lock and pinned the reference shard, the archive and its event shard.
`TestTieredLendSortedAgreesWithLend`, `TestTieredLendSortedOneCheckoutPerShard`,
`TestTieredLendSortedHoldsOnePinAtATime`, `TestTieredLendSortedFillsTheCache`.

**Change-log** (opt-in, `ChangeLog`): each backend writes one record per public mutation, inside a transaction or
batch too, under an LSN drawn at the mutation in the same `WriteBatch` as the data, so log and data cannot diverge on
a crash. `ChangeFeed` / `ExportSince` read it. A consumer drops what it has read with
`Replication().DropChangesThrough` (memory, badger, tiered): the log then holds the unread part; badger and tiered
keep a durable floor (tiered: the reference shard's) and delete the records by key, and a tiered day shard that seals
after the consumer passed it drops its whole log keyspace, as do at a close the reference shard and every open
writable day whose records all lie at or below the floor; sharded keeps its whole log. With `ChangeLogInMemory`
(badger, tiered) the records stay in memory until dropped, bounded, and reach badger only at a close or a spill; a
crash loses the unread ones and the next open raises the floor over them (persistence.md, RHO-1035).

**Replication.** A replica tails the primary's feed through `ApplyChange` / `ApplyChanges`, which reproduce the
primary's rows byte for byte (never re-minting IDs or re-stamping metadata), verify every hash, flush, and only then
advance the applied-LSN watermark. Replaying a record at or below the watermark is a no-op. A replica refuses
ordinary writes (`ErrReadOnlyReplica`).

**Import and export** treat their input as untrusted: every record is decoded through `storeutil.SafeUnmarshal`,
validated against the destination's limits and registries, and hash-verified before an entity is built.

---

## Design invariants

The contracts below hold in every backend. Each names the test that pins it; a change that breaks one must fail
that test.

| # | Invariant | Pinned by |
|---|---|---|
| 1 | History is append-only; no ordinary door deletes a stored row, and only `UpdateInPlace` rewrites the current one. | `TestBitemporalOracleHarness` (the doors' answers against an oracle; no test compares prior rows byte for byte) |
| 2 | Every temporal read resolves through one seam; named, generic and per-ID doors agree. | `TestTemporalTwoDoorsAgreeOnLabelQueries` |
| 3 | Superseded is not retracted: a `TxAt` pin sees every row recorded by then. | `bitemporal_supersession_test.go` |
| 4 | A retracted life vanishes from every later pin; earlier pins answer as before. | `TestRetraction_OldChainsAnswerAsBefore`, `TestRetractionOracle_NeverRecordedWorld` |
| 5 | Effective relationship doors agree edge for edge. | `TestEffectiveDoorsAgree` |
| 6 | Valid times compare through `ValidAxis`; an explicit legacy 0 is unset in every door. | `TestZeroValidFromIsUnsetInEveryDoor` |
| 7 | Transaction time is strictly monotonic, across reopen and replicas. | `TestNowTx_ReopenSafe`, `TestTxAtDoorsWhenTxClockIsAheadOfWall` |
| 8 | Validation happens before any side effect (ID, token, snapshot, queue). | `TestGraphTx_UpdateNodeValidatesUpdatesBeforeSnapshot` |
| 9 | Rollback restores the exact pre-transaction state, counters and registries included. | `TestTxRollbackRestoresExactPreTxState`, `TestGraphTx_RollbackRestoresStatsCounters` |
| 10 | A constraint holds through every write door. | `TestConstraintRelWithinEndpointsAllDoors` |
| 11 | A version's history row is published before its new current row. | `TestWithHistoryDoorsPublishHistoryBeforeCurrent` |
| 12 | Readers see buffered and in-flight writes consistently across doors. | `TestFlushingOverlay_PendingDeleteMasksMax_NodeDoorsAgree` |
| 13 | Every in-memory structure is rebuilt identically on reopen. | `TestCleanReopenMatchesFullRebuild` |
| 14 | Every meta key core persists through `MetaSet` has a reap policy (store-owned keys such as tiered's `vtmint/` are the store's). | `TestMetaKVReapPolicyCoversEveryKey` |
| 15 | Persisted counters must match the rows (an undercount heals, anything else fails closed). | `TestBadgerStoreLoadRejectsMismatchedPersistedCounters`, `TestBadgerStoreLoadHealsUndercountedPersistedCounters` |
| 16 | Persisted and imported bytes are untrusted: no decode panics or unbounded allocation. | `FuzzImport`, `FuzzWireToNodeChecked`, `TestSafeUnmarshalRejectsDeepNesting` |
| 17 | The change-log has exactly one record per public mutation door, in every backend. | `TestMemoryChangeLog_AllDoorsEmit` (memory), `TestChangeFeedParity_BadgerVsMemory` (badger against memory) |
| 18 | A replica converges, re-applies idempotently and resumes after a restart. | `TestReplicaConvergence_IdempotentReapply`, `TestReplicaConvergence_DurableRestartResume` |
| 19 | A cascade delete applies nothing if its preflight fails. | `TestCascadeDeleteFatalPreflightAppliesNothing` |
| 20 | Tiered rotation persists the catalog before changing the topology. | `TestRotateHotShard_CatalogSaveFailure_RollsBackInMemory` |
| 21 | No tiered shard is closed under a pinned reader. | `TestTieredStore_ColdShard_IdleCloseBlockedByActiveRequest` |
| 22 | An entity's history follows it across shards and lives. | `TestHistoryLives_RelReimportOntoNewEventShard` |
| 23 | Index answers equal a brute-force scan. | `TestPropertyIndexAgreesWithBruteForceTwin` |
| 24 | Ingest pre-encoding is byte-identical to the store's own encode. | `TestIngestPreEncodedVsDisabledEquivalence` |
| 25 | A store zero value or closed store fails closed with `ErrStoreClosed`. | `TestBadgerStoreZeroValueLifecycleReturnsStoreClosed` |
| 26 | A store read snapshot, kept across many entities in any order, answers every read as the store's method (badger, sharded, tiered). | `TestReadSnapshotParityAcrossEntities` |
| 27 | The listing page doors hand `fn` exactly `ByLabelAndProperties`' matches (the value-list door: `ByLabelAndPropertyValues`' matches carrying every fixed pair) with `NodeEffectiveTimelines` at the pin, in any page size; a candidate is only a candidate. | `TestForEachNodeEffectiveByLabelAndPropertiesMatchesComposition`, `TestForEachNodeEffectiveByLabelAndPropertiesChecksTheRow`, `TestForEachNodeEffectiveByLabelAndPropertyValuesMatchesComposition` |
| 28 | A node's stored-size read lists exactly the rows `History` reads (plus the current row), with the stored value lengths. | `TestNodeStoredSizesMatchHistory`, `TestNodeStoredSizesBytesAreTheStoredValues` |

---

## Decision records

- **ADR-0006 Ingest pipeline.** Prepare (validation, encoding, ID mint) runs in parallel on producer threads; one
  applier per graph applies groups in order through the ordinary batch path, so every batch invariant holds.
  Apply owns `TxFrom`, LSNs, hashes, events and unique arbitration. Concurrent mode applies on the caller thread
  under the standalone locking discipline.
- **ADR-0007 Sharded store.** Slot topology routed by the ID's node field (section 5).
- **ADR-0008 Retention.** Whole expired event shards are dropped as files when they hold only the purged label,
  the change-log is off and the boundary is a `PurgeByAge` instant above 0 (never the hot shard); any other shard
  is purged row by row.
- **ADR-0010 Foreign endpoints.** A relationship may name an end node on another machine (`AddByIDForeignEnd`,
  sharded store only).
- **ADR-0011 Column segments** (memory store, `Config.RelSegments`; S1-S3 shipped v4.37-v4.40, S4 merge, S6 and S7 open). Bulk relationship types
  declared by the consumer are stored as immutable column segments (CSR adjacency, bit-packed integer pages,
  dictionary or plain string columns, SHA-256 group roots) instead of one row per relationship, within a RAM
  budget (default 256 MiB) and optionally as sealed files (`SegmentDir`). `ScanRelSegments` reads them column-wise.
- **ADR-0012 Three storage volumes and a global index** (tiered; designed 2026-10-23; built in
  steps: 1 in v4.76.1, 2-8 in v4.78.0, the owner index in v4.81.0; step 10 is parked, docs/CHANGELOG.md § Folded
  from tasks/todo.md).
  - *Volumes.* A volume is a directory on a device: `hot` = `DataDir` (fast NVMe), `warm` = `Config.WarmDir` (SSD),
    `cold` = `Config.ColdDir` (block devices). Tier (catalog state) and volume are separate: rotation flips tiers at
    once, as today; a shard's volume follows its tier later, through the mover. Placement: `meta/` and the hot shard
    only on hot; the reference shard on hot or warm (`Config.ReferenceVolume`; never cold: every commit and every
    unique check reads it); the archive on any (`Config.ArchiveVolume`); event shards on any; a future global index
    only on hot. The catalog entry carries `Volume` (`""` = hot, `"warm"`, `"cold"`), resolved through the config at
    open, so a remount needs no catalog edit and a fourth volume needs no format change.
  - *A cataloged shard whose directory is missing fails the open* (`fs.ErrNotExist`); badger would otherwise create
    an empty shard and reads would answer "not found" (step 1). `ListShards` reports each shard's volume, directory
    and bytes on disk (step 2). *The config maps the volumes* (`WarmDir`, `ColdDir`, each its own directory;
    `ReferenceVolume`, `ArchiveVolume` for a new store's reference shard and archive), `New` fails when a cataloged
    shard's volume is not mapped, and no shard is made under a missing volume root (an unmounted device) (step 3).
    `tiered.Store.MoveShard(ctx, name, volume)` moves an event shard (step 4 closed, step 5 open): the copy keeps
    sparse files sparse (an all-zero 1 MB chunk is skipped), the shard's checkouts wait on its move gate, an open
    shard closes once its pins drain (flushing and syncing what a durable group holds: durable earlier, never later)
    and a warm one reopens from the new volume (demoted to cold if it cannot). `DurableFlush` and the listing never
    wait for a move: they pin the shard while it is open and skip it once closed. `ctx` or `Close` stops a move
    before its catalog save; a retention drop of a moved shard removes it on its volume. Each idle-sweep tick moves
    one shard a step down to its tier's volume (or the next faster one mapped), the oldest first, a shard whose last
    move failed after the others; a shard on a slower volume stays; `IdleTimeout` defaults to 5 minutes when a
    volume is mapped (step 6). `tiered.MoveShardOffline` moves the reference shard or the archive of a closed store,
    holding badger's directory lock on the reference shard for the move (step 7). `ShardInfo.ColdOpens` counts each
    lazy open of a closed cold shard, so a read's cold opens show as the difference around it (step 8). During
    the copy, reads go on from a read-only handle on the source; writes wait (MOVEREAD, v4.78.2).
  - *The mover* (one, for any event shard and any volume pair; one move per idle-sweep tick, or `tier.API.MoveShard`):
    a closed shard is copied file by file (byte-exact, fsync of files and directory) into
    `<volume>/events/<name>.moving-<nonce>`, renamed, the catalog saved with the new `Volume` (the commit point), then
    the source removed. An open (warm) shard is first quiesced: the mover waits for its pins with the gate open and
    takes the gate once none is held (Pins and gates, above), the shard closes (flushing), moves as above and reopens. MOVEREAD: once the shard is closed the mover opens a
    read-only handle on the source, and every checkout that only reads (`checkoutStoreReadOnly`, the read routings
    `shardForNodeIDRead`, `shardForRelIDReadWithArchive`) pins it instead of waiting; checkouts that may write
    (`checkoutStore`, `checkoutStoreForRead`) still wait. Before the source is removed (after the catalog save) or
    reopened writable (a stopped move), readers keep the handle until none holds it, then it is withdrawn, new reads
    wait for the move, and it closes. A `DurableCommit` group needs no exclusion: the close
    syncs the writes it holds, and its `DurableFlush` pins or skips the shard instead of waiting.
    At open, orphans are removed by the catalog's word (`*.moving-*`; a copy on a volume the catalog does not name).
    The mover never fails the store: errors are logged and retried. The reference shard and the archive move only
    offline (`MoveShardOffline`).
  - *One-way door.* A catalog with a shard off the hot volume (the first move, or a new store with its reference
    shard or archive off hot) carries the entry `__format__` (kind `catalog/2`, no path); every v4 release before the
    volume minor refuses such a store at open ("invalid path") and writes nothing (checked with v4.77.2). A store
    that never left the hot volume stays byte-identical.
  - *Failure per volume.* SSD down: warm shards' reads and writes fail, hot writes and the reference shard (on NVMe)
    continue. Block device down: cold reads fail per read. `New` fails closed when a warm shard cannot open.
  - *Global index* (`DataDir/index/`, a badger on the hot volume; keys only, never rows): unique-key postings
    `(label, key, value) → ID`, label/property postings, and an owner map for relationships off their mint shard. A
    move changes nothing in it (postings name IDs, the catalog names volumes). Write order: posting first, row
    second, every read checks the row, so a crash leaves at most a dangling candidate, never a lost key. At open it
    replays each open shard's change-log above its watermark (requires `ChangeLog`); a full rebuild is an admin door.
    About 55 B per posting on NVMe and one more fsync per commit group. Its unique-key slice lets a keyed label be an
    event label (the key stays on NVMe, the row moves with its day), which shrinks the reference shard; built only on
    a measured need after ai-soc's data cleanup. Slice 1 built (UNIQIDX, v4.81.0; the maintainer 26 Oct, shaped by ai-soc): the
    unique-key owner index, `(label, key, value) -> ID` under `DataDir/index`, kept by core under its value locks
    (claim before row; readers check the claimant's row, so no replay and no change log needed); a claim and a day
    entry wait in a pending set in RAM, read first by every lookup and by-start read, until the next shard flush
    writes them as one write batch before its rows and syncs the index when the rows become durable
    (`badger.Config.BeforeFlushRows`, `syncOwnerIndexBeforeRows`): one batch per flush, not one transaction per
    entry (RHO-1019); every other door of the index (declare, drop, seed, ready, clear, close) writes the set first,
    and a failed batch keeps it and fails the flush. Lock order `ownerIdxMu`, the index's `mu`, `syncMu`, the set's
    lock (a leaf); a shard's flush lock comes before `syncMu`. Measured: about 18 B a key on
    disk; a hit 2.3-3.1 us however many shards; a keyed create in a transaction 19 us against 12 us on the reference
    shard without SyncWrites. UNIQUELOOK (ai-soc, 3 Nov: 21.3 s CPU in 2-3 property
    index seeks per edge) widens it to every UniqueCurrent key: tiered reference labels in the same index, plain
    badger under its own key byte `0x10` (`badgerstore_owner_index.go`), claims buffered with the rows they back so
    a flush carries both; GetOrCreateByKey and the create-time check read one claim and one row at any depth on a
    store or label without time shards (`ownerIndexAnswers`, `unique_owner_index.go`), DepthAll only for an event
    label. Writers that bypass the kernel (batch pre-check, cascade, replica apply, import) claim too
    (`claimOwnerIndexForRow`); the seed checks each value under its value lock and keeps only a backed claim, pages
    the label 10,000 rows at a time and logs progress at least every 60 s; an open seeds a constraint left without
    a ready index once, and a seed that finds two holders logs and leaves the index unready. The first declaration
    raises marker 16 (tiered: on the reference shard, whose flushes sync the index first like the event shards'),
    after the constraint's validation, so a refused `CreateUnique` raises nothing. UniqueForever keeps its ownership
    map.

- **ADR-0013 Valid-time placement** (TIERCLOCK; designed 2026-10-29 for ai-soc's full a production-sized dataset archive, 33 valid days,
  revised the same day after an independent review; built in v4.98.0 except the retention watermark, step 3). *Problem.*
  Placement and tiering follow the wall clock: core mints every ID from its generators before any store call, an
  event entity lives in the shard whose window holds its ID's time (no window: the hot shard), rotation and the
  `ColdAfter` demotion compare `time.Now()`, and `New` opens the hot shard for the wall-clock window. A replay of 33
  days in a few wall hours therefore lands in one hot shard that never rotates (122 M hot checkouts,
  none warm or cold), so every per-shard RAM structure (existence sets, TemporalIndex, value dictionaries, history
  idTables) grows with the whole archive instead of the open days; late data (ai-soc: 24 h) lands in today's shard.
  Live data hides it: wall time is close to valid time. Everything below is behind one option, `MintAtValidFrom`
  (tiered; default off), plus `Config.Clock`; with both off, behaviour and bytes are unchanged.
  - *Decision: the ID carries the valid day* (ai-soc's option a). Rejected, option b (route by a shard key beside
    the ID): a read by ID carries no key, so it needs an ID -> shard map and one more lookup per read.
  - *The store mints, not core.* Core mints before it knows a shard, and the catalog's windows are not calendar
    windows without the option (rotation cuts the old hot shard at the moment it runs). So with the option on, core asks the
    tiered store for event IDs (a store capability, as `PutNodeGeneratedID` already carries a minted ID): the store
    classifies the label (reference nodes keep today's generator), maps the instant to its catalog window and mints
    there. An event node's instant is its `ValidFrom`; an untimed node (no `ValidFrom`, or the untimed axis's
    literal 0) takes `Clock()`. A relationship lives with its start node, and a lookup by rel ID probes the
    reference shard, the archive, the ID-time shard, then every other shard (cold ones too), so an event
    relationship is minted inside its start node's window: at its `ValidFrom` when that falls there, else at the
    window's next free ID; a relationship on its mint shard (reference start node, `RelsByMint`) at its
    `ValidFrom`. Minting needs only the catalog, never a shard open.
  - *Calendar windows and rotation.* With the option on, windows are calendar windows (`ShardWindow` aligned in
    `ShardWindowLocation`) and never overlap: rotation makes the window holding `Clock()` hot (creating its shard, or
    promoting it when data reached it first) and ends the old hot shard at its calendar end, not at the rotation
    instant; a clock jump over several windows leaves them without a shard until data reaches them; `New` picks
    the hot window by `Clock()` too (after a crash mid-replay the host's clock, not the wall's). A manual rotation
    inside a window (`RotateHotShard`, `ForceRotate`) is refused with the option on: it would cut a window under
    rows already minted past the cut. `Clock` must be monotonic; a step back is ignored. Idle close and access
    stamps keep the wall clock: they measure real idleness.
  - *Uniqueness.* The valid-time IDs use one node field reserved for them, the highest (31): with the option
    `graph.New` fails closed when a generator of its own would draw it (`SnowflakeNodeID` 15, whose pair is 30
    and 31, or `IngestLanes` above 29), and `sharded.Store`, whose slots must cover every minting field, opens
    badger shards only, so it has no such option. Per window the store keeps one high cursor for nodes and relationships alike (a
    value is never handed out twice, to either kind) and mints `max(instant, high + 1 step)`;
    when that would leave the window (instants crowding its last microsecond, or relationships placed at the next
    free ID) a low cursor walks down from the window's lowest ID; a window fills only when both meet (86.4 G
    microseconds x 1,024 steps a day). One mutex per window serializes its mints (producer lanes share it; a mint
    is a few comparisons). IDs are unique per store, as today's are per generator field.
  - *Restart and crash.* No ID may be handed out twice, also not one the host received before a crash lost its row
    (the wall-time generator never reuses one: its clock moved on). The cursors are leased, like badger's
    `Sequence`: the lease ends live in the reference shard's meta (always open and durable, beside the change-log
    watermark and the commit floor), keyed by window start, synced before any ID of a lease is returned. A
    lease extension doubles the last one, from 1 M steps (about 1 ms of valid time) up to an hour and half the room
    left in the window (VTLEASE, v4.105.8), so a time-ordered stream syncs a few dozen leases per window, not one per
    new millisecond. A clean `Close` saves the exact cursors; a restart starts each cursor at its lease end, so a
    crash skips at most an hour of a window's IDs (placement only: the stored ValidFrom answers every read). A window's lease keys (`vtmint/` on the reference shard) are never reaped, not by a retention drop either, and `Clear` keeps them.
  - *A window without a shard is made on demand* (with the option on only; off, a concrete ID with no window still
    goes to the hot shard, as imports and replicas do today). The write path makes it under the lifecycle gate and
    `ts.mu.Lock`, saving the catalog before the topology changes (rotation's discipline); reads use a non-creating
    lookup and answer not-found. Its tier follows the clock (warm if it ends after `Clock() - ColdAfter`, else
    cold); it is made on the hot volume and the mover takes it to its tier's volume. Late data needs `ColdAfter`
    above the lateness plus one window (ai-soc: 24 h, day windows: 2 days or more): its day is then still warm.
  - *Relationship writes into cold days.* A relationship write pins its endpoints through the read checkout, which
    opens a cold shard writable and closes it again at check-in unless `MaxOpenColdShards` has room: every edge
    from an older-than-`ColdAfter` start node pays an open (~28 ms) and a close. Designed, not built:
    the option would require `MaxOpenColdShards > 0` (today `New` only clamps a negative value to 0), and the endpoint
    checkout of a write would keep the handle for the idle sweep.
    ai-soc (30 Oct): its edges run between long-lived entities and the event is the edge, but every label it
    writes is a reference label and `RelsByMint` is on, so each edge is minted at its own `ValidFrom` and placed
    on that day's shard, with no cold write. Its event-class start count is 0 by construction. Widening
    `RelsByMint` to event-class starts is therefore not pursued. For such a host the event shards hold edges
    only, so step 3's on-demand window shard serves the `RelsByMint` write first.
  - *Aborted retention drops.* One exit restores routing and releases the name after any failure before the
    catalog removal commits; a failed rollback reopen leaves the shard cold in memory so its next read retries
    opening it. After commit the result includes the purged IDs even if directory removal fails; that error is
    logged and the name stays reserved. New names also check the three volume paths, so an uncataloged directory
    left across restart is never adopted as new data. Creation refuses an existing chosen directory before opening
    badger. Cross-shard residue already swept on a failed attempt remains swept; a retry finishes the purge.
  - *Retention (watermark designed, not built: step 3).* With the option, `ByAge` purges by valid day: the ID's time is the valid day, by design the
    same immutable field it reads today. The design: the catalog keeps a watermark, the largest `before` of any `ByAge` run
    (shard drops and row purges alike), set in memory and saved before a drop unlinks its shard; a write whose ID
    falls below it would be refused with `ErrWindowDropped` (named, so the host can count its too-late records), checked
    under `ts.mu` where on-demand creation runs, so a write cannot remake a shard a drop is removing. The field
    would raise the catalog's format sentinel (an older release refuses the catalog rather than dropping the field).
  - *Consequences.* The ID's time lies within the entity's valid day; it equals `ValidFrom` only for data minted in
    valid order (a record behind the window's cursor takes the cursor). It is also `idlayout.MintInstantMillis`,
    the last fallback of an entity's start time and of `tkg_created_at`: that fallback becomes the valid day.
    ID order within a window is mint order on the cursor, not arrival order across windows; nothing orders by ID
    as arrival (the change log orders by LSN, `TxFrom` comes from the commit clock). The snowflake epoch (2026-01-01
    UTC) and the end of the 48-bit microsecond field (2034-12-02 19:29 UTC) bound it: a `ValidFrom` outside is
    refused with `ErrValidFromOutsideIDRange` (a reference or archived start's relationship mints at the clock, v4.98.3) (ai-soc's a production-sized dataset, a second production-sized dataset and XE data lie after the epoch; a customer
    backfill before 2026 is a later decision). `RelsByMint` falls back to the reference
    shard when the mint shard is cold; with the option it uses the window's shard, made or reopened.
  - *Steps.* 1 calendar windows and `Config.Clock` (rotation, demotion, `New`), manual rotation refused under the
    option (v4.98.0); 2 the store's minting capability with the reserved field, windowed cursors and leases in the
    reference shard, used by every generated-ID create in core (v4.98.0); 3 on-demand window shards (v4.98.0; a retention drop keeps its shard's name and directory
    until the directory is gone, so a late write into the day makes a new one), the retention watermark and
    `ErrWindowDropped` (deferred: ai-soc makes no retention calls, so it would never fire; when built, keyed per
    node label and per relationship type, since `ByAge` purges run per label and per type, and never tied to
    `ColdAfter`); 4 (v4.98.0) a replay test
    of 33 synthetic days (shards = days, open shards bounded by `ColdAfter`, resident sets flat) and ai-soc's a production-sized dataset
    replay as the measurement.
- **COLDEDGE flat adjacency (on hold, not built).** An untyped adjacency read of a reference node with `RelsByMint` opens every event shard
  of the depth that has rows (`forEachMintShard`), though few hold its legs; a typed read opens only the closed shards sealed
  with that type (CUTCOST, `forEachMintShardCharged`). The opens are read-only: 30 cold shards holding rows,
  2.9 s to about 0.5 s a call (one run). Build a per-node shard list only if ai-soc's run still shows them dominating. Then: walk
  0x05, 0x06 and 0x0D, because a deleted rel's legs live only in 0x0D; keep an endpoint unless its ID's time lies in the shard's
  window, because a reference filter would drop archived and deleted nodes that still fan out; build lazily on a shard's first
  probe, not under `shardMu` at close; store append-only `(node|shard)` keys in the global index, reaped on a shard drop. The
  list may name too much, never too little. A hub with legs every day still opens every day: only a time bound on the read
  (TIMEWINDOW) answers that. ai-soc's run of 5 Nov on a production-sized dataset shows 0 cold opens, so it stays unbuilt.
- **Label and type doors skip sealed shards without them** (REFFANOUT). A cold shard's sealed counts (`shardCounts`)
  say how many current nodes of each label and rels of each type it holds; a label or type door skips a shard sealed
  with none (`eventShardsWithLabel`, `eventShardsWithRelType`), so a reference label's listing opens no cold shard.
- **A relationship read by ID skips sealed shards whose ID range misses it** (Sigma the maintainer-S7). The sealed counts also
  carry the lowest and highest relationship ID the shard holds a current or history row of (`BadgerStore.RelIDRange`,
  four seeks; catalog `rel_ids`, `rel_id_lo`, `rel_id_hi`, `rel_id_none`), dropped with the seal before a write opens
  the shard. The by-ID route, the row probes and every relationship history walk (history, versions, stamps, presence,
  temporal meta, truncation, the caller-ID create probe) skip such a shard, so a deleted relationship, which has no
  current row anywhere, opens only the shards whose range holds its ID: under `MintAtValidFrom` its own day. `Close`
  now seals its open cold shards too (the idle close always did). A shard sealed before the range existed has none and
  is still opened, once; its next close records it.
- **A change-feed pull skips sealed shards with nothing after its cursor** (RHO-1013). The sealed counts also carry
  the highest change-log LSN the shard holds (`BadgerStore.ChangeLogHighLSN`, the persisted one at open raised by
  every LSN it mints; catalog `log_lsn`), dropped with the seal before a write opens the shard. The feed's merge
  leaves out a closed shard whose LSN is at or below the cursor, so a tail reading new records opens only the shards
  that hold them. A shard sealed before the LSN existed (a catalog of v4.107.25 or earlier) has none: the first pull
  opens it read-only, and that handle's close records the LSN its open read from the shard's log (the handle wrote
  nothing, so the seal still holds), so the next pulls pass it over (`TestChangeFeed_CatalogWithoutLogLSNLearnsIt`).
  A writable shard whose records all lie at or below the store's dropped floor drops its log keyspace before the seal
  and seals 0 (RHO-1018, `TestTieredDaySealedAfterTheConsumerPassedHoldsNoLogKey`).
- **Label membership enumerations skip sealed shards without former members** (Sigma the maintainer-S7). The sealed counts also
  carry the label tokens the shard holds former members of (`BadgerStore.FormerLabelTokens`, the lazily built
  membership sidecar's non-empty sets, or a seal's own walk of the history rows; catalog `former_labels_known`,
  `former_labels`). `ForEachLabelTxMember(Metered)` skips a sealed shard without the label, and
  `LabelTxMembersOf` one without a current or former member. Skipping by `RefLabels` alone would be unsound: an event
  node can carry a reference label as a secondary label. A background close (idle sweep, open-handle cap, handle sweep,
  move, `Close`) of a shard whose set is unknown builds it (`BuildFormerLabelTokens`: one scan of the history rows by
  the sidecar's rule into a set of tokens, no member kept; § 5); a close on a read's or a write's path does not: it leaves the entry not settled, and the handle
  sweep's build step records the set (§ 5, a cold shard's derived state). A reseal after a read-only open keeps the
  catalog's set. So a shard that went cold while open for writes is sealed with its set, and pinned scans of a
  reference label open none with no warm-up.
- **A closed shard proven empty is not opened by any read or probe** (COLDEDGE, EMPTYBYID). The `noRows` mark (set when
  a shard closes holding no row, saved in the catalog, cleared and saved before a write opens the shard) takes the shard
  out of every fan-out (`eventShardsToRead`) and out of the probes for an ID. A read of an ID the shard's window owns
  asks the hot shard instead (`readableOwner`, the route of an ID no window covers): node and relationship by ID, history,
  stamps, adjacency and the batched forms; a batch of relationship IDs and `LendRelationshipsSorted` leave those IDs
  pending for the other shards, so a relationship minted in the window but stored on its start node's shard is still found.
  The create-existence probes of a reference node and of a relationship ID read, so they skip it too. A write that
  changes only a row its ID already has (an update, a delete, a label change, a history trim, an endpoint a relationship
  create must find: `routeExisting`, the `shardFor…IDExisting` doors) takes the same route: a closed shard proven empty
  holds no such row, so the write answers its own miss (`ErrNodeNotFound`, `ErrRelNotFound`) from the open hot shard and
  neither opens nor wakes the shard (a relationship stored on another closed shard is still found by the probe of the
  other shards, and that shard opens). A write that may store a row under the ID (a create, a history version through
  `PutNodeVersion` or `PutRelVersion`, an ex-adjacency leg) is `routeWrite`: it opens the shard and wakes the mark,
  saved before the write, and the doors that name the ID route to the woken shard again.

- **ADR-0014 Whole-row replace** (WHOLEROW; designed 2026-10-31 for sigma-tkgd's paged-row writer, which rewrites a
  grown page row whole as one version with its full validity and reads it by `TxPin` plus the current row; shipped in
  v4.100.0). *Problem.* A page row is closed (its end is known) and grows: its end
  moves later, its start may move earlier, or only its properties change. Every update door refuses one of these:
  `ErrAlreadyClosed` on a closed row, `ErrValidFromBeforePrevious` on a start at or before the previous one, a
  bare `tkg_valid_to` is a close (one per version), and `UpdateInPlace` rewrites the row with no new `TxFrom` and no
  history row, so a pin before it reads the rewritten row. `SetNodeVersionInterval` is a patch split along the old
  pieces, so a pin after it still reads several rows for one page.
  - *The door.* `g.Nodes().ReplaceVersion(ctx, id, props, validFrom, validTo)` (`GraphTx.ReplaceNodeVersion` the
    twin; no batch, ingest or `WithTx` twin, no relationship mirror) replaces the node's current row whole: `props`
    is the new version's complete property set (not a patch; shadow `tkg_*` keys are refused, limits as a create),
    `validFrom` the new start (a claim: on the legacy axes 0 is unset and `ErrInvalidTimeRange`), `validTo` the new
    end (the axis's open end, 0 on the legacy axes, for an open row; a closed end must follow the start, else
    `ErrInvalidTimeRange`). Any relation to the current version is accepted: a closed current row, an equal, earlier
    or later start, a grown, shrunk or opened end, a change of properties alone. A call that changes nothing
    (equal properties and validity) writes nothing and returns the current row; an unclaimed start is not equal to a claim at the same instant (the claim fixes a start that otherwise follows the row's `TxFrom`), so that call writes a version. The node must be listed (below),
    live (`ErrNodeNotFound`, a deleted ID also `ErrEntityDeleted`) and under `math.MaxUint32` versions.
  - *Listing.* `Config.ReplaceVersionLabels` names the labels whose nodes the door may replace; a node whose primary
    label is not listed is refused with `ErrReplaceVersionNotListed`, nothing written. The door relaxes the one
    start rule for these nodes only; every other label's reads and writes run unchanged code.
  - *Stamps.* The new row takes the next version of the chain (`nextNodeVersion`: one above the highest version,
    history included), `TxFrom = UpdatedAt` = the commit clock moved past the current row's belief (`supersede`'s
    tx rule, so the superseded row's `TxTo` never precedes its `TxFrom`), `ValidFrom`/`ValidTo` exactly as given,
    `PrevHash` the current row's hash (the chain verifies). The current row moves to history with `TxTo` at that
    instant: the old belief is kept, not rewritten. The write is the ordinary update seam,
    `ReplaceNodeWithHistory`, in every backend: property index entries (sigma's `ov_k`, `ov_h<mask>`), the label,
    temporal and tx-membership indexes and the valid-end entries (a listed entry is written unknown again with the
    row, `maintainPropertyIndexesUpdate`, and never lowered, since the new `TxFrom` is not below the old) follow
    the new version in the row's own batch. Unique constraints and the unique-key owner index are enforced as by
    `Update`, under the entity lock and the value stripes.
  - *What reads show.* Record doors (`NodeAsOf`, `QueryOpts.TxPin`, index reads at a pin) answer the newest row
    recorded by the pin (`storeutil.SelectAsOfWithCurrent`): at or after the replace that is the new version alone,
    with its full validity and its `TxFrom`; before it, the old row as before (its `TxTo` hides nothing: superseded
    is not retracted). The state doors and the effective timeline resolve the chain by own bounds once it no
    longer tiles (an earlier or equal start): at every valid instant the new version covers, the newer belief wins;
    the older version answers only valid instants the new one does not cover, before the new start when that is
    later than the old (the old belief ends at the new start, `supersessionCaps`), and after the new end only when
    the new start is earlier than the old; with an equal or later start the old belief answers nothing past the new
    end. A replace that covers the old interval (sigma's: equal or earlier start, equal or later end) therefore
    leaves nothing older at any pin at or after it, on the record doors and the timeline alike. A correction that
    shrinks the range excises each piece of the current range the new one leaves, in the same transaction, excises
    first, then replaces: the timeline then matches the record doors in every shape, at 2 to 4 rows per correction.
    The other order is refused when nothing answers a piece any more (`ErrNoVersionValidAt`), and the transaction
    rolls back whole. A later close of a row replaced at an earlier start follows the same rule: closed in place
    the older belief answers past the close on the timeline, an excise of the tail alone leaves the record doors'
    row open; excise and replace in one transaction closes both. Sigma reads record doors only.
  - *Compaction and retention.* The superseded row is an ordinary history row: `CompactHistory*` folds it into a
    stub like any superseded version, after which a pin before the replace fails `ErrHistoryCompacted` instead of
    answering partially; retention purges by the ID's time and label, unchanged: a replace never moves a node, so on a `MintAtValidFrom` store a start moved to another day leaves the node on the shard (and under the retention day) of its ID, while every read answers from the row's stated validity; `History()` returns the chain in
    version order with the superseded row's `TxTo`.
  - *Crash.* One store call appends the current row, the history row and every index op as one op set to the write
    buffer, so a flush commits them in one badger transaction (`Txn.Commit`: one WAL record set ending in a finish
    entry, replay applies all or none, `memtable.go:433-530`) or one staged flush (FLUSHPART, `docs/badger.md` § 7
    rule 1): after a crash the node holds either the whole new version with its indexes or the old one, never a
    current row without its history row or an index entry naming a version that is not there. A standalone call is
    durable at the next flush, the `GraphTx` twin at `Commit` under `DurableCommit`, as for every write.
  - *The as-of owner walk.* Node and relationship point reads use the native owner when every history row is
    there. Tiered rechecks liveness after the walk; archived or split lives use the admitted whole-chain fallback.
    Sharded snapshots delegate to the immutable owning slot. One tally follows routing, probes, copies and decodes.
  - *Committed ordinary history.* Badger stores a transaction-time predecessor index only for strictly increasing
    versions whose closed transaction intervals join, without voids, tombstones or retractions. A disk proof
    records the first/last bounds, highest version and recovery generation. A selected row must match that proof
    and cover the pin. The proof, seek key and version alias are queued with the history mutation and share its
    atomic/staged flush; rewrites, deletes and trims invalidate the proof and remove that version's old keys.
    Pending/flushing history, unknown legacy chains and unsupported shapes keep the admitted resolver. There is
    no per-entity RAM mirror or read-time index build. Logical key/value cost is 52 bytes per indexed history row
    plus 51 bytes per entity proof, before Badger's own storage overhead. Store marker 18 prevents older writers
    from leaving a trusted proof stale. At reopen, only a newest clean-close image header, the current format
    marker and no leftover WAL preserve proofs. Otherwise a generation update is synced before any row read
    or new proof, including during WAL migration and staged discard. A constant prefix probe detects index
    keys even when a partial unsynced apply lost the format marker. Budgeted/readonly opens refuse required
    recovery before writing; writable budgeted opens also refuse missing writer-format or delta-anchor stamps.
    Full erasure removes proof, seek and alias keys even when recovery lost their corresponding history row.
    Clean reopen and as-of equivalence tests cover the indexed path and the conservative fallback.
    Budgeted whole-axis CAS uses the same proof's maximum version and last closed transaction stamp, so
    ordinary persisted heads need no history scan before comparison. Proof and generation share one fenced
    transaction; native reads cost two probes and 41 copied/decoded bytes, or 49 with a stored generation.
    Tiered reuses the admitted as-of owner route and its archive/split-life checks. CAS holds graph/entity
    locks across current read and proof; the optional bounds lookup does not itself freeze other owners.
    Unknown proofs retain the admitted metadata fallback. No new persisted data or per-entity RAM is added.
    Maintaining the proof has a measured write cost: with 512-byte properties and eight versions per identity,
    in-memory Badger append medians rose from 2.05 to 7.95 µs for nodes and 2.51 to 6.28 µs for relationships;
    allocated bytes rose from 4,216 to 4,800 and 5,059 to 5,467 per append. These are CPU/allocation measurements,
    not durable disk throughput or physical LSM write amplification.
