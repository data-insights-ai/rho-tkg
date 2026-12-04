# tkg/v4

> **Documentation rule:** never create a new `.md` file. Every fact goes into one of the files listed in [Documentation](#documentation) below; that list is the complete set.

[![CI](https://github.com/data-insights-ai/rho-tkg/actions/workflows/ci.yml/badge.svg)](https://github.com/data-insights-ai/rho-tkg/actions/workflows/ci.yml)

**Temporal Knowledge Graph v4** is an embeddable, pure-Go **knowledge-graph library** (not a
database), optimised for memory footprint and **bitemporality**, with audit-grade integrity:

- **Append-only, hash-chained version history** — nothing is ever overwritten;
  every update or delete appends a new version, and every version is
  SHA-256-chained to its predecessor.
- **Valid-time × transaction-time (bitemporal) queries** — ask "what did we
  believe as of last Tuesday" independently of "what was actually true on that
  date."
- **Named as-of marks** — give a durable name to a transaction-time pin
  (`TagAsOf`) so a documented knowledge state stays addressable by name.
- **A durable CDC change-log** — every committed mutation is recorded with a
  monotonic LSN, tailable for audit trails or point-in-time recovery.
- **Byte-exact log-shipped read replicas** — a replica reproduces the
  primary's rows verbatim (same hash, same version, same `TxFrom`), not a
  re-derived copy.

It is a **library, not a server**: no main binary, no network protocol, no
query language. Embed it in a Go process for graph storage, temporal history,
and integrity guarantees; layer your own query language or API on top.

The v4 API is stable per [docs/api.md § Stability and deprecation](docs/api.md#stability-and-deprecation); surfaces marked experimental there
(Replication Phase-1 helpers such as `Watch`, tiering, the sharded store) may still change in a minor.

## Install

```bash
go get github.com/data-insights-ai/rho-tkg/v4
```

## Quickstart

```go
package main

import (
	"context"
	"fmt"

	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
)

func main() {
	g, err := graph.New(graph.Config{}) // in-memory store by default — see Backends below
	if err != nil {
		panic(err)
	}
	defer g.Close()

	ctx := context.Background()
	alice, _ := g.Nodes().Add(ctx, []string{"Person"}, map[string]any{"name": "Alice"})
	bob, _ := g.Nodes().Add(ctx, []string{"Person"}, map[string]any{"name": "Bob"})
	_, _ = g.Rels().Add(ctx, "KNOWS", alice, bob, nil)

	people, err := g.Nodes().ByLabel("Person", graph.QueryOpts{})
	if err != nil {
		panic(err)
	}
	fmt.Println(len(people), "people in the graph") // 2
}
```

## Hero examples

### (a) Bitemporal read — belief state as of a named pin

<!-- Runnable twin: pkg/graph/example_asof_tags_test.go -->

```go
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
)

func main() {
	ctx := context.Background()
	g, err := graph.New(graph.Config{})
	if err != nil {
		log.Fatal(err)
	}
	defer g.Close()

	product, _ := g.Nodes().Add(ctx, []string{"Product"}, map[string]any{"price": 100})

	// Pin "everything committed so far" and give the pin a durable name.
	pin, _ := g.Temporal().NowTx()
	_ = g.Temporal().TagAsOf("q1-close", pin)

	// The price changes later — the pinned belief state does not.
	_, _ = g.Nodes().Update(ctx, product.ID(), map[string]any{"price": 140})

	// Reconstruct the belief state as of the named mark, weeks or years later.
	asOf, _, _ := g.Temporal().ResolveAsOf("q1-close")
	asOfNodes, _ := g.Temporal().NodesAsOf(asOf)
	for _, n := range asOfNodes {
		if n.ID() == product.ID() {
			fmt.Println(n.PropertiesMap()["price"]) // 100, not 140
		}
	}
}
```

### (b) Version-chain integrity + time travel

<!-- Runnable twin: pkg/graph/example_temporal_test.go -->

```go
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
)

func main() {
	ctx := context.Background()
	g, err := graph.New(graph.Config{})
	if err != nil {
		log.Fatal(err)
	}
	defer g.Close()

	acct, _ := g.Nodes().Add(ctx, []string{"Account"}, map[string]any{"balance": 100})
	t0, _ := g.Temporal().NowTx() // the transaction instant of the Add

	_, _ = g.Nodes().Update(ctx, acct.ID(), map[string]any{"balance": 250})
	_, _ = g.Nodes().Update(ctx, acct.ID(), map[string]any{"balance": 400})

	// Every version is hash-chained to its predecessor; a tampered or
	// corrupted row breaks the chain and VerifyNodeChain reports it.
	ok, err := g.Hash().VerifyNodeChain(acct.ID())
	if err != nil || !ok {
		log.Fatal("hash chain broken")
	}

	// Time travel: read the balance as recorded at t0 — before either
	// update — with no special "history" API required.
	asOfT0, _ := g.Temporal().NodeAsOf(acct.ID(), t0)
	fmt.Println(asOfT0.PropertiesMap()["balance"]) // 100
}
```

### (c) Change-feed tail with a resume LSN

<!-- Runnable twin: pkg/graph/example_changefeed_test.go -->

```go
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
)

func main() {
	ctx := context.Background()
	// SyncWrites makes every mutation (and its change-log record) durable
	// before the call returns — simplest way to read your own writes here.
	g, err := graph.New(graph.Config{BadgerInMemory: true, ChangeLog: true, SyncWrites: true})
	if err != nil {
		log.Fatal(err)
	}
	defer g.Close()

	_, _ = g.Nodes().Add(ctx, []string{"Order"}, map[string]any{"status": "placed"})
	_, _ = g.Nodes().Add(ctx, []string{"Order"}, map[string]any{"status": "shipped"})

	// Resume from the last durable checkpoint (0 on first run).
	// AppliedLSN / SetAppliedLSN (and Watch below) are experimental
	// (docs/api.md, Stability and deprecation); ForEachChange is stable.
	resumeLSN, _ := g.Replication().AppliedLSN()

	_ = g.Replication().ForEachChange(resumeLSN, func(rec store.ChangeRecord) bool {
		fmt.Printf("lsn=%d tag=%v\n", rec.LSN, rec.Tag)
		resumeLSN = rec.LSN
		return true // keep tailing
	})

	// Persist the watermark so a restart resumes exactly here, not from LSN 0.
	_ = g.Replication().SetAppliedLSN(resumeLSN)
}
```

#### Watching changes

For a long-lived consumer, `g.Replication().Watch(ctx, fromLSN)` returns a Go
`iter.Seq2` that live-tails the change-log instead of one bounded batch: it
polls with ctx-aware backoff (25ms up to a 500ms cap) while idle, resets on
every record, and stops cleanly on `ctx` cancellation or a `break` — no manual
resume loop required. See
[`pkg/graph/example_watch_test.go`](pkg/graph/example_watch_test.go) for a
runnable example.

## Features

| Feature | What it gives you |
|---|---|
| Bitemporal queries | Valid-time × transaction-time point/interval queries (`NodeAtTx`, `NodesAsOf`, `NodeAt`, `RelsDuring`, …) and an entity's whole valid-time state at a pin in one call (`NodeEffectiveTimeline`, `ForEachRelEffectiveByType`); the plural `NodeEffectiveTimelines` / `RelEffectiveTimelines(id, pins)` answer many pins from one chain walk |
| Append-only version history | Every update/delete keeps prior versions; stored rows are never mutated |
| Hash-chained integrity | SHA-256 chain per entity; `g.Hash().VerifyNodeChain`/`VerifyRelChain` detect tampering or corruption |
| Named as-of marks | `TagAsOf`/`ResolveAsOf` give a durable name to a transaction-time pin |
| Transaction-time backfill | `AddWithTx`, `UpdateWithTx` and `DeleteWithTx` record a create, supersession or ending at a caller's transaction instant (re-ingest of a documented historical knowledge state), gated by `Config.AllowTxBackfill` and refused with `ErrTxOrder` when the instant does not follow the entity's chain |
| CDC change-log | Durable ordered op-log (`Config.ChangeLog`) with monotonic LSNs; tail via `g.Replication().ForEachChange` |
| Byte-exact read replicas | `Config.ReadOnlyReplica` + `ApplyChange`/`ApplyChanges` reproduce a primary's rows verbatim (Phase 1: log-shipped bootstrap + tail; orchestration/failover automation is external) |
| Delta backups | `g.IO().ExportSince`/`ImportMerge` ship and replay only what changed since a cursor |
| One-call backups | `g.IO().BackupTo`/`BackupDeltaTo` write deterministic, LSN-named backup files; `graph.RestoreInto` replays a full+delta set — see [Backups](#backups) |
| Property, temporal, and vector indexes | Property equality/range lookups, high-frequency temporal buckets, and k-NN vector search — approximate HNSW by default, with an exact brute-force escape hatch (`VectorIndexOptions.UseBruteForce` via `g.Index().CreateVectorWithOptions`) |
| Encryption at rest | `Config.EncryptionKey` (AES-128/192/256) encrypts every Badger-backed shard; requires `BlockCacheSize`/`IndexCacheSize` > 0 (validated at `New`, never a Badger panic) |
| Transactions & batches | `g.Tx()` (serialized against other transactions; write-through with compensating rollback — not isolated from concurrent standalone reads/writes, see [architecture](docs/architecture.md#transaction-isolation--what-v4-actually-guarantees)) and `g.Batch()` (bulk ops, atomic against readers, with partial-failure reporting) |
| Unique constraints | `g.Constraints().CreateUnique` (current state) and `CreateUniqueForever` (a value is owned by its first holder forever), enforced on every node write door (standalone, tx, batch, ingest, interval rewrites) |
| Durable commit | `Config.DurableCommit` makes `Tx().Run`, `Batch().Run` (`BatchBuilder.Execute`) and the strong ingest applier return only after the group is on disk (`ErrCommitNotDurable` otherwise) |
| History compaction & retention | `g.Admin().CompactHistoryNodes`/`CompactHistoryRels` trim old versions behind a verifiable stub; `PurgeExpiredNodes` (gated by `Config.AllowRetentionPurge`) hard-removes the aged-out nodes of a label |
| Depth-bounded reads | `QueryOpts.Depth` (`DepthAll` default, `DepthWarm`, `DepthHot`) limits a read to the tiers it needs; `GetOrCreateByKeyOpts` is the Depth-bound get-or-create; `g.Admin().IsReferenceLabel(label)` tells whether a bounded read sees every node of a label (always true on single-shard stores) |
| Event bus | Sync/async hooks on every mutation, for building your own indexes or side effects |

## Backups

`g.IO().BackupTo(dir)` writes a full, LSN-named export, `g.IO().BackupDeltaTo(dir, since)` a delta (same wire format as `Export` / `ExportSince`), and `graph.RestoreInto(cfg, dir)` validates the whole chain before replaying it. Naming, chain rules and change-log requirements: [`docs/persistence.md`](docs/persistence.md#backups-one-call-ergonomics).

## Backends

| Backend | Package | Use it when |
|---|---|---|
| `memory.Store` | `pkg/graph/store/memory` | Tests, scratch graphs, no persistence needed |
| `badger.Store` | `pkg/graph/store/badger` | A single embedded on-disk graph, backed by Badger v4 |
| `tiered.Store` | `pkg/graph/store/tiered` | Time-sharded persistence at scale — three tiers (see [Tiered store](#tiered-store)) |
| `sharded.Store` | `pkg/graph/store/sharded` | EXPERIMENTAL — slot-topology persistence: N Badger shards routed by the snowflake node field. See [`docs/architecture.md`](docs/architecture.md) |

### Tiered store

Three tiers: a **reference shard** (long-lived labels named in `RefLabels`), **event shards** by time (hot, warm, cold) and an **archive**. `QueryOpts.Depth` (`DepthAll`, `DepthWarm`, `DepthHot`) bounds a read to the tiers it needs. Configuration (`ShardWindow`, `ColdAfter`, `SyncWrites`, `RelsByMint`, `AdjacencyIndexOnDisk`, `LabelIndexOnDisk`, `ValueThreshold` for large rows and `NoCompression` for uncompressed tables (see [`docs/badger.md`](docs/badger.md) section 6), per-shard cache sizes): [`docs/persistence.md`](docs/persistence.md#tiered-persistence-tieredstore).

## Module

```
github.com/data-insights-ai/rho-tkg/v4
```

**Go:** 1.26.9
**License:** Apache-2.0
**Dependencies:** [`rho-snowflake-2026`](https://github.com/bds421/rho-snowflake-2026) (IDs), [`msgpack/v5`](https://github.com/vmihailenco/msgpack) (serialization), [`badger/v4`](https://github.com/dgraph-io/badger) (persistence). The OpenTelemetry modules arrive transitively via Badger and are not in this library's call graph.

<details>
<summary>All 36 modules of <code>go list -m all</code> and their licenses</summary>

Every license is one of Apache-2.0, BSD-2-Clause, BSD-3-Clause, MIT, ISC (ISC: permissive, MIT-equivalent). Licenses were read from each module's LICENSE file in the module cache (2026-10-10); the module list and versions were re-checked against `go list -m all` on 2026-12-04 (badger v4.9.6, ristretto v2.4.2).

| Module | Version | License |
|--------|---------|---------|
| github.com/bds421/rho-mclock | v0.3.0 | Apache-2.0 |
| github.com/bds421/rho-snowflake-2026 | v1.3.2 | Apache-2.0 |
| github.com/cespare/xxhash/v2 | v2.3.0 | MIT |
| github.com/davecgh/go-spew | v1.1.1 | ISC |
| github.com/dgraph-io/badger/v4 | v4.9.6 | Apache-2.0 |
| github.com/dgraph-io/ristretto/v2 | v2.4.2 (rho's copy, `third_party/ristretto`) | Apache-2.0 |
| github.com/dgryski/go-farm | v0.0.0-20240924180020-3414d57e47da | MIT |
| github.com/dustin/go-humanize | v1.0.1 | MIT |
| github.com/go-logr/logr | v1.4.3 | Apache-2.0 |
| github.com/go-logr/stdr | v1.2.2 | Apache-2.0 |
| github.com/golang/protobuf | v1.5.0 | BSD-3-Clause |
| github.com/google/flatbuffers | v25.2.10+incompatible | Apache-2.0 |
| github.com/google/go-cmp | v0.7.0 | BSD-3-Clause |
| github.com/google/uuid | v1.6.0 | BSD-3-Clause |
| github.com/inconshreveable/mousetrap | v1.1.0 | Apache-2.0 |
| github.com/klauspost/compress | v1.20.2 | BSD-3-Clause |
| github.com/kr/pretty | v0.3.1 | MIT |
| github.com/kr/text | v0.2.0 | MIT |
| github.com/pmezard/go-difflib | v1.0.0 | BSD-3-Clause |
| github.com/rogpeppe/go-internal | v1.14.1 | BSD-3-Clause |
| github.com/spf13/cobra | v1.9.1 | Apache-2.0 |
| github.com/spf13/pflag | v1.0.6 | BSD-3-Clause |
| github.com/stretchr/testify | v1.11.1 | MIT |
| github.com/vmihailenco/msgpack/v5 | v5.4.1 | BSD-3-Clause |
| github.com/vmihailenco/tagparser/v2 | v2.0.0 | MIT |
| go.opentelemetry.io/auto/sdk | v1.2.1 | Apache-2.0 |
| go.opentelemetry.io/contrib/zpages | v0.66.0 | Apache-2.0 |
| go.opentelemetry.io/otel | v1.42.0 | Apache-2.0 |
| go.opentelemetry.io/otel/metric | v1.42.0 | Apache-2.0 |
| go.opentelemetry.io/otel/sdk | v1.41.0 | Apache-2.0 |
| go.opentelemetry.io/otel/trace | v1.42.0 | Apache-2.0 |
| golang.org/x/sys | v0.44.0 | BSD-3-Clause |
| golang.org/x/xerrors | v0.0.0-20191204190536-9bdfabe68543 | BSD-3-Clause |
| google.golang.org/protobuf | v1.36.7 | BSD-3-Clause |
| gopkg.in/check.v1 | v1.0.0-20201130134442-10cb98267c6c | BSD-2-Clause |
| gopkg.in/yaml.v3 | v3.0.1 | Apache-2.0 |

</details>

Each concurrent graph instance uses `Config.SnowflakeNodeID` (0–15) to keep
minted IDs unique; see [`docs/architecture.md`](docs/architecture.md#snowflake-ids)
for the full ID layout and epoch.

**Stdlib aliasing convention.** `pkg/graph/hash` and `pkg/graph/io` shadow the
stdlib `hash` and `io` packages. Inside those packages no aliasing is needed.
At any consumer site that imports **both** the stdlib package and the local
one, alias the **local** one with a `tkg` prefix (`tkghash` / `tkgio`) and
leave the stdlib import unaliased.

## Documentation

This list is the complete documentation set; there are no other `.md` files. Put a new fact into the file that owns its topic, rewrite in place, and do not add files.

| File | Owns |
|---|---|
| `README.md` | Overview, install, quickstart, features, backends, this list |
| [`docs/api.md`](docs/api.md) | API and core types: every door, `QueryOpts`, temporal queries, transactions, indexes, IO, admin; stability promise and deprecation ritual |
| [`docs/errors.md`](docs/errors.md) | Every public error sentinel and the doors that return it |
| [`docs/architecture.md`](docs/architecture.md) | How rho is built: layers, data model, IDs, time model, write doors and lock order, the four storage backends, [design invariants](docs/architecture.md#design-invariants) with the tests that pin them, decision records |
| [`docs/persistence.md`](docs/persistence.md) | Storage formats, wire format and key layout, durability, change-log, backups, upgrading a store |
| [`docs/badger.md`](docs/badger.md) | badger v4.9.6, read from its source: how it stores, writes and reads data, its costs (measured), its options, the rules rho follows when it uses it, its complete API (every exported symbol, section 8) and the badger features rho should integrate (section 9). Read it before changing any code that reads or writes badger |
| [`docs/query-planners.md`](docs/query-planners.md) | Planner statistics (cardinality, HyperLogLog NDV, bounds, timelines), index usability, staleness |
| [`docs/CONTRIBUTING.md`](docs/CONTRIBUTING.md) | Code and test rules (Rules digest), release checklist, review, fuzzing, benchmarks and lessons |
| [`docs/SECURITY.md`](docs/SECURITY.md) | Security policy and reporting |
| [`docs/CHANGELOG.md`](docs/CHANGELOG.md) | Every release, dated: what shipped and why |
| `tasks/index.md` | start here: every open item, one row each, with its topic file; how to use the tracking |
| `tasks/decisions.md` | binding decisions and open owner questions |
| `tasks/rho-memory.md` | open items of topic rho-memory: RAM per entity and per shard |
| `tasks/rho-proc.md` | open items of topic rho-proc: rho's gate, test flakes, release process |
| `tasks/rho-read.md` | open items of topic rho-read: read doors, meters, read cost |
| `tasks/rho-write.md` | open items of topic rho-write: write path, durability, purge, write rate and partitioned writers |
| `AGENTS.md` | Agent procedure, standing orders, commands, branch and release workflow |

Measurement data (`.txt`, `.json`) lives under `tasks/evidence/` (local, gitignored; only the folders a current doc, todo row or test cites are kept; older ones are in git history).
Removed files (old lessons, backlog, ADRs, evidence notes) stay readable in git: `git show 6e20157c:<path>`. `TestNoMDFileOutsideTheDocumentation` fails on any `.md` file this table does not name.

The optional, gitignored HANDOVER at the repo root is a reference for the latest local work.

## Tutorials

Progressive, runnable tutorials in [`tutorials/`](tutorials/), each a standalone `main.go`:

| Tutorial | Topic |
|----------|-------|
| `001_basic_graph` | Create nodes and relationships; query by label, type, ID and adjacency; delete with cascade (memory store) |
| `002_temporal` | Valid time and transaction time: create with a valid start, `Update` and `History`, hash chain verification, `NodeAt` / `NodeAsOf` / `NodeAtTx` reads, the effective timeline, shadow properties, transaction-time backfill (`AddWithTx`) |
| `003_badger_persistence` | On-disk Badger store (`graph.Config{BadgerDir}`): close and reopen; entities, label and type registries, counts, version history and its hash chain survive |
| `004_full_features` | Rich and nested properties, frozen rows and `DeepCopy`, refused value types, transactions (`g.Tx`), batches (`g.Batch`), a unique constraint and `GetOrCreateByKey` |
| `005_performance` | Memory store vs Badger in memory and on disk (write throughput, heap, disk); `Get` vs `Lend`; single adds vs `g.Batch` vs `g.Ingest`; property, temporal and vector (HNSW) indexes; read budgets (`store.WithReadBudget`) |

Run any tutorial: `go run ./tutorials/001_basic_graph/`

## Building & testing

Daily work: `make test-one PKG=…`, `make old`, and `make dev` after every edit and before every commit. Handoff
when `make check` passes. RH calls `make release` for a tag.

```bash
make                 # menu (default goal)
make dev             # gofmt check, go vet, go test -short ./... (Slow tests skip)
make test-one PKG=./pkg/... RUN=TestFoo
make old             # after new tests
make check           # task done / pre-push (= gate)
make release         # patch release (RH only)
```

`make race` and the tag's CI set `RHO_GATE=1` to include tests marked `testtier.Slow`.
With that variable unset, `make dev`, `make check`, `make test-one` and plain `go test -short` skip those tests.

If `TestChangeFeedRandom` goes red on the tiered store: run it with `-v` and keep the whole output, the line after
`--- FAIL` says which check failed. An early stop with "store already closed" in the follower's pull was a writer
that reopened a cold day and closed the handle under a reader (`openColdWritableLocked`,
`pkg/graph/store/tiered/tieredstore_lifecycle.go`; its test is `TestColdUpgradeClosesNoPinnedHandle`). The history
is in `tasks/rho-write.md`, RHO-1017.

Dry-run, kind: `go run ./scripts/release …`. See AGENTS.md § Commands.

Release checklist: [docs/CONTRIBUTING.md](docs/CONTRIBUTING.md) § Gates and release. Commands and agent entry:
[AGENTS.md](AGENTS.md).

## Version history

See [docs/CHANGELOG.md](docs/CHANGELOG.md) for the full, dated release history — every
version back to v3.0.0, with the defect it fixed or the feature it added.

The version is the git tag (`git tag`; `git tag --contains <commit>` names the releases holding a change); consumers
get it through `go get` and go.mod.

If you are upgrading from v3.x, see `docs/CHANGELOG.md` `[4.0.0]` for the full
public-API migration recipe (context-first methods, `g.Tier` split from
`g.Admin`, sub-API accessor methods) and `[4.4.0]` for the module path change
(`gitlab2024.bds421-cloud.com/bds421/rho/tkg/v4` → `github.com/data-insights-ai/rho-tkg/v4`).

## License

Licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE) for details.
