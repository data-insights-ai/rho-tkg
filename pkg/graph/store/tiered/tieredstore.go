package tiered

import (
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	indexpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/index"
	lockspkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/locks"
	registrypkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/registry"
	storeutil "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/storeutil"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/valuedict"
	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	badger "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/badger"
	badgerv4 "github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/badger/v4/options"
)

// Default configuration values for Store.
const (
	defaultShardWindow = 7 * 24 * time.Hour // 1 week
)

// Config configures a Store instance.
type Config struct {
	// DataDir is the root data directory. Required unless InMemory is true.
	DataDir string
	// Streams is the number of write streams of the one graph, each a store
	// under DataDir/stream-NN; 0 or 1: none (tieredstore_streams.go).
	Streams int
	stream  streamSpec
	// Parts is the most parts a window's rows are written in (tieredstore_parts.go): a writer named by
	// store.WithWriter writes its new rows into a part of its own, one part per writersPerPart writers. 0 or 1:
	// one part. It needs MintAtValidFrom.
	Parts int
	// InMemory creates in-memory shards (testing only).
	InMemory bool
	// ReadOnly opens an existing on-disk store without writing a file: every
	// shard and the owner index open in badger's read-only mode (no flush,
	// compaction or value-log GC; a write-ahead log is replayed in memory
	// only), no directory, catalog, registry or index file is made or
	// written, the open repairs, migrates and demotes nothing, and no
	// background loop starts. Every write fails: a shard refuses its own
	// (ErrInvalidStoreMutation), every door that writes a file, a shard or
	// the catalog returns ErrReadOnly. Badger locks a shard
	// shared in read-only mode, so the open fails while a writer holds the
	// store, and a writer cannot open it while a read-only open does;
	// read-only opens share it. A WAL left by a crash that needs truncating,
	// an oversized WAL or an interrupted Clear also fail the open: a writable
	// open repairs them. ColdAfter and PromoteColdShardsAtOpen are ignored.
	ReadOnly bool
	// WarmDir and ColdDir are the warm and cold volumes (ADR-0012: SSD and
	// block devices; DataDir is the hot volume, fast NVMe). Each needs its own
	// directory. A shard's catalog entry names its volume; New fails when a
	// cataloged shard's volume is not mapped here. Empty = not mapped.
	WarmDir string
	ColdDir string
	// ReferenceVolume is where a new store makes its reference shard: hot
	// (""), or warm; never cold, every commit and unique check reads it.
	// ArchiveVolume is where the archive is made: hot (""), warm or cold. An
	// existing shard stays where its catalog entry says.
	ReferenceVolume string
	ArchiveVolume   string
	// RefLabels are entity labels classified as reference (long-lived).
	// All other labels default to event classification.
	RefLabels []string
	// RefTypes are relationship types classified as reference: one of them
	// between two reference nodes is placed on the reference shard, as
	// without RelsByMint, whatever its ID's mint instant, so its create, its
	// versions and its reads by ID open no event shard (Sigma RH-S7); a
	// store-level create with a caller-supplied ID still runs its duplicate
	// probe over every shard with rows, as for any type. Other
	// types, and every type with an event endpoint, place as before.
	RefTypes []string
	// ColdDayRefTypes are relationship types that go by mint like any other,
	// except when the event shard of their mint instant is cold at the write:
	// then the relationship is placed on the reference shard, as a RefTypes
	// one is, and counted by RelsByMintFallbacks. With MintAtValidFrom a late
	// relationship of any other type is written to its cold day, which
	// reopens for it.
	ColdDayRefTypes []string
	// ShardWindow is the time window for event shards. Default: 1 week.
	ShardWindow time.Duration
	// ShardWindowLocation is the zone whose calendar days a daily or weekly
	// ShardWindow follows: its windows start at that zone's midnight and are
	// named after its dates. nil means the process's zone (time.Local, so TZ
	// decides; the behaviour before v4.82.0). time.UTC gives UTC days whatever
	// the host's TZ, with no daylight-saving day of 23 or 25 hours (WINDOWZONE).
	// A reopen under another zone keeps the stored windows; only later
	// windows follow it. Sub-day windows are fixed durations in any zone.
	ShardWindowLocation *time.Location
	// CacheCapacity is the per-shard LRU capacity. Default: 10,000.
	CacheCapacity int
	// FlushInterval is the per-shard flush interval. Default: 100ms.
	FlushInterval time.Duration
	// ColdAfter demotes warm shards to cold after this duration. 0 = never demote.
	// Must not be negative.
	ColdAfter time.Duration
	// Clock is the host's clock for placement in time (ADR-0013, TIERCLOCK):
	// the hot window at open, rotation and the ColdAfter demotion read it. A
	// host replaying old data sets it to its valid-time cursor; it must not go
	// back (a step back is ignored). Idle close keeps the wall clock: it
	// measures real idleness. nil: time.Now.
	Clock func() time.Time
	// MintAtValidFrom places event data by valid time (ADR-0013): windows are
	// calendar windows of ShardWindow in ShardWindowLocation, rotation makes
	// the window holding Clock hot and ends the old hot shard at its calendar
	// end, and a manual rotation is refused (ErrManualRotation).
	MintAtValidFrom bool
	// PromoteColdShardsAtOpen promotes EVERY cold event shard back to warm when
	// the store opens, and persists that. It is the way back from ColdAfter:
	// nothing else promotes a shard, so a store that has been demoted would
	// otherwise stay demoted whatever the config later says.
	//
	// Deliberately separate from ColdAfter rather than implied by unsetting it.
	// A shard can be cold for reasons unrelated to the policy, and "stop
	// demoting" is not the same instruction as "undo the demotions". Set it for
	// one start, then unset it.
	PromoteColdShardsAtOpen bool
	// MaxOpenColdShards lets a cold shard opened by a read STAY open, up to
	// this many at once. 0 (the default) keeps the original behaviour: such a
	// shard is closed again as soon as its read finishes.
	//
	// It exists so a cold shard opened by a read can STAY open. Without a cap
	// the only way to stop a DepthAll scan accumulating one handle per
	// historical shard was to close each one the moment its read finished —
	// which made every read of the same old data reopen the same shards.
	// Measured through a caller: opening a case whose signals live in demoted
	// shards took 16.9s, and 7.5s again on the very next read, because nothing
	// was retained between them.
	//
	// Setting it trades handles for latency: up to N stay open, so a repeat
	// read is served from the handle the first one opened, and the count never
	// exceeds N because the check-in closes the shard once it is reached. The
	// least recently used are also reclaimed on the idle sweep.
	//
	// Left at 0 the behaviour is unchanged, which is why it is opt-in: a caller
	// that scans historical data and does not re-read it wants the handles
	// back immediately, and that is the safer default for a store whose shard
	// count grows without bound.
	//
	// Ignored for InMemory stores (v4.66.1): an in-memory cold shard cannot be
	// reopened with its rows, so it stays open and memory grows with the shard
	// count (one in-memory Badger per shard, MemTableSize arena plus caches).
	MaxOpenColdShards int
	// IdleTimeout closes idle cold shards after this duration. 0 = never close.
	// InMemory stores never close a cold shard (its store is the only copy).
	// Default: 5 minutes when ColdAfter > 0 or WarmDir or ColdDir is set (the
	// idle sweep also moves shards to their tier's volume). If set, must be at
	// least 1ms.
	IdleTimeout time.Duration
	// Compression sets the SSTable compression algorithm for all shards.
	// options.Snappy or options.ZSTD. options.None is the zero value and so
	// keeps the Badger default (Snappy); NoCompression selects no compression.
	Compression options.CompressionType
	// ZSTDCompressionLevel sets the ZSTD compression level (1-15) for all shards.
	// Only effective when Compression is options.ZSTD.
	// badger keeps one ZSTD encoder per process (badger.SetProcessZSTDEncoder,
	// badger.Config.ZSTDCompressionLevel).
	// Zero keeps the Badger default (1).
	ZSTDCompressionLevel int
	// NoCompression writes every shard's SSTable blocks uncompressed; see
	// badger.Config.NoCompression. Refused with a non-zero Compression.
	NoCompression bool
	// ValueLogFileSize / MemTableSize / BlockCacheSize / IndexCacheSize /
	// NumCompactors tune each shard's Badger per-instance footprint. ONE
	// Badger instance opens per shard, so stock sizes multiply by shard count
	// — a deployment with a reference shard plus a dozen weekly event shards
	// pre-creates tens of GB of apparent vlog and allocates a memtable arena
	// per shard even when every shard holds little data. Zero keeps Badger's
	// stock defaults. Validated per-shard at open (same bounds as
	// badger.Config) — an out-of-range value surfaces when the reference
	// shard opens in New.
	ValueLogFileSize int64 // bytes; valid [1MB, 2GB)
	MemTableSize     int64 // bytes; valid [8MB, 1GB]
	BlockCacheSize   int64 // bytes; >= 0
	IndexCacheSize   int64 // bytes; >= 0
	NumCompactors    int   // 0 = badger default (4); minimum 2
	// NumMemtables, BaseTableSize and TableSizeMultiplier bound each shard's
	// memtable queue and table builders; see badger.Config. Zero keeps
	// badger's stock 5, 2 MiB and 2.
	NumMemtables        int
	BaseTableSize       int64
	TableSizeMultiplier int
	// BlockCacheSizeFor, when set, decides each shard's block cache at its
	// open instead of BlockCacheSize (BLOCKCACHE): rho calls it for every
	// badger open (the reference shard, the archive, an event shard, a
	// read-only cold handle, the owner index) with what the open knows, and
	// its result is that handle's block cache in bytes. 0 opens the handle
	// without one, which the open refuses unless NoCompression is set and no
	// EncryptionKey (badger.ErrNoBlockCacheNeedsPlainTables); negative is
	// refused. A handle keeps its size until it closes. StorageStats reports
	// each open shard's cache and what its tables hold. rho calls it under its
	// shard locks: it must not call into the store (read a snapshot the caller
	// keeps instead).
	BlockCacheSizeFor func(BlockCacheOpen) int64
	// WarmMemTableSize is the MemTableSize of a shard opened writable in a
	// non-hot role (WARMMEM): a warm shard at New, a window shard made on demand
	// (MintAtValidFrom), a cold shard a write opens, a shard reopened after
	// MoveShard or Clear. The hot shard, the reference shard, the archive and the
	// owner index keep MemTableSize. Every writable open allocates an arena of about
	// 1.3 x its memtable size on the Go heap whatever its role (83.2 MiB at
	// 64 MiB, 10.4 MiB at 8 MiB), so this is what a late write, a backfill or a
	// restart costs per shard, and the room to raise MemTableSize for the hot
	// shard alone. 0: a shard cold at the open (a late write into a closed day,
	// beside its read-only handle or not, a cold window shard made on demand,
	// the Clear of a cold shard, the retention drop's rollback) opens writable
	// at 8 MiB, or MemTableSize when that is smaller (R3-3 LATEWRITE: 86.3 ->
	// 13.4 MiB a late-write open on ai-soc's setup); such a handle that has
	// committed 32 MiB is closed by the handle sweep and the shard's next
	// writable open takes MemTableSize until its idle close. Every other role
	// keeps MemTableSize. Equal to MemTableSize: every writable open keeps
	// MemTableSize and the sweep swaps nothing (an 83.2 MiB arena per late
	// write); below it, kept as set. Valid [8 MiB, 1 GiB] and at most
	// MemTableSize (the stock 64 MiB when that is 0), refused by name at New.
	// A shard keeps the size it opened with until its handle closes: a rotation that turns a hot shard
	// warm does not reopen it, and a window shard made on demand that rotation
	// later makes hot keeps the smaller memtable. Bulk writes into a non-hot shard
	// flush in pieces of this size, and one transaction holds at most 15% of it
	// (docs/badger.md).
	WarmMemTableSize int64
	// ValueThreshold sends every shard's values of at least this many bytes to
	// the value log (badger.Config.ValueThreshold). 0 keeps badger's 1 MB.
	ValueThreshold int64
	// WriteBuffers is the one allowance for the memtables of every writable
	// handle of the store: the reference shard, the owner index and each
	// writable day, in every write stream. A writable open takes the most its
	// memtables can hold (badger.WriteBufferBytes: NumMemtables + 1 arenas of
	// about 1.3 times its memtable size) before badger allocates them and
	// gives it back at its close; an open that does not fit is refused with
	// store.ErrWriteBufferAllowance, New included. The sizes stay the
	// caller's: MemTableSize and WarmMemTableSize, from 1 MB with a
	// ValueThreshold of at most 15% of the smaller. One allowance may be
	// handed to several stores of a process. nil: no allowance.
	WriteBuffers *storecontract.WriteBuffers
	// EncryptionKey / EncryptionKeyRotation enable AES encryption-at-rest for
	// EVERY shard (reference, hot, warm, lazy cold/archive, and
	// rotation-created) — see badger.Config for length validation and the
	// wrong-key/plaintext-dir failure modes. Encryption REQUIRES both
	// BlockCacheSize > 0 and IndexCacheSize > 0 above (Badger panics at Open
	// without the former, and on the first encrypted SSTable flush without
	// the latter); validated per-shard at open (same bounds as
	// badger.Config) — surfaces when the reference shard opens in New.
	EncryptionKey         []byte
	EncryptionKeyRotation time.Duration
	// CacheBudgetBytes bounds EACH shard's entity caches (nodes, rels) by
	// estimated resident BYTES rather than entry count. With one cache pair per
	// open shard, CacheCapacity alone (an entry count) can pin many entities in
	// heap across many shards regardless of their size; this knob bounds that
	// by bytes. Soft limit (dirty entries are never evicted). 0 disables byte
	// accounting. When set and CacheCapacity is 0, the byte budget alone
	// governs.
	CacheBudgetBytes int64
	// PropertyIndexOnDisk is the tiered sibling of badger.Config's
	// PropertyIndexOnDisk: it does NOT change WHERE property indexes live
	// (every shard, shard_index_fanout.go). It only changes HOW each shard
	// answers them: false (default) keeps a shard's PropertyIndex.Entries /
	// numBuckets maps in RAM; true answers equality/range reads from the
	// shard's persisted 0x0A keyspace instead (see
	// badgerstore_property_disk.go), surviving reopen without an in-memory
	// rebuild. Passed through badgerCfg to EVERY shard (reference, hot, warm,
	// lazy cold/archive, and rotation-created).
	PropertyIndexOnDisk bool
	// PropertyIndexOnDiskLabels is PropertyIndexOnDisk for the listed labels'
	// property indexes only, every other label's stay in RAM (badger.Config;
	// PROPDISKLABEL), composite indexes included (COMPDISK). Passed to every shard
	// with the registry naming the labels.
	PropertyIndexOnDiskLabels []string
	// PropertyIndexCurrentOnlyLabels keeps the listed labels' on-disk property
	// indexes current-only (badger.Config; CURRENTONLY): no member entries, every
	// pinned or windowed read on them refused with ErrPropertyIndexCurrentOnly.
	// Passed to every shard with the registry naming the labels.
	PropertyIndexCurrentOnlyLabels []string
	// RelPropertyIndexOnDiskTypes keeps the listed relationship types' property
	// indexes on disk (badger.Config; RELDISK). Passed to every shard with the
	// registry naming the types.
	RelPropertyIndexOnDiskTypes []string
	// PropertyIndexValidEnd (badger.Config; VALIDENDPRUNE): passed to every
	// shard; a pruning lookup prunes on the reference shard.
	PropertyIndexValidEnd []storecontract.PropertyIndexValidEnd
	// RelsByMint places a relationship whose endpoints both live on the
	// reference shard on the event shard of its ID's mint instant: entity and
	// both adjacency legs there, so closing that shard when it goes cold frees
	// them (tieredstore_rels_by_mint.go). A mint shard that is cold falls back
	// to the reference shard (RelsByMintFallbacks). Steers writes per open; the
	// first open with it set marks the store, and adjacency reads of reference
	// and archive nodes then fan out over the event shards (honouring
	// QueryOpts.Depth) for good. Default off.
	RelsByMint bool
	// AdjacencyByValidStart keeps a node's relationships in the order of their
	// valid start on every shard (badger.Config.AdjacencyByValidStart) and, in
	// the global index, the days on which a node has relationships held on an
	// event shard, so Rels().ForEachAdjacentByValidStart reads only those
	// shards (tieredstore_adjacency_by_start.go). Set at a store's creation;
	// the reference shard's marker decides from then on. On an existing store
	// made without it New fails with store.ErrAdjacencyByValidStartUnsupported.
	// Its shards refuse a relationship whose legs lie on two shards.
	AdjacencyByValidStart bool
	// ValueDictionaries codes the listed properties in every shard (DICT,
	// store.ValueDictionary, badger.Config.ValueDictionaries): each shard
	// keeps the entries its own rows use; the caps hold per shard and the
	// counters (ValueDictionaryStats) sum over shards. Validated at New.
	ValueDictionaries []storecontract.ValueDictionary
	// TemporalIndexOnDisk is the tiered sibling of badger.Config's
	// TemporalIndexOnDisk: a rebuild-at-open accelerator, NOT a RAM-vs-disk
	// trade-off — the index stays fully resident in RAM at runtime on every
	// shard. true maintains a compact per-entity row in each shard's persisted
	// 0x0B keyspace, so a shard open streams from a prefix iteration instead of
	// decoding every node. Passed through badgerCfg to EVERY shard (reference,
	// hot, warm, lazy cold/archive, and rotation-created) for uniformity.
	TemporalIndexOnDisk bool
	// AdjacencyIndexOnDisk is the tiered sibling of badger.Config's
	// AdjacencyIndexOnDisk: every shard answers adjacency reads from its
	// persisted out/in keys instead of the per-node RAM maps, builds no
	// transient adjacency maps at open and seeds no rel revisions: the per-rel
	// maps of an open shard fall from ~570 to ~50 B/rel at one rel per endpoint
	// (BenchmarkR3OpenShardFootprint). An adjacency read costs one badger seek
	// plus a scan of the shard's pending writes, and a rel's first write after
	// open reads its row once. Default false. Passed through badgerCfg to
	// EVERY shard (reference, hot, warm, lazy cold/archive, and
	// rotation-created): a hot shard turns warm without a reopen.
	AdjacencyIndexOnDisk bool
	// LabelIndexOnDisk is the tiered sibling of badger.Config's
	// LabelIndexOnDisk: every shard answers label reads from its persisted
	// label keyspace instead of a label->nodes map in RAM (a paged row about
	// 200 B of RAM instead of about 1.2 kB, sigma's measurement on badger).
	// Doc-values columns decline on such a shard (their callers read per
	// node), as on badger. Default false. Passed through badgerCfg to EVERY
	// shard (reference, hot, warm, lazy cold/archive, and rotation-created).
	// TIERLABELDISK.
	LabelIndexOnDisk bool
	// DisablePlannerStats turns OFF the query-planner statistics (presence/NDV/
	// min-max/type-class counters) on every shard's badger store — see
	// badger.Config.DisablePlannerStats. Passed through badgerCfg to EVERY shard;
	// the stat methods then fail closed with ErrCapabilityNotSupported and the
	// tiered cross-shard fold declines uniformly. Default false = maintained.
	DisablePlannerStats bool
	// HistoryDeltaEncoding turns ON anchor+delta version-history storage on every
	// shard's badger store — see badger.Config.HistoryDeltaEncoding (ADR-0009/B6).
	// Passed through badgerCfg to EVERY shard uniformly. Default false (opt-in).
	HistoryDeltaEncoding bool
	// OpenImageInterval is the time between open images each open shard writes
	// while it runs (badger.Config.OpenImageInterval), so a crash reopen decodes
	// only the rows written since; a shard with no commit since its last image
	// writes none. Passed through badgerCfg to EVERY shard. Zero (default)
	// writes the image at Close only.
	OpenImageInterval time.Duration
	// ChangeLog enables the durable, ordered change-log (op-log) across all
	// shards. A store-level monotonic allocator hands every shard's change-log
	// record a store-global LSN (a total commit order); each shard co-commits
	// its records in its own WriteBatch (as standalone badger does), and the
	// feed methods (ForEachChange/ChangeFeed/LastCommittedLSN) k-way merge the
	// per-shard logs by LSN behind a flush-before-read durability barrier
	// (ADR-0005 §2). Off by default (zero overhead). Surfaces
	// store.ChangeFeedCapability and ChangeLogStatusCapability.
	ChangeLog bool
	// ChangeLogInMemory keeps every writable shard's committed change-log
	// records in memory until a consumer drops them, instead of writing them to
	// badger (badger.Config.ChangeLogInMemory): a shard's close writes the
	// records not dropped, a crash loses them and the next open refuses a feed
	// read across them. Off by default.
	ChangeLogInMemory bool
	// ChangeLogInMemoryBytes bounds each writable shard's in-memory change log
	// (badger.Config.ChangeLogInMemoryBytes); 0 means 64 MiB.
	ChangeLogInMemoryBytes int64
	// SyncWrites gives every writable shard (reference, archive, hot, warm,
	// lazy cold, rotation-created) badger.Config.SyncWrites: each mutation is
	// flushed and fsynced before it returns (strict power-loss durability).
	// Read-only opens never get it. Under graph Config.DurableCommit a commit
	// group's writes are held on every shard and synced at the group's
	// DurableFlush instead (store.MutationFlushHoldCapability), as on badger.
	SyncWrites bool

	// sweepFault (tests only) is the handle sweep's step hook from the moment
	// New starts the sweep (SetSweepFaultForTest installs one later): a test
	// holds or stops the settle steps New queues before the first one runs.
	sweepFault func(step string) error
}

// EventShard wraps a BadgerStore with metadata for an event shard.
type EventShard struct {
	name      string
	part      int                         // the shard's part of its window (Config.Parts); 0: the window's first
	owner     *EventShard                 // ts.mu: the window's first part, for a part > 0
	parts     []*EventShard               // ts.mu: on the first part, the window's parts by number (nil where none is made)
	store     *BadgerStore                // nil when cold + closed (lazy-open)
	openStore atomic.Pointer[BadgerStore] // store as of the last noteHandle, read without shardMu (MemoryStats)
	tier      ShardTier
	tierCode  atomic.Uint32
	timeStart time.Time  // shard window start (inclusive)
	timeEnd   time.Time  // shard window end (exclusive)
	readOnly  bool       // warm/cold tier marker; Badger handles remain writable for owner-shard mutations
	path      string     // relative path for lazy-open (e.g., "events/2026-W10")
	shardMu   sync.Mutex // protects lazy open/close
	// relHull (shardMu) is the valid hull of the relationship rows of the
	// shard's directory as its last writable handle left it, or as its seal
	// recorded (VALIDSTART, VALIDEND); nil: unknown. Every handle installed is
	// seeded with it (installStoreLocked): nothing writes the directory without
	// a handle.
	relHull           *badger.RelValidHull
	activeReqs        atomic.Int64     // outstanding read requests; blocks idle-close
	accesses          [3]atomic.Uint64 // checkouts while hot, warm, cold (ShardAccessStats); beside activeReqs, whose cache line a checkout already writes
	writes            [3]atomic.Uint64 // writable checkouts while hot, warm, cold (ShardAccessStats)
	handle            atomic.Uint32    // kind of store: handleClosed, handleWritable, handleReadOnly (ShardAccessStats; noteHandle)
	lastAccess        atomic.Int64     // unix ms, idle-close tracking
	readTransientOpen bool             // shardMu-protected: cold store was opened only for transient read fanout
	moveDone          chan struct{}    // shardMu-protected: the shard's gate, non-nil while a move, a writable upgrade or the handle sweep holds it; closed when it opens. It closes only where the pins allow it (tryGateLocked)
	moving            atomic.Bool      // set with moveDone: the lock-free checkout of an open shard backs off to the gate
	moveRead          *BadgerStore     // shardMu-protected: while a move copies the shard, a read-only handle on the source that readers pin (MOVEREAD)
	moveReadReady     chan struct{}    // shardMu-protected: closed once the copy's read-only handle is open; nil outside the copy or when it did not open
	storeRO           bool             // shardMu-protected: store is a read-only handle (COLDRO): a writer upgrades it first
	coldOpens         atomic.Int64     // lazy opens of the closed cold shard since New (ShardInfo.ColdOpens)
	writeEpoch        atomic.Uint64    // counts the writable cold checkouts and the tier changes: a named day is good for one value (tieredstore_edge_entries.go)
	moveFailedAt      atomic.Int64     // when the idle sweep's last move of the shard failed (unix ns; 0 = never): it retries the others first
	coldCounted       bool             // shardMu-protected: this shard's open store is counted in Store.openColdShards; a cold shard's store left uncounted is a transient read handle, which check-in closes and the cap pass skips (openColdReadOnlyLocked)
	hotArena          bool             // shardMu-protected: store was opened at MemTableSize as a hot handle; the handle sweep reopens it at WarmMemTableSize once warm (handle_sweep.go)
	coldOpened        bool             // shardMu-protected: store was opened by a cold read or late write (openColdLocked, openColdReadOnlyLocked); the handle sweep closes a cold shard's other handles, the demoted chain (handle_sweep.go)
	settleTries       uint8            // shardMu-protected: settle steps the handle sweep has spent on the shard in a row without settling it; at settleGiveUp it leaves the shard alone until an access opens it writable, a metered read's open is refused or clears its recovery mark, or a Clear empties it: each resets the count, as settling does (handle_sweep.go)
	wroteAt           int64            // shardMu-protected: unix ms of the last check-in close of a writable handle on the cold shard (a by-ID write at MaxOpenColdShards 0); 0: none. The handle sweep's build step waits IdleTimeout after it, as an open handle's idle close would (handle_sweep.go)
	growNext          bool             // shardMu-protected: the sweep closed a small cold handle that committed coldGrowBytes; the next writable open (openColdLocked) takes MemTableSize and clears it. Not persisted (warm_memtable.go)

	// counts is what this shard held when it was last closed, so counting
	// questions can be answered without reopening it. See shardCounts.
	counts atomic.Pointer[shardCounts]
	// sealedSeq is the store's seal sequence (Store.sealSeq) at the last seal
	// that followed a writable handle; 0 for a seal adopted at open. A shard
	// closed with its counts and a sequence at or below a write stamp holds
	// nothing written after that stamp (tieredstore_rollback_scope.go).
	sealedSeq atomic.Uint64
	// holdPins is the part of activeReqs that is meters' holds
	// (tieredstore_shard_hold.go): pins with no read in flight.
	holdPins atomic.Int64
	// heldBy is the tally of the meter that holds the shard (the last, when
	// several do); nil: none. A write's open or upgrade of the shard is
	// counted on it (writableColdLocked).
	heldBy atomic.Pointer[storecontract.ReadTally]
	// noRows: closed and holding no row, so fan-out reads skip it (emptyshard).
	noRows atomic.Bool
}

const (
	eventShardTierUnset uint32 = iota
	eventShardTierHot
	eventShardTierWarm
	eventShardTierCold
)

func eventShardTierCode(t ShardTier) uint32 {
	switch t {
	case TierHot:
		return eventShardTierHot
	case TierWarm:
		return eventShardTierWarm
	case TierCold:
		return eventShardTierCold
	default:
		return eventShardTierUnset
	}
}

func eventShardTierFromCode(code uint32) ShardTier {
	switch code {
	case eventShardTierHot:
		return TierHot
	case eventShardTierWarm:
		return TierWarm
	case eventShardTierCold:
		return TierCold
	default:
		return ""
	}
}

func (es *EventShard) initTier(t ShardTier) {
	es.tier = t
	es.tierCode.Store(eventShardTierCode(t))
	es.noteHandle()
}

func (es *EventShard) setTier(t ShardTier) {
	es.tier = t
	es.tierCode.Store(eventShardTierCode(t))
	es.writeEpoch.Add(1)
}

func (es *EventShard) currentTier() ShardTier {
	if es == nil {
		return ""
	}
	return eventShardTierFromCode(es.tierCode.Load())
}

// Store implements the Store interface by routing entities across
// multiple BadgerStore instances based on ontology classification.
//
// Reference entities (Case, Organization, User) live in refShard.
// Event entities (Signal, Alert) live in time-windowed event shards.
// Phase 3a: exactly one hot event shard. Phases 3b-3e add warm/cold/archive.
type Store struct {
	// readOnly is Config.ReadOnly: every shard opens read-only (badgerCfg)
	// and no file is written.
	readOnly bool

	// streams are the write streams this router routes to; nil for a store
	// without them. stream is this store's place as a stream; legs caches
	// the router's leg stubs (tieredstore_streams.go).
	streams []*Store
	stream  streamSpec
	legs    *legCache

	// validAxis is the store's valid axis (round 11,
	// store.ValidAxisCapability): the reference shard's, which holds the mode
	// key; passed to every shard it opens.
	validAxis storeutil.ValidAxisCell

	// histTopoEpoch is a history token (storeutil.NextHistoryEpoch) drawn
	// anew whenever the shard set changes (reindexShardsLocked, Clear): it is
	// folded into every HistoryEpoch answer, so a shard leaving the history
	// walk moves every token (tieredstore_history_epoch.go).
	histTopoEpoch atomic.Uint64
	// sealSeq counts the seals that followed a writable handle; createdSince is
	// the write stamp + 1 of the created-entity rollback in progress (0: none).
	sealSeq, createdSince atomic.Uint64
	// seals counts the shard count seals (sealCountsLocked) since New.
	seals atomic.Int64
	// heldWindows are the calendar windows without a shard that a meter holds
	// (HoldShardsAt), by window start; under heldWinMu, taken after mu.
	heldWinMu         sync.Mutex
	heldWindows       map[int64]*windowHold
	mu                sync.RWMutex                                    // protects hotShard + eventShards during rotation
	refShard          *BadgerStore                                    // reference shard (always hot)
	shardFloor        shardCommitFloor                                // non-reference shards' commit floor, kept on refShard (tieredstore_commit_floor.go)
	rowWriters        rowWriterSet                                    // open writable non-reference shards, flushed before each reference flush (tieredstore_durable.go)
	mutationEpochs    badger.SharedMutationEpochs                     // advanced by every shard (badgerCfg injects it); NodeMutationEpoch / RelMutationEpoch read it
	propKeyReg        atomic.Pointer[registrypkg.PropertyKeyRegistry] // single canonical property-key registry, injected into every shard at open
	vdPlan            *valuedict.Plan                                 // value dictionaries, shared by every shard (nil: none)
	labelNames        atomic.Pointer[registrypkg.LabelRegistry]       // names vdPlan's members; installed on every shard at open
	relTypeNames      atomic.Pointer[registrypkg.RelTypeRegistry]
	refActiveReqs     atomic.Int64                // refcount for refShard — Close spin-waits on this before refShard.Close()
	refAccesses       atomic.Uint64               // checkouts of refShard (ShardAccessStats)
	archiveAccesses   atomic.Uint64               // checkouts of refArchive (ShardAccessStats)
	droppedAccesses   [3]atomic.Uint64            // accesses of event shards a retention drop removed (ShardAccessStats)
	droppedColdOpens  atomic.Uint64               // their cold opens
	droppedWrites     [3]atomic.Uint64            // their writable checkouts
	refArchive        atomic.Pointer[BadgerStore] // nil until first archive/restore or DepthAll with archive catalog; atomic so reads need not hold archiveMu
	archiveMu         sync.Mutex                  // serializes lazy-open of refArchive (single-flight)
	migrateMu         sync.Mutex                  // serializes concurrent MigrateFromBadger calls against this Store
	asOfWalkGapHook   func()                      // tests: between NodeAsOfWalk's liveness check and its read
	moveMu            sync.RWMutex                // ArchiveNode/RestoreNode hold it; reads of the reference shard and the archive (and point routes) read-hold it (refAndArchive, lockMoveRead); writes do not, so a direct user must not write during a move (the graph fences with c.mu)
	fanoutRefReadHook func()                      // test-only: refArchiveGapHook runs it between a door's reference shard read and its archive read
	checkoutHook      func(shard any, held int)   // test-only: noteCheckout reports each read pin (+1) and its release (-1): checkoutKeyRef, checkoutKeyArchive or the *EventShard
	typeScanHook      func(door string)           // test-only: noteTypeScan reports every whole-label/type/history ID scan door (WP-31 "no type scan" proof)
	demoteHook        func(es *EventShard)        // test-only: a rotation runs it for each shard it demotes, after the tier flips cold and before it counts the shard's handle (R3-1 OVERCAP)
	flushRowsHook     func()                      // test-only: an event shard's flush runs it with its rows in flight (syncOwnerIndexBeforeRows)
	upgradeGatedHook  func()                      // test-only: a writable upgrade runs it with its gate closed, before it closes the read-only handle
	upgradeWaitHook   func()                      // test-only: a writable upgrade runs it each time it waits for the read-only handle's readers, the shard's lock released
	drainSpinsForTest atomic.Int64                // test-only: lowers coldShardDrainSpinLimit for this store (drainSpinLimit); 0 = the constant
	archiveActiveReqs atomic.Int64                // refcount for refArchive — Close spin-waits on this before archive.Close()
	eventShards       map[string]*EventShard      // name -> event shard
	droppingShards    map[string]struct{}         // names a retention drop unlinked and has not removed yet (dropOneShard); guarded by mu
	dropRemoveHook    func()                      // test-only: dropOneShard runs it after its catalog commit, before it removes the directory
	clearing          atomic.Bool                 // a Clear is running: the handle sweep runs no settle step (sweepSettle), and Clear queues the cold shards it cleared at its end
	dropHook          func(step string)           // test-only: dropOneShard runs it at "unlocked" (its close done, its catalog entry removed in memory, the shard's lock released) and at "restored" (a failed save put the entry back, before the reopen)
	shardIndex        []*EventShard               // eventShards sorted by timeStart; rebuilt by reindexShardsLocked on every insert/delete; guarded by mu
	hotShard          *EventShard                 // convenience pointer to current hot shard
	ontology          *OntologyMapping
	catalog           *ShardCatalog
	regFile           string // path to registry.msgpack
	temporalIdxFile   string // path to temporal_indexes.msgpack
	vectorIdxFile     string // path to vector_indexes.msgpack
	dataDir           string
	closing           atomic.Bool
	tick              flushTick     // the store's one flush (tieredstore_tick.go)
	ownerIdxMu        sync.Mutex    // guards ownerIdx
	ownerIdx          *ownerIndex   // the owner index (owner_index.go); nil until it exists
	ownerIdxSyncs     atomic.Int64  // owner-index syncs before rows (ShardAccessStats)
	ownerIdxBatches   atomic.Int64  // owner-index write batches of pending entries (ShardAccessStats)
	nameSession       uint64        // this open's number: a day named by another open is not trusted (tieredstore_edge_entries.go)
	nameGen           atomic.Uint64 // numbers the namings of this open
	namedDays         atomic.Int64  // namings that wrote a day's entries (ShardAccessStats)
	namedDayReads     atomic.Int64  // days read from their entries (ShardAccessStats)
	namedDayStale     atomic.Int64  // days whose mark a write had overtaken (ShardAccessStats)
	namedDayWritable  atomic.Int64  // days not named because the shard's handle was writable (ShardAccessStats)
	namedDayTooMany   atomic.Int64  // days not named because the node has too many relationships there (ShardAccessStats)
	coldOpensWritable atomic.Int64  // writable opens of a closed cold shard (ShardAccessStats)
	nameGatheredHook  func()        // test-only: a naming runs it with its rows gathered, before it writes the entries
	// set when Close begins: a running move stops (shard_move.go)
	// moveFault is a test hook: a crash after a move step (setMoveFault).
	moveFault        atomic.Pointer[func(step string) error]
	warmDir, coldDir string // volumes (shard_volume.go); "" = not mapped
	refVolume        string // catalog volume a new reference shard is made on
	archiveVolume    string // catalog volume a new archive is made on
	inMemory         bool
	shardWindow      time.Duration
	shardLoc         *time.Location      // Config.ShardWindowLocation, time.Local when nil
	clock            func() time.Time    // Config.Clock, time.Now when nil (ADR-0013)
	calendar         bool                // Config.MintAtValidFrom: calendar windows, rotation by the clock
	parts            int                 // Config.Parts, at least 1
	refTypes         map[string]struct{} // Config.RefTypes; read-only after New
	coldDayRefTypes  map[string]struct{} // Config.ColdDayRefTypes; read-only after New
	vtMu             sync.Mutex          // guards vtWindows
	vtWindows        map[int64]*vtWindow // valid-time mint cursors by window start (ms)
	vtLeaseSaves     atomic.Int64        // durable valid-time lease writes (VTLEASE gate)
	openStats        OpenStats           // New's open (open_stats.go)
	walTruncations   atomic.Int64        // shards opened by cutting an unclean WAL
	cacheCap         int
	flushInt         time.Duration
	coldAfter        time.Duration
	// idleTimeout is the cold-shard idle timeout in nanoseconds; atomic because
	// SetIdleTimeoutForTest writes it while idleCloseLoop reads it.
	idleTimeout       atomic.Int64
	maxOpenColdShards int
	// openColdShards counts cold shards currently holding a Badger handle the
	// cap governs: every cold handle but a transient read one, which a read
	// opens when the cap has no room and its check-in closes (R3-1 OVERCAP,
	// openColdReadOnlyLocked). It is what makes retention hard-bounded without
	// taking a lock: the check-in consults it while holding only its own
	// shard's mutex. Every open, close and demotion goes through
	// installStoreLocked / clearStoreLocked / countColdStoreLocked, which count
	// a shard once (EventShard.coldCounted) whichever door opened its store.
	openColdShards        atomic.Int64
	compression           options.CompressionType
	zstdLevel             int
	noCompression         bool
	valueLogFileSize      int64 // per-shard Badger footprint knobs; 0 = stock default
	memTableSize          int64
	warmMemTableSize      int64
	valueThreshold        int64
	writeBuffers          *storecontract.WriteBuffers // Config.WriteBuffers
	blockCacheSize        int64
	blockCacheSizeFor     func(BlockCacheOpen) int64
	closedCachesMu        sync.Mutex
	closedBlockCache      badger.CacheMetrics
	closedIndexCache      badger.CacheMetrics
	indexCacheSize        int64
	numCompactors         int
	numMemtables          int
	baseTableSize         int64
	tableSizeMultiplier   int
	encryptionKey         []byte // per-shard AES encryption-at-rest key; nil = disabled
	encryptionKeyRotation time.Duration
	cacheBudgetBytes      int64                                 // per-shard entity-cache byte budget; 0 = off
	propertyIndexOnDisk   bool                                  // reference-shard-only scope unchanged; changes RAM vs disk representation
	propDiskLabels        []string                              // PropertyIndexOnDiskLabels
	currentOnlyLabels     []string                              // PropertyIndexCurrentOnlyLabels
	openLabelNames        *registrypkg.LabelRegistry            // names propDiskLabels and validEndDefs for shards opened before the graph installs its registry
	relDiskTypes          []string                              // RelPropertyIndexOnDiskTypes
	validEndDefs          []storecontract.PropertyIndexValidEnd // PropertyIndexValidEnd
	openRelTypeNames      *registrypkg.RelTypeRegistry          // names relDiskTypes for shards opened before the graph installs its registry
	disablePlannerStats   bool                                  // skip planner-stat maintenance on every shard; stat folds decline
	historyDeltaEncoding  bool                                  // anchor+delta version-history storage on every shard (ADR-0009/B6)
	openImageInterval     time.Duration                         // periodic open images on every shard (badger.Config.OpenImageInterval)
	syncWrites            bool                                  // Config.SyncWrites: every writable shard opens with badger SyncWrites
	flushHold             atomic.Bool                           // every shard's flush-hold flag (badgerCfg shares it; tieredstore_flush_hold.go)
	temporalIndexOnDisk   bool                                  // per-shard rebuild-at-open accelerator; index itself stays RAM-resident on every shard
	adjacencyIndexOnDisk  bool                                  // every shard answers adjacency from its out/in keys, no RAM maps
	labelIndexOnDisk      bool                                  // every shard answers label reads from its label keys, no RAM map
	closeCh               chan struct{}                         // signals idle-close goroutine to stop
	sweep                 handleSweep                           // the handle sweep goroutine (handle_sweep.go)
	closeOnce             sync.Once
	lifecycleMu           sync.RWMutex // blocks Close while long sequential store-wide operations release per-shard pins
	closed                atomic.Bool  // set under archiveMu inside Close before tearing the archive down;
	// readers consult this from ensureRefArchive to refuse re-opening the archive after Close
	// has already closed it (prevents an orphan re-open + leaked DB handle)
	bgErrMu sync.Mutex
	bgErr   error

	// Change-log (op-log) — opt-in via Config.ChangeLog. logEnabled gates record
	// production on every shard; changeLogAlloc is the store-global LSN allocator
	// injected into each shard (badger.Config.ChangeLogSeqSource) so LSNs are a
	// total commit order across shards. See tieredstore_changelog.go.
	logEnabled     bool
	changeLogAlloc *changeLogAllocator
	// logInMemory and logInMemoryBytes are Config.ChangeLogInMemory and
	// Config.ChangeLogInMemoryBytes, passed to every shard.
	logInMemory      bool
	logInMemoryBytes int64
	// logLostFloor is the highest LSN through which a shard reported change-log
	// records lost (badger.ErrChangeLogLost); the store's floor is at least it.
	// logMarkMu guards logMarked: the reference shard holds the store's
	// in-memory marker (tieredstore_changelog_mem.go).
	logLostFloor atomic.Uint64
	logMarkMu    sync.Mutex
	logMarked    bool
	// logDropMu serializes the drops of a read change-log prefix (DropChangesThrough).
	logDropMu sync.Mutex

	// nodeCreateLocks / relCreateLocks use the SAME 65,536-stripe
	// per-ID striping internal/locks.Manager provides for entity-level
	// serialization elsewhere in this codebase (docs/architecture.md "Entity
	// Lock Manager"). INVARIANT: the lock for entity ID X is held continuously
	// from the start of X's duplicate-ID check through the completion of X's
	// physical shard write (never released in between) — this is what closes
	// the cross-shard/cross-class TOCTOU, since two concurrent creates for the
	// SAME raw snowflake ID always hash to the SAME shard index and therefore
	// fully serialize against each other, while two DIFFERENT IDs (the common
	// case) proceed with no contention beyond a 1-in-65,536 chance of sharing a
	// stripe. Two independent Manager instances (not shared with
	// internal/core's entityLockManager, a different layer/invariant, and not
	// shared with each other) — nodes and rels never nest a lock from the
	// other's Manager, so there is no cross-domain lock-ordering hazard.
	// relCreateLocks ALSO guards DeleteRelationshipsBatch's rollback path
	// (which re-creates rows via putRelationshipLocked on failure), for the
	// same reason the old relCreateMu did.
	nodeCreateLocks *lockspkg.Manager
	relCreateLocks  *lockspkg.Manager

	// relLives / nodeLives: IDs re-imported onto another shard than their
	// earlier lives' history (tieredstore_history_lives.go).
	relLives  historyLives
	nodeLives historyLives

	// Temporal indexes — tracked so new hot/archive shards inherit them.
	tempIdxMu     sync.Mutex
	tempIdxLabels []uint16
	hfIdxBuckets  map[uint16]time.Duration

	// shardIdxMu serialises the per-shard index fan-outs whose definitions the
	// reference shard anchors (relationship temporal, composite —
	// shard_index_fanout.go). Taken after ts.mu.
	shardIdxMu sync.Mutex
	// shardIdxFault, when set (tests only), is consulted before each shard
	// step of an anchored fan-out with the step's position (the reference
	// shard is last) and shard name; a non-nil error fails that step.
	shardIdxFault func(pos int, shard string) error

	// Vector indexes — in-memory brute-force k-NN index spanning all shards.
	// In-memory; CreateVectorIndex rebuilds entries from current node properties.
	vectorIdxMu   sync.RWMutex
	vectorIndexes map[indexpkg.VectorIndexKey]*indexpkg.VectorIndex

	// relsByMint: Config.RelsByMint and its sticky marker (tieredstore_rels_by_mint.go).
	relsByMint relsByMintState

	// adjByStart: every shard keeps the by-start entries and the global index
	// the days of a node (the reference shard's marker at New; fixed after).
	adjByStart bool
	// dayEntries are the day entries last written (tieredstore_adjacency_by_start.go).
	dayEntries dayEntryTable
	// dayTypes are the directions and types that have a day entry
	// (tieredstore_adjacency_by_start.go).
	dayTypes dayTypeSet
	// dayEntryFault, tests only, fails the write of day entries.
	dayEntryFault func() error
	// daySeekHook, tests only, sees each seek of a node's day entries.
	daySeekHook func()

	// shardOpenHook, tests only, sees the config of every shard open
	// (newShardStore).
	shardOpenHook atomic.Pointer[func(BadgerStoreConfig)]

	// coldGrowBytesForTest, tests only, lowers coldGrowBytes for this store
	// (coldGrowLimit); 0 is the constant.
	coldGrowBytesForTest atomic.Int64
}

// maxShardOpenParallelism bounds how many event shards are opened at once.
// Mirrors maxEventShardQueryParallelism on the read path: each open holds a
// Badger handle and its background goroutines, so the fan-out is capped rather
// than scaled to the shard count.
const maxShardOpenParallelism = 16

// openWarmShards opens the warm shards named by warmIdx, writing each into
// shards at its own index. Returns the first open error; on error the caller
// closes whatever was opened.
func (ts *Store) openWarmShards(cfg Config, entries []ShardEntry, warmIdx []int, shards []*EventShard) error {
	if len(warmIdx) == 0 {
		return nil
	}
	workerCount := len(warmIdx)
	if workerCount > maxShardOpenParallelism {
		workerCount = maxShardOpenParallelism
	}

	jobs := make(chan int)
	var wg sync.WaitGroup
	var errMu sync.Mutex
	var firstErr error

	wg.Add(workerCount)
	for w := 0; w < workerCount; w++ {
		go func() {
			defer wg.Done()
			for i := range jobs {
				entry := entries[i]

				// Warm is a routing tier, not a write permission. The shard may
				// still own existing event entities that need updates/deletes.
				var warmStore *BadgerStore
				var err error
				if cfg.InMemory {
					warmStore, err = ts.openBadgerStore(entry.Path)
				} else {
					warmStore, err = ts.openBadgerStoreWithRecovery(entry.Path)
				}
				if err != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("graph: open warm shard %s: %w", entry.Name, err)
					}
					errMu.Unlock()
					continue
				}
				es := &EventShard{
					name:      entry.Name,
					part:      entry.Part,
					store:     warmStore,
					tier:      TierWarm,
					timeStart: entry.TimeStart,
					timeEnd:   entry.TimeEnd,
					readOnly:  true,
					path:      entry.Path,
					hotArena:  cfg.InMemory, // openBadgerStore: the hot size
				}
				es.initTier(TierWarm)
				shards[i] = es
			}
		}()
	}
	for _, i := range warmIdx {
		jobs <- i
	}
	close(jobs)
	wg.Wait()

	return firstErr
}

// New creates a Store with a reference shard and one hot event shard.
func New(cfg Config) (*Store, error) {
	if cfg.Streams > 1 {
		return newStreams(cfg)
	}
	if err := checkParts(cfg); err != nil {
		return nil, err
	}
	openStart := time.Now()
	if !cfg.InMemory && cfg.DataDir == "" {
		return nil, fmt.Errorf("graph: Config.DataDir required unless InMemory")
	}
	if cfg.ReadOnly {
		if cfg.InMemory {
			return nil, fmt.Errorf("graph: Config.ReadOnly needs an on-disk store, not InMemory")
		}
		if _, err := os.Stat(filepath.Join(cfg.DataDir, "meta", "shard_catalog.json")); err != nil {
			return nil, fmt.Errorf("graph: read-only open of %s: no store there: %w", cfg.DataDir, err)
		}
		cfg.ColdAfter, cfg.PromoteColdShardsAtOpen = 0, false
	}
	vdPlan, err := valuedict.NewPlan(cfg.ValueDictionaries)
	if err != nil {
		return nil, fmt.Errorf("graph: %w", err)
	}
	for i, label := range cfg.RefLabels {
		if strings.TrimSpace(label) == "" {
			return nil, fmt.Errorf("graph: Config.RefLabels[%d] must not be empty", i)
		}
	}
	refTypes := make(map[string]struct{}, len(cfg.RefTypes))
	for i, name := range cfg.RefTypes {
		if strings.TrimSpace(name) == "" {
			return nil, fmt.Errorf("graph: Config.RefTypes[%d] must not be empty", i)
		}
		refTypes[name] = struct{}{}
	}
	coldDayRefTypes := make(map[string]struct{}, len(cfg.ColdDayRefTypes))
	for i, name := range cfg.ColdDayRefTypes {
		if strings.TrimSpace(name) == "" {
			return nil, fmt.Errorf("graph: Config.ColdDayRefTypes[%d] must not be empty", i)
		}
		coldDayRefTypes[name] = struct{}{}
	}

	window := cfg.ShardWindow
	if window == 0 {
		window = defaultShardWindow
	}
	if window < time.Minute {
		return nil, fmt.Errorf("graph: Config.ShardWindow must be >= 1 minute, got %v", window)
	}
	if window%time.Millisecond != 0 {
		return nil, fmt.Errorf("graph: Config.ShardWindow must be a whole millisecond, got %v", window)
	}
	if cfg.ColdAfter < 0 {
		return nil, fmt.Errorf("graph: Config.ColdAfter must not be negative, got %v", cfg.ColdAfter)
	}
	shardLoc := cfg.ShardWindowLocation
	if shardLoc == nil {
		shardLoc = time.Local
	}
	cacheCap := cfg.CacheCapacity
	if cacheCap <= 0 {
		cacheCap = badger.DefaultCacheCapacity
	}
	flushInt := cfg.FlushInterval
	if flushInt == 0 {
		flushInt = badger.DefaultFlushInterval
	}

	maxOpenCold := cfg.MaxOpenColdShards
	if maxOpenCold < 0 {
		maxOpenCold = 0
	}
	if err := validateWarmMemTableSize(cfg); err != nil {
		return nil, err
	}
	idleTimeout := cfg.IdleTimeout
	if idleTimeout == 0 && (cfg.ColdAfter > 0 || cfg.WarmDir != "" || cfg.ColdDir != "") {
		idleTimeout = 5 * time.Minute
	}
	if idleTimeout < 0 {
		return nil, fmt.Errorf("graph: Config.IdleTimeout must not be negative, got %v", idleTimeout)
	}
	if idleTimeout > 0 && idleTimeout < time.Millisecond {
		return nil, fmt.Errorf("graph: Config.IdleTimeout must be >= 1 millisecond when set, got %v", idleTimeout)
	}
	if idleTimeout > 0 && idleTimeout%time.Millisecond != 0 {
		return nil, fmt.Errorf("graph: Config.IdleTimeout must be a whole millisecond, got %v", idleTimeout)
	}

	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	ts := &Store{
		stream:                cfg.stream,
		clock:                 clock,
		readOnly:              cfg.ReadOnly,
		calendar:              cfg.MintAtValidFrom,
		parts:                 max(cfg.Parts, 1),
		nameSession:           newNameSession(),
		refTypes:              refTypes,
		coldDayRefTypes:       coldDayRefTypes,
		vdPlan:                vdPlan,
		eventShards:           make(map[string]*EventShard),
		ontology:              NewOntologyMapping(cfg.RefLabels),
		dataDir:               cfg.DataDir,
		inMemory:              cfg.InMemory,
		shardWindow:           window,
		shardLoc:              shardLoc,
		cacheCap:              cacheCap,
		flushInt:              flushInt,
		coldAfter:             cfg.ColdAfter,
		maxOpenColdShards:     maxOpenCold,
		compression:           cfg.Compression,
		zstdLevel:             cfg.ZSTDCompressionLevel,
		noCompression:         cfg.NoCompression,
		valueLogFileSize:      cfg.ValueLogFileSize,
		memTableSize:          cfg.MemTableSize,
		warmMemTableSize:      cfg.WarmMemTableSize,
		blockCacheSize:        cfg.BlockCacheSize,
		blockCacheSizeFor:     cfg.BlockCacheSizeFor,
		indexCacheSize:        cfg.IndexCacheSize,
		numCompactors:         cfg.NumCompactors,
		numMemtables:          cfg.NumMemtables,
		baseTableSize:         cfg.BaseTableSize,
		tableSizeMultiplier:   cfg.TableSizeMultiplier,
		valueThreshold:        cfg.ValueThreshold,
		writeBuffers:          cfg.WriteBuffers,
		encryptionKey:         cfg.EncryptionKey,
		encryptionKeyRotation: cfg.EncryptionKeyRotation,
		cacheBudgetBytes:      cfg.CacheBudgetBytes,
		propertyIndexOnDisk:   cfg.PropertyIndexOnDisk,
		propDiskLabels:        cfg.PropertyIndexOnDiskLabels,
		currentOnlyLabels:     cfg.PropertyIndexCurrentOnlyLabels,
		relDiskTypes:          cfg.RelPropertyIndexOnDiskTypes,
		validEndDefs:          cfg.PropertyIndexValidEnd,
		temporalIndexOnDisk:   cfg.TemporalIndexOnDisk,
		adjacencyIndexOnDisk:  cfg.AdjacencyIndexOnDisk,
		labelIndexOnDisk:      cfg.LabelIndexOnDisk,
		disablePlannerStats:   cfg.DisablePlannerStats,
		historyDeltaEncoding:  cfg.HistoryDeltaEncoding,
		openImageInterval:     cfg.OpenImageInterval,
		syncWrites:            cfg.SyncWrites,
		tick:                  flushTick{on: !cfg.ReadOnly},
		closeCh:               make(chan struct{}),
		hfIdxBuckets:          make(map[uint16]time.Duration),
		vectorIndexes:         make(map[indexpkg.VectorIndexKey]*indexpkg.VectorIndex),
		logEnabled:            cfg.ChangeLog,
		logInMemory:           cfg.ChangeLogInMemory,
		logInMemoryBytes:      cfg.ChangeLogInMemoryBytes,
		nodeCreateLocks:       lockspkg.NewManager(),
		relCreateLocks:        lockspkg.NewManager(),
	}
	ts.idleTimeout.Store(int64(idleTimeout))
	if err := ts.volumeConfig(cfg); err != nil {
		return nil, err
	}
	// Build the store-global change-log allocator BEFORE opening any shard, so it
	// can be injected via badgerCfg (ChangeLogSeqSource). Each shard folds its
	// durable watermark into it at open via Observe; after the reference shard
	// opens we reseed the allocator from the refShard catalog watermark so a cold
	// shard never has to be opened at startup (ADR-0005 §2.1-reseed).
	if cfg.ChangeLog {
		ts.changeLogAlloc = newChangeLogAllocator(ts)
	}

	// Create the directory layout for disk-backed stores. The reference and
	// archive shard directories are made only for a new store (below, once the
	// catalog is loaded): a store whose catalog names them must find them
	// (requireShardDir), and an empty directory made here would hide a lost one.
	if !cfg.InMemory {
		dirs := []string{
			filepath.Join(cfg.DataDir, "meta"),
			filepath.Join(cfg.DataDir, "events"),
		}
		if cfg.ReadOnly {
			dirs = nil // a read-only open makes nothing; the catalog was found above
		}
		for _, d := range dirs {
			if err := os.MkdirAll(d, 0o750); err != nil {
				return nil, fmt.Errorf("graph: create dir %s: %w", d, err)
			}
		}
		ts.regFile = filepath.Join(cfg.DataDir, "meta", "registry.msgpack")
		if len(cfg.PropertyIndexOnDiskLabels) > 0 || len(cfg.PropertyIndexCurrentOnlyLabels) > 0 || len(cfg.PropertyIndexValidEnd) > 0 {
			labels, _, err := loadRegistryFile(ts.regFile)
			if err != nil {
				return nil, err
			}
			if labels != nil {
				reg := registrypkg.NewLabelRegistry()
				if err := reg.ImportNames(labels); err != nil {
					return nil, fmt.Errorf("graph: label registry for PropertyIndexOnDiskLabels or PropertyIndexValidEnd: %w", err)
				}
				ts.openLabelNames = reg
			}
		}
		if len(cfg.RelPropertyIndexOnDiskTypes) > 0 {
			_, relTypes, err := loadRegistryFile(ts.regFile)
			if err != nil {
				return nil, err
			}
			if relTypes != nil {
				reg := registrypkg.NewRelTypeRegistry()
				if err := reg.ImportNames(relTypes); err != nil {
					return nil, fmt.Errorf("graph: relationship type registry for RelPropertyIndexOnDiskTypes: %w", err)
				}
				ts.openRelTypeNames = reg
			}
		}
		ts.temporalIdxFile = filepath.Join(cfg.DataDir, "meta", "temporal_indexes.msgpack")
		ts.vectorIdxFile = filepath.Join(cfg.DataDir, "meta", "vector_indexes.msgpack")
		ts.catalog = NewShardCatalog(filepath.Join(cfg.DataDir, "meta", "shard_catalog.json"))
		ts.catalog.readOnly = cfg.ReadOnly
	} else {
		ts.catalog = NewShardCatalog("") // in-memory catalog (never persisted)
	}

	// Load existing catalog.
	if !cfg.InMemory {
		if err := ts.catalog.Load(); err != nil {
			return nil, fmt.Errorf("graph: load catalog: %w", err)
		}
		if err := ts.checkCatalogVolumes(); err != nil {
			return nil, err
		}
		if !cfg.ReadOnly {
			ts.removeMoveOrphans()
			ts.finishDrops()
		}
	}

	// Open reference shard (an existing store's must be there). A new store,
	// one whose catalog has no reference shard yet, gets the reference and
	// archive directories made up front.
	openRef := ts.openBadgerStore
	if _, ok := ts.catalog.GetShard("reference"); ok {
		openRef = ts.openExistingBadgerStore
	} else if cfg.ReadOnly {
		return nil, fmt.Errorf("graph: read-only open of %s: the catalog names no reference shard", cfg.DataDir)
	} else if !cfg.InMemory {
		for _, rel := range []string{"reference", "archive"} {
			if err := ts.requireVolume(rel); err != nil {
				return nil, err
			}
			if err := os.MkdirAll(ts.shardDir(rel), 0o750); err != nil {
				return nil, fmt.Errorf("graph: create dir %s: %w", ts.shardDir(rel), err)
			}
		}
	}
	// A new store's shards keep the by-start entries when asked; an existing
	// store's reference shard decides by its marker.
	_, existing := ts.catalog.GetShard("reference")
	ts.adjByStart = cfg.AdjacencyByValidStart && !existing
	phase := time.Now()
	refStore, err := openRef("reference")
	ts.openStats.Reference = time.Since(phase)
	if err != nil {
		return nil, fmt.Errorf("graph: open reference shard: %w", err)
	}
	ts.adjByStart = refStore.KeepsAdjacencyByValidStart()
	if cfg.AdjacencyByValidStart && !ts.adjByStart {
		_ = refStore.Close() // best-effort cleanup; returning primary error
		return nil, fmt.Errorf("%w: the store was made without the entries", storecontract.ErrAdjacencyByValidStartUnsupported)
	}
	ts.refShard = refStore
	// The reference shard holds the untimed mode key, so its axis is the
	// store's (round 11); every shard opened from here on reads its rows on
	// it (badgerCfg).
	ts.validAxis.Set(refStore.ValidAxis())
	// The reference shard holds the single canonical property-key registry
	// (persisted only here). Capture it so every other shard — opened now,
	// lazily (cold/archive), or after rotation — decodes tokenized rows with the
	// SAME instance, instead of its own (empty) per-shard meta copy.
	if reg := refStore.PropertyKeyRegistry(); reg != nil {
		ts.propKeyReg.Store(reg)
	}
	if err := ts.loadHistoryLives(); err != nil {
		_ = refStore.Close() // best-effort cleanup; returning primary error
		return nil, err
	}
	if err := ts.loadShardCommitFloor(); err != nil {
		_ = refStore.Close() // best-effort cleanup; returning primary error
		return nil, err
	}
	if err := ts.loadRelsByMint(cfg.RelsByMint); err != nil {
		_ = refStore.Close() // best-effort cleanup; returning primary error
		return nil, err
	}
	// Reseed the store-global change-log allocator from the reference shard's
	// catalog watermark now that refShard is open. This covers cold shards that
	// are NOT opened at startup (their max LSN was folded into this watermark
	// while they were hot). refShard's own LastLSNKey was already folded via
	// Observe at its open. An unreadable watermark fails the change-log CLOSED
	// (sticky background error; the allocator refuses to hand out LSNs) rather
	// than reseeding below a durable cold-shard LSN and risking reuse.
	if ts.changeLogAlloc != nil {
		// A reseed failure poisons ONLY the change-log capability (the feed doors
		// fail closed and the allocator refuses LSNs); the store still serves its
		// primary reads/writes. This is the change-log fence of ADR-0005 §2.1-reseed
		// Problem 1 — narrower than the store-wide recordBackgroundError gate.
		ts.changeLogAlloc.reseedFromRefShard()
	}

	// Register reference shard in catalog if new.
	if _, ok := ts.catalog.GetShard("reference"); !ok {
		ts.catalog.AddShard(ShardEntry{
			Name:   "reference",
			Kind:   ShardReference,
			Tier:   TierHot,
			Path:   "data/reference",
			Volume: ts.refVolume,
			Labels: cfg.RefLabels,
		})
	}

	// ColdAfter decides below which warm shards open cold (demotedAtOpenTier).
	coldCutoff := time.Time{}
	if cfg.ColdAfter > 0 {
		coldCutoff = ts.clock().Add(-cfg.ColdAfter)
	}
	if !cfg.InMemory && !cfg.ReadOnly {
		if err := ts.markWritableAtOpen(coldCutoff, cfg.PromoteColdShardsAtOpen); err != nil {
			_ = refStore.Close() // best-effort cleanup; returning primary error
			return nil, err
		}
	}

	// Open hot event shard.
	now := ts.clock().In(ts.shardLoc)
	hotName := shardWindowName(now, window)
	windowStart := shardWindowStart(now, window)
	windowEnd := shardWindowEnd(now, window)

	// Check if a hot shard already exists in catalog (mid-window restart).
	openHot := ts.openBadgerStore
	if existing, ok := ts.catalog.HotEventShard(); ok {
		hotName = existing.Name
		windowStart = existing.TimeStart
		windowEnd = existing.TimeEnd
		openHot = ts.openExistingBadgerStore
	} else if cfg.ReadOnly {
		_ = refStore.Close() // best-effort cleanup; returning primary error
		return nil, fmt.Errorf("graph: read-only open of %s: the catalog names no hot shard", cfg.DataDir)
	}

	hotDir := hotName
	if !cfg.InMemory {
		hotDir = filepath.Join("events", hotName)
	}
	phase = time.Now()
	hotStore, err := openHot(hotDir)
	ts.openStats.Hot = time.Since(phase)
	if err != nil {
		_ = refStore.Close() // best-effort cleanup; returning primary error
		return nil, fmt.Errorf("graph: open hot event shard: %w", err)
	}

	es := &EventShard{
		name:      hotName,
		store:     hotStore,
		tier:      TierHot,
		timeStart: windowStart,
		timeEnd:   windowEnd,
		readOnly:  false,
		path:      hotDir,
		hotArena:  true,
	}
	es.initTier(TierHot)
	ts.eventShards[hotName] = es
	ts.reindexShardsLocked()
	ts.hotShard = es

	// Register hot shard in catalog if new.
	if _, ok := ts.catalog.GetShard(hotName); !ok {
		ts.catalog.AddShard(ShardEntry{
			Name:      hotName,
			Kind:      ShardEvent,
			Tier:      TierHot,
			Path:      hotDir,
			TimeStart: windowStart,
			TimeEnd:   windowEnd,
			Recover:   !cfg.InMemory, // open writable (markWritableAtOpen)
		})
	}

	// Reopen warm and cold event shards from catalog.
	//
	// Warm shards open CONCURRENTLY. Each open is dominated by waiting on the
	// filesystem — manifest read, table mmap, background goroutine start — so
	// opening them one after another leaves every core idle while one shard
	// waits. The shards are independent: each opens its own Badger under its
	// own path and yields its own EventShard. The shared map is written below,
	// after every worker has finished.
	entries := ts.catalog.EventShards()
	shards := make([]*EventShard, len(entries))
	warmIdx := make([]int, 0, len(entries))

	// ColdAfter IS APPLIED HERE, not only at rotation, so setting it on an
	// existing store takes effect at the next open instead of waiting for the
	// next rotation.
	//
	// Deciding the tier BEFORE the mount loop is also what makes it pay: a
	// shard classified cold here is never opened at all, rather than being
	// opened and demoted afterwards.
	demotedAtOpen := 0

	promotedAtOpen := 0
	unsealedAtOpen := 0
	var recoverAtOpen []*EventShard // cold shards the catalog marks for recovery (ShardEntry.Recover)

	for i, entry := range entries {
		tier := entry.Tier
		switch {
		case demotedAtOpenTier(entry, coldCutoff):
			// It keeps the recovery mark its last writable handle left
			// (markWritableAtOpen did not touch it): recovered below when set.
			tier = TierCold
			ts.catalog.UpdateShardTier(entry.Name, TierCold)
			demotedAtOpen++
		case tier == TierCold && cfg.PromoteColdShardsAtOpen:
			// DEMOTION HAS TO BE REVERSIBLE, but only when asked. Nothing else
			// in the store ever promotes a shard, so without an explicit way
			// back a store demoted once stays demoted for good and ColdAfter
			// is a one-way door rather than a setting an operator can try.
			//
			// It is NOT keyed off ColdAfter being zero. A shard can be cold for
			// reasons that have nothing to do with the policy, and unsetting
			// the policy means "stop demoting", not "undo what was demoted" —
			// which is what the cold-restart and WAL-recovery tests encode.
			tier = TierWarm
			ts.catalog.UpdateShardTier(entry.Name, TierWarm)
			promotedAtOpen++
		}

		// A SEALED COUNT BELONGS TO A CLOSED SHARD, so anything that is not
		// cold must not carry one. Sealing means "this shard cannot change";
		// a warm shard is open and written to, and its recorded count goes
		// stale the moment it is.
		//
		// The unseal on the lazy-open path does not cover this: a warm shard is
		// opened eagerly here at startup and never takes that path, so a shard
		// promoted out of cold kept its seal indefinitely. It would then be
		// adopted verbatim if the shard were ever demoted again — counts from
		// before every write it took while warm, silently under-reporting.
		if tier != TierCold && entry.CountsSealed {
			ts.catalog.UnsealShardCounts(entry.Name)
			unsealedAtOpen++
		}
		switch tier {
		case TierWarm:
			warmIdx = append(warmIdx, i)
		case TierCold:
			// Cold shards are NOT opened on startup — lazy-open on first access.
			coldES := &EventShard{
				name:      entry.Name,
				part:      entry.Part,
				store:     nil, // lazy-open
				tier:      TierCold,
				timeStart: entry.TimeStart,
				timeEnd:   entry.TimeEnd,
				readOnly:  true,
				path:      entry.Path,
			}
			coldES.initTier(TierCold)
			// Adopt the counts sealed when this shard last closed. Without
			// this the shard arrives countless, and the first fold that wants
			// a total opens it — every cold shard, every start, for numbers
			// that were settled when the shard's window closed.
			coldES.adoptSealedCounts(entry)
			shards[i] = coldES
			if entry.Recover {
				recoverAtOpen = append(recoverAtOpen, coldES)
			}
		}
	}

	phase = time.Now()
	err = ts.openWarmShards(cfg, entries, warmIdx, shards)
	ts.openStats.Warm = time.Since(phase)
	if err != nil {
		// Close everything this call opened, including shards other workers
		// finished after the failure was recorded.
		for _, es := range shards {
			if es != nil && es.store != nil {
				_ = es.store.Close()
			}
		}
		_ = hotStore.Close()
		_ = refStore.Close()
		return nil, err
	}

	// Published in catalog order, not completion order, so the shard map never
	// depends on which worker finished first.
	for i, es := range shards {
		if es != nil {
			ts.eventShards[entries[i].Name] = es
		}
	}
	ts.reindexShardsLocked()

	// Persist the demotions only after every shard mounted. A catalog saved
	// before a failed open would claim a tier the store never reached.
	if !cfg.ReadOnly && (demotedAtOpen > 0 || promotedAtOpen > 0 || unsealedAtOpen > 0) {
		if err := ts.catalog.Save(); err != nil {
			// The store is usable — the tiers are already right in memory — but
			// the next open would have to work them out again. Not fatal.
			slog.Error("graph: persist shard tier changes taken at open",
				"demoted", demotedAtOpen, "promoted", promotedAtOpen,
				"unsealed", unsealedAtOpen, "error", err)
		} else {
			slog.Info("graph: applied shard tier changes at open",
				"demoted", demotedAtOpen, "promoted", promotedAtOpen,
				"unsealed", unsealedAtOpen)
		}
	}

	// Recover archive shard from catalog (lazy — just register, don't open).
	// The archive will be opened on first access via ensureRefArchive().

	// Persist catalog.
	if !cfg.InMemory && !cfg.ReadOnly {
		if err := ts.catalog.Save(); err != nil {
			_ = hotStore.Close() // best-effort cleanup; returning primary error
			_ = refStore.Close() // best-effort cleanup; returning primary error
			return nil, fmt.Errorf("graph: save catalog: %w", err)
		}
	}

	if !cfg.InMemory {
		if err := ts.loadTemporalIndexDefs(); err != nil {
			for _, es := range ts.eventShards {
				if es.store != nil {
					_ = es.store.Close()
				}
			}
			_ = refStore.Close()
			return nil, fmt.Errorf("graph: load temporal indexes: %w", err)
		}
		if err := ts.loadVectorIndexDefs(); err != nil {
			for _, es := range ts.eventShards {
				if es.store != nil {
					_ = es.store.Close()
				}
			}
			_ = refStore.Close()
			return nil, fmt.Errorf("graph: load vector indexes: %w", err)
		}
		// Relationship temporal and composite indexes: every open event shard
		// (hot and warm, including one promoted above) carries exactly the
		// reference shard's definitions — a promoted shard rebuilds its
		// relationship temporal index here, and an interrupted fan-out DDL is
		// repaired. Cold shards are not open and keep no rel temporal index.
		for _, es := range ts.eventShards {
			if es.store == nil || es.currentTier() == TierCold || cfg.ReadOnly {
				continue
			}
			if err := ts.syncAnchoredIndexes(es.store, true); err != nil {
				for _, es := range ts.eventShards {
					if es.store != nil {
						_ = es.store.Close()
					}
				}
				_ = refStore.Close()
				return nil, fmt.Errorf("graph: sync shard indexes: %w", err)
			}
		}
	}

	// One-time record of re-imports made before the earlier-lives record
	// existed; every shard is registered by now.
	if err := ts.backfillHistoryLives(); err != nil {
		for _, es := range ts.eventShards {
			if es.store != nil {
				_ = es.store.Close()
			}
		}
		if archive := ts.refArchive.Load(); archive != nil {
			_ = archive.Close()
		}
		_ = refStore.Close()
		return nil, fmt.Errorf("graph: backfill history lives: %w", err)
	}

	if !cfg.InMemory || ts.adjByStart {
		// UNIQIDX: open when it exists; a store that lists the days of its
		// nodes creates it.
		idx, err := ts.openOwnerIndex(ts.adjByStart && !cfg.ReadOnly)
		if err != nil {
			_ = ts.Close()
			return nil, err
		}
		ts.ownerIdx = idx
		if err := ts.dayTypes.load(idx, ts.adjByStart && !cfg.ReadOnly); err != nil {
			_ = ts.Close()
			return nil, err
		}
	}
	if err := ts.finishInterruptedClear(); err != nil {
		_ = ts.Close()
		return nil, err
	}
	if err := ts.raiseFloorAfterLostLog(); err != nil {
		_ = ts.Close()
		return nil, err
	}
	if cfg.ReadOnly {
		// No recovery, handle sweep or idle close: they write.
		ts.openStats.Demoted, ts.openStats.Promoted = demotedAtOpen, promotedAtOpen
		ts.finishOpenStats(openStart)
		return ts, nil
	}

	ts.startTick()
	// Before the first read: a marked cold shard a metered read would refuse
	// is recovered and closed here (handle_sweep.go).
	ts.settleMarkedAtOpen(recoverAtOpen)

	ts.openStats.Demoted, ts.openStats.Promoted = demotedAtOpen, promotedAtOpen
	ts.finishOpenStats(openStart)

	// Start the handle sweep and the idle-close goroutine for cold shards;
	// every cold shard whose entry is not settled is the sweep's from here.
	if cfg.sweepFault != nil {
		ts.sweep.fault.Store(&cfg.sweepFault)
	}
	ts.startHandleSweep()
	ts.sweepOweAtOpen()
	if every := ts.idleTimeoutValue() / 2; every > 0 {
		go ts.idleCloseLoop(every)
	}

	return ts, nil
}

// demotedAtOpenTier reports that New opens the cataloged warm shard e cold:
// its window ended before the ColdAfter cutoff (zero: no ColdAfter).
func demotedAtOpenTier(e ShardEntry, cutoff time.Time) bool {
	return e.Tier == TierWarm && !cutoff.IsZero() && e.TimeEnd.Before(cutoff)
}

// markWritableAtOpen marks for recovery (ShardEntry.Recover) every cataloged
// event shard New opens writable, the hot one and each warm one (a cold one
// PromoteColdShardsAtOpen promotes included), and saves the catalog before
// any of them opens: a kill while one is open leaves its mark for the next
// New, which recovers it if it opens cold then. A warm shard demoted at open
// is not opened and keeps the mark its last writable handle left. Store.Close
// clears each mark again (noteCloseLocked).
func (ts *Store) markWritableAtOpen(cutoff time.Time, promote bool) error {
	changed := false
	for _, e := range ts.catalog.EventShards() {
		writable := e.Tier == TierHot || (e.Tier == TierWarm && !demotedAtOpenTier(e, cutoff)) ||
			(e.Tier == TierCold && promote)
		if writable {
			changed = ts.catalog.SetShardRecover(e.Name, true) || changed
		}
	}
	if !changed {
		return nil
	}
	if err := ts.catalog.Save(); err != nil {
		return fmt.Errorf("graph: save catalog before opening event shards: %w", err)
	}
	return nil
}

// MetaGet delegates to the reference shard (which is always present and
// persistent). The graph-layer schema_version marker lives there.
func (ts *Store) MetaGet(key string) ([]byte, error) {
	if ts != nil && ts.streams != nil {
		return ts.home().MetaGet(key)
	}
	if ts == nil {
		return nil, ErrNilStore
	}
	if ts.refShard == nil {
		return nil, ErrStoreClosed
	}
	return ts.refShard.MetaGet(key)
}

// MetaSet delegates to the reference shard.
func (ts *Store) MetaSet(key string, value []byte) error {
	if ts != nil && ts.streams != nil {
		return ts.all(func(st *Store) error { return st.MetaSet(key, value) })
	}
	if ts == nil {
		return ErrNilStore
	}
	if ts.refShard == nil {
		return ErrStoreClosed
	}
	return ts.refShard.MetaSet(key, value)
}

// MetaSetDurable is MetaSet made durable before it returns (the reference
// shard's write-ahead log is fsynced): for a meta entry that must not be lost
// while rows written after it to an event shard survive a power loss.
func (ts *Store) MetaSetDurable(key string, value []byte) error {
	if ts != nil && ts.streams != nil {
		return ts.all(func(st *Store) error { return st.MetaSetDurable(key, value) })
	}
	if ts == nil {
		return ErrNilStore
	}
	if ts.refShard == nil {
		return ErrStoreClosed
	}
	return ts.refShard.MetaSetDurable(key, value)
}

// MetaSetDurableRaising is MetaSetDurable raising the reference shard's
// format marker with the entry (store.MetaFormatMarkerCapability): the
// reference shard opens with the store, so its refusal fails the open.
func (ts *Store) MetaSetDurableRaising(key string, value []byte, marker uint16) error {
	if ts != nil && ts.streams != nil {
		return ts.all(func(st *Store) error { return st.MetaSetDurableRaising(key, value, marker) })
	}
	if ts == nil {
		return ErrNilStore
	}
	if ts.refShard == nil {
		return ErrStoreClosed
	}
	return ts.refShard.MetaSetDurableRaising(key, value, marker)
}

// SavePropertyKeyRegistry delegates to the reference shard. Property keys
// are shared across event + reference shards (they index the same Property
// type), so a single canonical registry stored on refShard is sufficient.
func (ts *Store) SavePropertyKeyRegistry(reg *registrypkg.PropertyKeyRegistry) error {
	if ts != nil && ts.streams != nil {
		return ts.all(func(st *Store) error { return st.SavePropertyKeyRegistry(reg) })
	}
	if ts == nil {
		return ErrNilStore
	}
	if ts.refShard == nil {
		return ErrStoreClosed
	}
	if ts.tick.running.Load() {
		ts.tick.keysDirty.Store(true) // saved before the next write of rows
		return nil
	}
	return ts.refShard.SavePropertyKeyRegistry(reg)
}

// LoadPropertyKeyRegistry delegates to the reference shard.
func (ts *Store) LoadPropertyKeyRegistry(reg *registrypkg.PropertyKeyRegistry) (bool, error) {
	if ts != nil && ts.streams != nil {
		return ts.home().LoadPropertyKeyRegistry(reg)
	}
	if ts == nil {
		return false, ErrNilStore
	}
	if ts.refShard == nil {
		return false, ErrStoreClosed
	}
	return ts.refShard.LoadPropertyKeyRegistry(reg)
}

// SetPropertyKeyRegistry installs the property-key registry on every shard
// (reference + each event shard). Wire encoders + decoders consult the
// registry to dictionary-encode property keys on disk.
// newShardStore opens a shard and installs the registries naming the value
// dictionaries' members (every shard open goes through here); a writable
// non-reference shard joins rowWriters until its Close.
func (ts *Store) newShardStore(cfg BadgerStoreConfig) (*BadgerStore, error) {
	if h := ts.shardOpenHook.Load(); h != nil {
		(*h)(cfg) // tests only: the config of every shard open
	}
	s, err := NewBadgerStore(cfg)
	if err == nil {
		s.SetNameRegistries(ts.labelNames.Load(), ts.relTypeNames.Load())
		if !cfg.ReadOnly && cfg.OnClose != nil {
			ts.rowWriters.add(s)
		}
	}
	return s, err
}

// SetNameRegistries installs the label and relationship-type registries on
// every open shard and on each shard opened later (DICT; the graph installs
// its own at open).
func (ts *Store) SetNameRegistries(labels *registrypkg.LabelRegistry, relTypes *registrypkg.RelTypeRegistry) {
	if ts != nil && ts.streams != nil {
		for _, st := range ts.streams {
			st.SetNameRegistries(labels, relTypes)
		}
		return
	}
	if ts == nil {
		return
	}
	if labels != nil {
		ts.labelNames.Store(labels)
	}
	if relTypes != nil {
		ts.relTypeNames.Store(relTypes)
	}
	if ts.refShard != nil {
		ts.refShard.SetNameRegistries(labels, relTypes)
	}
	// es.store under its shardMu, as ValueDictionaryStats reads it (a move
	// or the sweep swaps the handle); a shard being moved, or opened after
	// the snapshot, takes the registry stored above when its handle opens.
	ts.mu.RLock()
	shards := make([]*EventShard, 0, len(ts.eventShards))
	for _, es := range ts.eventShards {
		if es != nil {
			shards = append(shards, es)
		}
	}
	ts.mu.RUnlock()
	for _, es := range shards {
		es.shardMu.Lock()
		if es.store != nil && !es.moving.Load() {
			es.store.SetNameRegistries(labels, relTypes)
		}
		es.shardMu.Unlock()
	}
	if arc := ts.refArchive.Load(); arc != nil {
		arc.SetNameRegistries(labels, relTypes)
	}
}

// ValueDictionaryStats returns each value dictionary's counters since open,
// summed over the shards, and its resident entries summed over the open shards
// (a closed shard holds none); nil without dictionaries. It opens no shard and
// counts no shard access.
func (ts *Store) ValueDictionaryStats() []storecontract.ValueDictionaryStats {
	if ts != nil && ts.streams != nil {
		return foldStats(ts, (*Store).ValueDictionaryStats)
	}
	st := ts.vdPlan.Stats()
	if st == nil {
		return nil
	}
	add := func(s *BadgerStore) {
		for i, r := range s.ValueDictionaryStats() {
			st[i].Entries += r.Entries
			st[i].Bytes += r.Bytes
		}
	}
	add(ts.refShard)
	if archive := ts.refArchive.Load(); archive != nil {
		add(archive)
	}
	ts.mu.RLock()
	shards := make([]*EventShard, 0, len(ts.eventShards))
	for _, es := range ts.eventShards {
		shards = append(shards, es)
	}
	ts.mu.RUnlock()
	for _, es := range shards {
		es.shardMu.Lock()
		s := es.store
		es.shardMu.Unlock()
		if s != nil {
			add(s)
		}
	}
	return st
}

func (ts *Store) SetPropertyKeyRegistry(reg *registrypkg.PropertyKeyRegistry) {
	if ts != nil && ts.streams != nil {
		for _, st := range ts.streams {
			st.SetPropertyKeyRegistry(reg)
		}
		return
	}
	if ts == nil {
		return
	}
	// Track the current canonical instance so shards opened LATER (lazy cold/
	// archive, rotation) inject it at open — closing the gap where SetProperty-
	// KeyRegistry only reached already-open shards.
	ts.propKeyReg.Store(reg)
	if ts.refShard != nil {
		ts.refShard.SetPropertyKeyRegistry(reg)
	}
	// es.store under its shardMu, as ValueDictionaryStats reads it (a move
	// or the sweep swaps the handle); a shard being moved, or opened after
	// the snapshot, takes the registry stored above when its handle opens.
	ts.mu.RLock()
	shards := make([]*EventShard, 0, len(ts.eventShards))
	for _, es := range ts.eventShards {
		if es != nil {
			shards = append(shards, es)
		}
	}
	ts.mu.RUnlock()
	for _, es := range shards {
		es.shardMu.Lock()
		if es.store != nil && !es.moving.Load() {
			es.store.SetPropertyKeyRegistry(reg)
		}
		es.shardMu.Unlock()
	}
	if arc := ts.refArchive.Load(); arc != nil {
		arc.SetPropertyKeyRegistry(reg)
	}
}

// Close closes all shards and saves the catalog. Idempotent via sync.Once.
func (ts *Store) Close() error {
	if ts != nil && ts.streams != nil {
		return ts.sClose()
	}
	if ts == nil {
		return ErrNilStore
	}
	if ts.closeCh == nil || ts.refShard == nil {
		return ErrStoreClosed
	}
	var closeErr error
	ts.closeOnce.Do(func() {
		ts.closing.Store(true) // a running move stops instead of holding Close
		ts.stopTick()
		ts.lifecycleMu.Lock()
		defer ts.lifecycleMu.Unlock()

		// Mark the store as closed BEFORE tearing the archive down. The flag
		// is consulted by ensureRefArchive (under archiveMu) so a concurrent
		// reader that observed refArchive==nil cannot lazy-open a fresh
		// archive after Close has already closed it (which would leak a DB
		// handle). archiveMu is taken so the close-vs-open transition is a
		// single critical section: either the open completes before close
		// runs, or close runs first and the open returns ErrStoreClosed.
		ts.archiveMu.Lock()
		ts.closed.Store(true)
		archive := ts.refArchive.Load()
		ts.refArchive.Store(nil)
		ts.archiveMu.Unlock()

		// Stop the idle-close goroutine and the handle sweep (closing, set
		// above, ends a swap before its reopen).
		close(ts.closeCh)
		ts.stopHandleSweep()

		// Save catalog.
		if !ts.inMemory && ts.catalog != nil && !ts.readOnly {
			if err := ts.catalog.Save(); err != nil {
				closeErr = errors.Join(closeErr, fmt.Errorf("graph: save catalog on close: %w", err))
			}
		}

		// Wait for any in-flight checkouts to drain before closing event
		// shard stores. Badger v4 WriteBatch.Flush blocks forever on a
		// closed DB (docs/architecture.md "Badger WriteBatch.Flush() blocks
		// forever on closed DB": closeIdleShards uses the same pattern), so
		// closing while a long-running RunRepair/VerifyShard still holds a
		// checkout would deadlock that caller. Bounded spin-wait (it
		// mirrors the purge protocol's coldShardDrainSpinLimit instead of
		// spinning forever): Close is rare and the wait is normally bounded by
		// whatever outermost admin call is in flight, but a checkin leak
		// elsewhere must not hang Close() forever — report it and proceed
		// anyway, since Close has no fallback but to terminate.
		for _, es := range ts.eventShards {
			if !ts.drainActiveReqsBounded(es.activeReqs.Load) {
				closeErr = errors.Join(closeErr, fmt.Errorf("graph: close event shard %s: %w (checkin leak?)", es.name, ErrDrainTimeout))
			}
		}

		// Close all event shards. Cold shards may have nil stores. Use the
		// shard mutex because closeIdleShards also closes cold stores and
		// clears es.store under this lock.
		// A cold one is sealed first, as the idle close seals it, so the next
		// open counts it and skips it for relationship IDs outside its range
		// without opening it (Sigma RH-S7).
		sealedAny := false
		for _, es := range ts.eventShards {
			es.shardMu.Lock()
			if es.store != nil {
				if !ts.inMemory && es.currentTier() == TierCold && es.activeReqs.Load() == 0 {
					sealedAny = es.snapshotCountsLocked(ts) || sealedAny
				} else if !es.storeRO {
					ts.dropReadLog(es.name, es.store) // a shard that does not seal drops its read log here
				}
				store, writable := es.store, !es.storeRO
				err := store.Close()
				if err != nil {
					closeErr = errors.Join(closeErr, fmt.Errorf("graph: close event shard %s: %w", es.name, err))
				}
				es.clearStoreLocked(ts)
				sealedAny = es.noteCloseLocked(ts, store, writable, err) || sealedAny
			}
			es.shardMu.Unlock()
		}
		if sealedAny && !ts.readOnly { // a read-only store persists no seal
			if err := ts.catalog.Save(); err != nil {
				closeErr = errors.Join(closeErr, fmt.Errorf("graph: save catalog on close: %w", err))
			}
		}

		// Close reference archive if it was open at close time. Drain
		// archiveActiveReqs first so a concurrent AllNodeHistoryIDs /
		// ForEachNodeHistoryID / similar archive reader cannot race the
		// underlying db.Close() — same Badger v4 Flush-on-closed-DB
		// concern as event shards above. Bounded — see the
		// event-shard drain above for the rationale.
		if archive != nil {
			if !ts.drainActiveReqsBounded(ts.archiveActiveReqs.Load) {
				closeErr = errors.Join(closeErr, fmt.Errorf("graph: close ref archive: %w (checkin leak?)", ErrDrainTimeout))
			}
			if err := archive.Close(); err != nil {
				closeErr = errors.Join(closeErr, fmt.Errorf("graph: close ref archive: %w", err))
			}
		}

		// Close reference shard. Drain refActiveReqs first so public
		// store methods that already passed checkOpen cannot have the
		// Badger handle closed underneath a read/write call. Bounded —
		// see the event-shard drain above for the rationale.
		if !ts.drainActiveReqsBounded(ts.refActiveReqs.Load) {
			closeErr = errors.Join(closeErr, fmt.Errorf("graph: close ref shard: %w (checkin leak?)", ErrDrainTimeout))
		}
		if ts.refShard != nil && !ts.readOnly {
			if err := ts.savePendingRegistries(); err != nil {
				closeErr = errors.Join(closeErr, fmt.Errorf("graph: save registries on close: %w", err))
			}
		}
		if ts.refShard != nil {
			if err := ts.saveExactVTLeases(); err != nil { // VTLEASE: a reopen forfeits no ID
				closeErr = errors.Join(closeErr, fmt.Errorf("graph: save exact valid-time leases on close: %w", err))
			}
			ts.dropReadLog("reference", ts.refShard)
			if closeErr == nil {
				closeErr = ts.clearLogInMemoryMark()
			}
			if err := ts.refShard.Close(); err != nil {
				closeErr = errors.Join(closeErr, fmt.Errorf("graph: close ref shard: %w", err))
			}
		}
		if err := ts.closeOwnerIndex(); err != nil {
			closeErr = errors.Join(closeErr, fmt.Errorf("graph: close owner index: %w", err))
		}
		closeErr = errors.Join(closeErr, ts.backgroundError())
	})
	return closeErr
}

// recordBackgroundError appends a background-task failure to the store's
// sticky error set. Once recorded, every subsequent checkout/read/write path
// returns the combined error via backgroundError() and the store fails
// closed. This is intentional "fail loud" behavior for catalog-save
// corruption, idle-shard close failures, and rotation errors that compromise
// persistence integrity.
//
// Operational note: a transient OS-level close error (e.g., an NFS hiccup
// during idle-shard close) produces the same poison effect as a catalog-save
// failure. Once the underlying condition is fixed, RecoverBackgroundError
// re-probes the persistence path and clears the gate without a
// close/re-open cycle.
func (ts *Store) recordBackgroundError(err error) {
	if err == nil {
		return
	}
	ts.bgErrMu.Lock()
	ts.bgErr = errors.Join(ts.bgErr, err)
	ts.bgErrMu.Unlock()
}

// backgroundError returns the sticky background-error set. Once non-nil it
// stays non-nil until either the store is closed and re-opened, or an
// operator runs RecoverBackgroundError after fixing the underlying condition.
func (ts *Store) backgroundError() error {
	ts.bgErrMu.Lock()
	defer ts.bgErrMu.Unlock()
	return ts.bgErr
}

// RecoverBackgroundError attempts to clear the sticky background error after
// the operator has fixed the underlying condition (e.g. the filesystem came
// back after the NFS hiccup that failed an idle-shard close). It re-probes
// the persistence path by atomically saving the shard catalog — the same
// write machinery whose failure modes the background error guards. On a
// successful probe the recorded error is cleared and the store is usable
// again WITHOUT a close/re-open cycle; on a failed probe the original error
// is retained (with the probe failure joined in) and returned.
// It does not cancel an interrupted Clear: the pending marker remains, and
// the next open finishes clearing, including writes made after recovery.
//
// It also lifts the refusal of reference flushes a shard's lost final flush
// set (rowWriterSet.lost); the rows that flush lost stay lost.
//
// Recovery clears the lifecycle gate only — it does not re-verify shard
// data. After close failures on cold shards, run VerifyShard / RunRepair
// before trusting the affected shards for critical reads.
//
// Returns nil when there was no background error to clear.
func (ts *Store) RecoverBackgroundError() error {
	if ts != nil && ts.streams != nil {
		return ts.sRecover()
	}
	if err := ts.checkOpen(); err != nil {
		return err
	}
	ts.bgErrMu.Lock()
	defer ts.bgErrMu.Unlock()
	if ts.bgErr == nil {
		return nil
	}
	if probeErr := ts.catalog.Save(); probeErr != nil {
		ts.bgErr = errors.Join(ts.bgErr, fmt.Errorf("graph: background-error recovery probe (catalog save): %w", probeErr))
		return ts.bgErr
	}
	cleared := ts.bgErr
	ts.bgErr = nil
	ts.rowWriters.mu.Lock()
	ts.rowWriters.lost = nil
	ts.rowWriters.mu.Unlock()
	slog.Warn("tiered store background error cleared after successful recovery probe",
		"cleared", cleared.Error())
	return nil
}

// checkWritable refuses a file-backed write of a read-only store (the
// shards refuse their own writes).
func (ts *Store) checkWritable() error {
	if ts != nil && ts.streams != nil {
		return refusedDoor()
	}
	if ts != nil && ts.readOnly {
		return ErrReadOnly
	}
	return nil
}

func (ts *Store) checkOpen() error {
	if ts == nil {
		return ErrNilStore
	}
	if ts.streams != nil {
		return refusedDoor()
	}
	if ts.closeCh == nil || ts.refShard == nil {
		return ErrStoreClosed
	}
	if ts.closed.Load() {
		return ErrStoreClosed
	}
	return nil
}

func (ts *Store) beginSequentialStoreWideOperation() (func(), error) {
	if ts == nil {
		return func() {}, ErrNilStore
	}
	ts.lifecycleMu.RLock()
	if err := ts.checkOpen(); err != nil {
		ts.lifecycleMu.RUnlock()
		return func() {}, err
	}
	return ts.lifecycleMu.RUnlock, nil
}

// Clear clears all shards, including closed cold event shards.
// It also resets store-level state that lives on the Store itself rather
// than on individual shards: the vector-index map and the tracked temporal
// index labels list (which would otherwise re-install temporal indexes for
// stale labels on the next hot-shard rotation).
//
// Concurrency: takes ts.mu.Lock for the full clear so direct Store callers get
// the same topology exclusion as g.Admin().Reset. Each open event shard is also
// pinned via checkoutStore for the duration of its Clear() call. Without the
// pin, Close (which doesn't take ts.mu and only spin-waits on activeReqs) could
// free the underlying DB while Clear was still touching it — Badger v4 Flush on
// a closed DB blocks forever.
func (ts *Store) Clear() error {
	if ts != nil && ts.streams != nil {
		return ts.sClear()
	}
	if err := ts.checkWritable(); err != nil {
		return err
	}
	releaseLifecycle, err := ts.beginSequentialStoreWideOperation()
	if err != nil {
		return err
	}
	defer releaseLifecycle()

	ts.mu.Lock()
	defer ts.mu.Unlock()
	defer ts.histTopoEpoch.Store(storeutil.NextHistoryEpoch())
	if err := ts.checkOpen(); err != nil {
		return err
	}
	// No settle step of the handle sweep starts while the shards and their
	// anchor are being emptied. A pass that came meanwhile put its shards back
	// and sent no kick, so the end sends one: a Clear that succeeds queues its
	// shards first (below), one that fails leaves the queue as the passes left
	// it and lets the steps run again.
	ts.clearing.Store(true)
	defer func() {
		ts.clearing.Store(false)
		ts.kickHandleSweep()
	}()

	// CLEARSHARDS. The reference shard holds what every shard's rows decode
	// with (the property-key registry), so it is cleared last, after the event
	// shards and the archive. A Clear spans several badger stores and cannot
	// commit at once: the durable pending marker, written first, makes an open
	// that finds it finish the Clear (finishInterruptedClear). The reference
	// shard's own Clear removes the marker with the rest of its metadata.
	ref, refCheckin, err := ts.checkoutRefShard()
	if err != nil {
		return err
	}
	err = ref.MetaSetDurable(clearPendingKey, []byte{1})
	refCheckin()
	if err != nil {
		return fmt.Errorf("graph: clear: mark pending: %w", err)
	}
	if err := clearStepFault("pending marker"); err != nil {
		return err
	}

	restoreIndexMetadata, err := ts.prepareIndexMetadataForClear()
	if err != nil {
		return err
	}
	rollbackIndexMetadata := func(clearErr error) error {
		if restoreIndexMetadata == nil {
			return clearErr
		}
		if restoreErr := restoreIndexMetadata(); restoreErr != nil {
			return fmt.Errorf("%w (index metadata rollback failed: %v)", clearErr, restoreErr)
		}
		return clearErr
	}
	if err := clearStepFault("index files"); err != nil {
		return err
	}

	shards := make([]*EventShard, 0, len(ts.eventShards))
	for _, es := range ts.eventShards {
		shards = append(shards, es)
	}
	for _, es := range shards {
		if err := ts.clearEventShard(es); err != nil {
			return rollbackIndexMetadata(fmt.Errorf("graph: clear event shard %s: %w", es.name, err))
		}
		if err := clearStepFault("event shard"); err != nil {
			return err
		}
	}
	// The unseals of the cleared cold shards (clearEventShard) reach the file
	// before the reference shard's Clear removes the pending marker: a kill
	// after it must not find a seal that counts the rows just removed. The
	// cleared shards' cached statistics go with them.
	for _, es := range shards {
		ts.catalog.UpdateShardStats(es.name, 0, 0)
		ts.catalog.UpdateShardVerified(es.name, false)
	}
	if !ts.inMemory {
		if err := ts.catalog.Save(); err != nil {
			return rollbackIndexMetadata(fmt.Errorf("graph: clear: save catalog after the event shards: %w", err))
		}
	}

	if ts.refArchive.Load() != nil || ts.hasArchiveShard() {
		archive, archiveCheckin, archiveErr := ts.checkoutArchive()
		if archiveErr != nil {
			return rollbackIndexMetadata(archiveErr)
		}
		if archive != nil {
			if err := archive.Clear(); err != nil {
				archiveCheckin()
				return rollbackIndexMetadata(fmt.Errorf("graph: clear ref archive: %w", err))
			}
			archiveCheckin()
		}
	}
	if err := clearStepFault("archive"); err != nil {
		return err
	}
	// The owner index before the reference shard, whose Clear removes the
	// pending marker: a crash before that re-runs the whole Clear at open.
	if err := ts.clearOwnerIndex(); err != nil {
		return rollbackIndexMetadata(err)
	}

	ref, refCheckin, err = ts.checkoutRefShard()
	if err != nil {
		return rollbackIndexMetadata(err)
	}
	if err := ref.Clear(); err != nil {
		refCheckin()
		return rollbackIndexMetadata(fmt.Errorf("graph: clear ref shard: %w", err))
	}
	ts.relLives.reset() // their meta entries went with the reference shard
	ts.nodeLives.reset()
	ts.resetShardCommitFloor()
	if err := ts.resetRelsByMint(ref); err != nil {
		refCheckin()
		return rollbackIndexMetadata(err)
	}
	if err := ref.MetaSet(historyLivesBackfilledKey, []byte{1}); err != nil {
		refCheckin()
		return rollbackIndexMetadata(err)
	}
	refCheckin()
	if err := clearStepFault("reference shard"); err != nil {
		return err
	}

	ts.vectorIdxMu.Lock()
	ts.vectorIndexes = make(map[indexpkg.VectorIndexKey]*indexpkg.VectorIndex)
	if err := ts.persistVectorIndexDefsLocked(); err != nil {
		ts.vectorIdxMu.Unlock()
		return err
	}
	ts.vectorIdxMu.Unlock()

	ts.tempIdxMu.Lock()
	ts.tempIdxLabels = nil
	ts.hfIdxBuckets = make(map[uint16]time.Duration)
	if err := ts.persistTemporalIndexDefsLocked(); err != nil {
		ts.tempIdxMu.Unlock()
		return err
	}
	ts.tempIdxMu.Unlock()
	if err := clearStepFault("index defs"); err != nil {
		return err
	}
	if err := ts.resetCatalogAfterClear(); err != nil {
		return err
	}
	// The cold shards Clear emptied are closed and not sealed: owed to the
	// handle sweep, which seals each empty, so every fan-out drops it
	// unopened. Queued here, once the anchor's index definitions are gone too
	// (a step compares the shard's with them; none ran meanwhile).
	ts.clearing.Store(false)
	for _, es := range shards {
		es.shardMu.Lock()
		ts.sweepOweClosedLocked(es)
		es.shardMu.Unlock()
	}
	return clearStepFault("catalog")
}

// clearPendingKey marks a Clear in progress on the reference shard (see Clear).
const clearPendingKey = "tiered_clear_pending"

// finishInterruptedClear runs a Clear whose process died before it finished:
// New calls it once every shard is registered.
func (ts *Store) finishInterruptedClear() error {
	pending, err := ts.refShard.MetaGet(clearPendingKey)
	if err != nil {
		return fmt.Errorf("graph: read clear marker: %w", err)
	}
	if pending == nil {
		return nil
	}
	if ts.readOnly {
		return fmt.Errorf("graph: read-only open: a Clear was interrupted; open the store writable to finish it: %w", ErrReadOnly)
	}
	slog.Warn("graph: tiered: finishing a Clear interrupted by a crash")
	return ts.Clear()
}

// clearStepFaultForTest (tests only) runs after each durable stage of Clear,
// named by stage; a test may stop the process there.
var clearStepFaultForTest func(stage string) error

func clearStepFault(stage string) error {
	if clearStepFaultForTest != nil {
		return clearStepFaultForTest(stage)
	}
	return nil
}

func (ts *Store) prepareIndexMetadataForClear() (func() error, error) {
	if ts.inMemory {
		return nil, nil
	}

	ts.vectorIdxMu.Lock()
	vectorSnapshot, err := snapshotVectorIndexFile(ts.vectorIdxFile)
	if err == nil {
		err = saveVectorIndexFile(ts.vectorIdxFile, nil)
	}
	if err != nil {
		restoreErr := restoreVectorIndexFile(vectorSnapshot)
		ts.vectorIdxMu.Unlock()
		if restoreErr != nil {
			return nil, fmt.Errorf("graph: clear vector index definitions: %w (rollback failed: %v)", err, restoreErr)
		}
		return nil, fmt.Errorf("graph: clear vector index definitions: %w", err)
	}
	ts.vectorIdxMu.Unlock()

	ts.tempIdxMu.Lock()
	temporalSnapshot, err := snapshotTemporalIndexFile(ts.temporalIdxFile)
	if err == nil {
		err = saveTemporalIndexFile(ts.temporalIdxFile, temporalIndexFileData{})
	}
	if err != nil {
		restoreErr := errors.Join(
			restoreVectorIndexFile(vectorSnapshot),
			restoreTemporalIndexFile(temporalSnapshot),
		)
		ts.tempIdxMu.Unlock()
		if restoreErr != nil {
			return nil, fmt.Errorf("graph: clear temporal index definitions: %w (rollback failed: %v)", err, restoreErr)
		}
		return nil, fmt.Errorf("graph: clear temporal index definitions: %w", err)
	}
	ts.tempIdxMu.Unlock()

	return func() error {
		return errors.Join(
			restoreVectorIndexFile(vectorSnapshot),
			restoreTemporalIndexFile(temporalSnapshot),
		)
	}, nil
}

func (ts *Store) clearEventShard(es *EventShard) error {
	if ts.closed.Load() {
		return ErrStoreClosed
	}
	if ts.inMemory && es.store == nil {
		return nil
	}
	if !es.readOnly || ts.inMemory {
		store, coErr := es.checkoutStore(ts)
		if coErr != nil {
			return coErr
		}
		defer es.checkinStore()
		return store.Clear()
	}

	es.shardMu.Lock()
	defer es.shardMu.Unlock()
	es.waitMoveLocked()

	es.pin()
	defer es.unpin()
	for es.activeReqs.Load() > 1 {
		time.Sleep(time.Millisecond)
	}

	// Every exit that leaves the shard without a handle makes a warm shard cold
	// in memory: a warm shard with no handle would hand out a nil store once
	// the fence lifts; cold, its next access opens it.
	if es.store != nil {
		if err := es.closeStoreLocked(ts, "clear: close shard"); err != nil {
			es.coldInMemoryLocked() // detached and fenced; not cleared
			return err
		}
	}

	// This writable handle removes the shard's rows, so its seal and no-rows
	// mark go first, as before every writable open of a sealed shard: the
	// count doors answer from them. In memory here; Clear saves the catalog
	// once after its event shards, before it removes its pending marker.
	es.dropCachedCounts(ts)
	es.noRows.Store(false)
	ts.catalog.SetShardRecover(es.name, true)
	es.settleTries = 0 // emptied: a shard the sweep gave up on may be settled again
	cold := es.currentTier() == TierCold
	store, err := ts.newShardStore(ts.shardCfg(es.path, false, cold))
	if err != nil {
		es.coldInMemoryLocked()
		return err
	}
	clearErr := store.Clear()
	closeErr := store.Close()
	es.noteCloseLocked(ts, store, cold, closeErr)
	var reopenErr error
	if es.currentTier() == TierWarm && !ts.closed.Load() {
		var reopened *BadgerStore
		if reopened, reopenErr = ts.openBadgerStoreWithRecovery(es.path); reopenErr != nil {
			es.coldInMemoryLocked()
		} else {
			es.setStoreLocked(ts, reopened)
			es.readTransientOpen = false
		}
	}
	return errors.Join(clearErr, closeErr, reopenErr)
}

func (ts *Store) resetCatalogAfterClear() error {
	snapshot := ts.catalog.snapshotShards()
	for _, entry := range snapshot {
		ts.catalog.UpdateShardStats(entry.Name, 0, 0)
		ts.catalog.UpdateShardVerified(entry.Name, false)
	}
	if ts.inMemory {
		return nil
	}
	if err := ts.catalog.Save(); err != nil {
		// Shard data has already been cleared by this point and cannot be
		// reconstructed from catalog metadata. Keep the live catalog aligned
		// with the cleared stores even when durable catalog persistence fails.
		return fmt.Errorf("graph: save catalog after clear: %w", err)
	}
	return nil
}

// --- Internal helpers ---

// openBadgerStore creates a new BadgerStore with the configured defaults.
// For disk-backed stores, name is the relative path under DataDir.
// The shard is always opened writable; read-only opens go through badgerCfg
// (the recovery probe).
func (ts *Store) openBadgerStore(name string) (*BadgerStore, error) {
	return ts.openBadgerStoreMetered(name, nil)
}

func (ts *Store) openBadgerStoreMetered(name string, tally *storecontract.ReadTally) (*BadgerStore, error) {
	if err := ts.requireVolume(name); err != nil {
		return nil, err
	}
	cfg := ts.badgerCfg(name, false)
	cfg.OpenReadTally = tally
	return ts.newShardStore(cfg)
}

// shardDir is the directory of the shard at catalog path rel on its volume
// (volumeOf): every shard path goes through here (SHARD steps 1 and 3).
// New has checked that every cataloged volume is mapped.
func (ts *Store) shardDir(rel string) string {
	root, _ := ts.volumeDir(ts.volumeOf(rel))
	return filepath.Join(root, rel)
}

// requireShardDir fails with fs.ErrNotExist when the directory of a shard the
// catalog already names is missing (a lost or unmounted volume). Badger would
// create an empty directory and the store would answer "not found" for every
// row the shard held. A shard being created (rotation, the first archive, a
// new store) does not call it.
func (ts *Store) requireShardDir(rel string) error {
	if ts.inMemory {
		return nil
	}
	dir := ts.shardDir(rel)
	if _, err := os.Stat(dir); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("graph: shard directory %s is missing: %w", dir, fs.ErrNotExist)
		}
		return fmt.Errorf("graph: shard directory %s: %w", dir, err)
	}
	return nil
}

// openExistingBadgerStore is openBadgerStore for a shard the catalog already
// names: it refuses a missing directory instead of creating one.
func (ts *Store) openExistingBadgerStore(name string) (*BadgerStore, error) {
	if err := ts.requireShardDir(name); err != nil {
		return nil, err
	}
	return ts.openBadgerStore(name)
}

// badgerCfg builds the per-shard BadgerStoreConfig from the tiered store's
// configuration. It is the SINGLE source of truth for shard options — shared by
// openBadgerStore and by the explicit WAL migration in
// openBadgerStoreWithRecovery — so a migration open and the real open can never
// diverge. The per-instance footprint knobs and the per-shard cache byte budget
// pass through to every shard opened through here: reference, hot, warm, lazy
// cold/archive, and rotation-created.
func (ts *Store) badgerCfg(name string, readOnly bool) BadgerStoreConfig {
	cfg := BadgerStoreConfig{
		InMemory:                       ts.inMemory,
		CacheCapacity:                  ts.cacheCap,
		CacheBudgetBytes:               ts.cacheBudgetBytes,
		FlushInterval:                  ts.flushInt,
		ReadOnly:                       readOnly || ts.readOnly,
		Compression:                    ts.compression,
		ZSTDCompressionLevel:           ts.zstdLevel,
		NoCompression:                  ts.noCompression,
		ValueLogFileSize:               ts.valueLogFileSize,
		MemTableSize:                   ts.memTableSize,
		BlockCacheSize:                 ts.blockCacheSize,
		IndexCacheSize:                 ts.indexCacheSize,
		NumCompactors:                  ts.numCompactors,
		NumMemtables:                   ts.numMemtables,
		BaseTableSize:                  ts.baseTableSize,
		TableSizeMultiplier:            ts.tableSizeMultiplier,
		ValueThreshold:                 ts.valueThreshold,
		WriteBuffers:                   ts.writeBuffers,
		EncryptionKey:                  ts.encryptionKey,
		EncryptionKeyRotation:          ts.encryptionKeyRotation,
		PropertyIndexOnDisk:            ts.propertyIndexOnDisk,
		PropertyIndexOnDiskLabels:      ts.propDiskLabels,
		PropertyIndexCurrentOnlyLabels: ts.currentOnlyLabels,
		RelPropertyIndexOnDiskTypes:    ts.relDiskTypes,
		PropertyIndexValidEnd:          ts.validEndDefs,
		TemporalIndexOnDisk:            ts.temporalIndexOnDisk,
		AdjacencyIndexOnDisk:           ts.adjacencyIndexOnDisk,
		LabelIndexOnDisk:               ts.labelIndexOnDisk,
		DisablePlannerStats:            ts.disablePlannerStats,
		HistoryDeltaEncoding:           ts.historyDeltaEncoding,
		OpenImageInterval:              ts.openImageInterval,
		ValidAxis:                      ts.validAxis.Get(),
		AdjacencyByValidStart:          ts.adjByStart,
		SyncWrites:                     ts.syncWrites && !readOnly && !ts.readOnly,
		// One hold flag for every shard: a shard opened during a durable
		// group's hold (rotation, lazy open) starts held.
		SharedFlushHold: &ts.flushHold,
	}
	if ts.tick.on && !cfg.ReadOnly {
		cfg.FlushKick = ts.kickTick
	}
	if len(ts.propDiskLabels) > 0 || len(ts.currentOnlyLabels) > 0 || len(ts.validEndDefs) > 0 {
		cfg.LabelNames = ts.labelNames.Load()
		if cfg.LabelNames == nil {
			cfg.LabelNames = ts.openLabelNames
		}
	}
	if len(ts.relDiskTypes) > 0 {
		cfg.RelTypeNames = ts.relTypeNames.Load()
		if cfg.RelTypeNames == nil {
			cfg.RelTypeNames = ts.openRelTypeNames
		}
	}
	if !ts.inMemory {
		cfg.Dir = ts.shardDir(name)
	}
	cfg.OnCloseCaches = ts.foldClosedCaches
	ts.sizeBlockCache(&cfg, name)
	if ts.parts > 1 && blockCacheKind(name) == ShardEvent {
		// The parts of a day share the day's entity caches.
		if cfg.CacheBudgetBytes > 0 {
			cfg.CacheBudgetBytes = max(cfg.CacheBudgetBytes/int64(ts.parts), 1)
		}
		if cfg.CacheCapacity > 0 {
			cfg.CacheCapacity = max(cfg.CacheCapacity/ts.parts, 1)
		}
	}
	// A shard opened below the hot size (WarmMemTableSize) replays a leftover
	// WAL at the hot size first: a WAL badger cut to its content no longer
	// shows the memtable that wrote it (P0 WALREPLAY).
	cfg.WALReplayMemTableSize = hotMemTableSize(ts.memTableSize)
	// Inject the canonical property-key registry so this shard's loadIndexes can
	// resolve tokenized property keys at open. Nil while the reference shard
	// itself is being opened (it loads the canonical copy from its own meta);
	// set for every shard opened afterwards — hot, warm, lazy cold/archive, and
	// rotation-created shards (all route through here).
	cfg.SharedMutationEpochs = &ts.mutationEpochs
	// No dense ordinals on tiered: a cold shard that idle-closes and reopens
	// would renumber its entities while the store stays open.
	cfg.DisableOrdinals = true
	if reg := ts.propKeyReg.Load(); reg != nil {
		cfg.PropertyKeyRegistry = reg
	}
	cfg.ValueDictionaryPlan = ts.vdPlan
	// Write-ahead hook: before a flush persists rows that reference newly-
	// allocated property-key tokens, commit the shared registry to the reference
	// shard (with fsync) ahead of the row WriteBatch. Set only for non-reference
	// shards (ts.refShard is nil while the reference shard itself is opening — it
	// falls back to committing its own meta, which is the canonical copy).
	if ts.refShard != nil {
		cfg.OnPropertyKeyGrow = func() error {
			reg := ts.propKeyReg.Load()
			if reg == nil {
				return nil
			}
			return ts.refShard.SavePropertyKeyRegistry(reg)
		}
		// Same seam for the commit floor (tieredstore_commit_floor.go): the
		// reference shard keeps it, ahead of this shard's rows.
		cfg.OnCommitFloor = ts.persistShardCommitFloor
	}
	// Every shard, the reference shard too: a reference label's claims live
	// in the owner index (UNIQUELOOK), which runs without SyncWrites, so they
	// are synced before the rows they back become durable. The reference shard
	// then flushes every other open writable shard (flushRowShardsBeforeReference).
	if name == string(ShardReference) {
		cfg.BeforeFlushRows = ts.flushRowShardsBeforeReference
	} else {
		cfg.BeforeFlushRows = ts.syncOwnerIndexBeforeRows
		cfg.OnClose = ts.rowWriterClosed
	}
	// Change-log: slave this shard's LSNs to the store-global allocator and, for
	// non-reference shards, persist the allocator watermark to the reference
	// shard after each log-bearing flush (the reference shard writes its own
	// watermark directly — see changeLogAllocator.persistWatermark). ReadOnly
	// (warm/cold) shards never produce records but still Observe their watermark.
	cfg.ChangeLogInMemory, cfg.ChangeLogInMemoryBytes = ts.logInMemory, ts.logInMemoryBytes
	cfg.OnChangeLogInMemory, cfg.OnChangeLogLost = ts.markLogInMemory, ts.noteLogLost
	if ts.changeLogAlloc != nil && !ts.changeLogAlloc.isPoisoned() {
		cfg.ChangeLog = true
		cfg.ChangeLogSeqSource = ts.changeLogAlloc
		if ts.refShard != nil {
			cfg.OnChangeLogFlush = ts.changeLogAlloc.persistWatermark
		}
	}
	return cfg
}

// openBadgerStoreWithRecovery opens a writable BadgerStore for a warm/cold event
// shard. It probes read-only first so ErrTruncateNeeded from an unclean shutdown
// is recovered by a read-write open, but the returned handle must be mutable:
// existing event entities keep routing to their owner shard after rotation.
func (ts *Store) openBadgerStoreWithRecovery(name string) (*BadgerStore, error) {
	return ts.openShardStoreWithRecovery(name, false, false)
}

// openColdBadgerStoreWithRecovery opens a COLD event shard: like
// openBadgerStoreWithRecovery, but the shard's relationship temporal index
// definitions are discarded instead of rebuilt (a cold shard keeps none —
// the hot + warm bound, shard_index_fanout.go).
func (ts *Store) openColdBadgerStoreWithRecovery(name string, grow bool) (*BadgerStore, error) {
	return ts.openShardStoreWithRecovery(name, true, grow)
}

// shardCfg is badgerCfg plus the cold-shard options.
func (ts *Store) shardCfg(name string, readOnly, cold bool) BadgerStoreConfig {
	return ts.shardOpenCfg(name, readOnly, cold, false)
}

// shardOpenCfg is shardCfg for a writable open of a cold shard that grows
// (EventShard.growNext): it takes MemTableSize instead of the small cold
// memtable (nonHotCfg).
func (ts *Store) shardOpenCfg(name string, readOnly, cold, grow bool) BadgerStoreConfig {
	cfg := ts.badgerCfg(name, readOnly)
	cfg.DropRelTemporalIndexesAtOpen = cold
	// A cold shard is often opened for one read: answer HasHistory by a per-ID
	// key probe instead of a scan of its whole history keyspace.
	cfg.HistoryPresenceProbeOnly = cold
	return ts.nonHotCfg(cfg, cold && !grow)
}

// transientColdBlockCache is the most block cache a transient read-only cold
// handle is given (coldReadCfg).
const transientColdBlockCache = 16 << 20

// transientBlockCache is the block cache of a transient read-only cold handle
// of a store configured with size: size, at most transientColdBlockCache.
func transientBlockCache(size int64) int64 {
	if size == 0 || size > transientColdBlockCache {
		return transientColdBlockCache
	}
	return size
}

// coldReadCfg is shardCfg for the read-only handle a read opens on a closed
// cold shard (openColdReadOnlyLocked). With MaxOpenColdShards 0 that handle is
// one read's: check-in closes it, so what an open allocates is paid again by
// the next read of the same shard (R3). Such a
// handle is configured for it: a block cache of at most transientColdBlockCache
// where the store's BlockCacheSize (0: badger's 256 MB) would have ristretto
// size its counters for the whole of it, 2.4 MB at the stock size, 0.85 MB at
// 64 MB, 0.15 MB here; and badger.Config.TransientRead, which leaves the
// build of what a read may never need to the read that does, or spares it:
// the label maps, which the open builds from one walk of the shard's label
// keys (2.3 MB and a third of the CPU of an open at 50,000 rows) and a point
// read never reads, and the sets of live node, rel and rel-type IDs, which stay
// in the image's encoding (an insert per ID was half the CPU of an open at
// ai-soc's configuration). The answers are the same. full asks for the handle
// configured as every other shard is, which a writable handle also is: the open
// passes it, and it is the open's decision, not this builder's
// (openColdReadOnlyLocked: full when the cap has room; a transient handle is
// installed outside the cap's count and closes at its check-in, also at cap > 0
// when the cap is full: in R3 the third
// cold day of a scan at cap 2 paid the full open on every read).
func (ts *Store) coldReadCfg(name string, full bool) BadgerStoreConfig {
	cfg := ts.shardCfg(name, true, true)
	if full {
		return cfg
	}
	if !cfg.NoBlockCache {
		cfg.BlockCacheSize = transientBlockCache(cfg.BlockCacheSize)
	}
	cfg.TransientRead = true
	return cfg
}

func (ts *Store) openShardStoreWithRecovery(name string, cold, grow bool) (*BadgerStore, error) {
	// Every reopen of a cataloged shard (lazy cold, warm at open, the drop and
	// Clear rollbacks) comes through here.
	if err := ts.requireShardDir(name); err != nil {
		return nil, err
	}
	if ts.readOnly {
		// No migration and no truncation: badger refuses an oversized or torn
		// WAL in read-only mode.
		return ts.newShardStore(ts.shardOpenCfg(name, true, cold, grow))
	}
	// Flush any oversized WAL BEFORE the read-only probe. A read-only open
	// replays WALs into the same MemTableSize-bounded arena as a writable one
	// (badger openMemTables runs before its read-only branch), so an oversized
	// WAL — left when MemTableSize was shrunk on an existing dir — fails the
	// probe with "Arena too small". That is not ErrTruncateNeeded, so without
	// this the probe would abort recovery before the writable open is ever
	// tried. Idempotent and a no-op on clean dirs, stock memtable sizes, and
	// in-memory shards. It flushes at the probe's size (the hot size: a
	// read-only open keeps it) what the probe cannot replay; a leftover WAL
	// the probe can replay but a smaller writable open (WarmMemTableSize, a
	// cold shard's 8 MiB) cannot is flushed by that open's own migration in
	// badger.New, at no less than WALReplayMemTableSize (P0 WALREPLAY). The
	// probe counts an unclean WAL (walTruncations) only when the file is
	// longer than its content: an uncut WAL or one with a zero tail counts; a
	// WAL cut exactly to its content passes the probe and counts 0.
	probeCfg := ts.shardCfg(name, true, true)
	migrateCfg := ts.shardOpenCfg(name, false, cold, grow)
	migrateCfg.MemTableSize = probeCfg.MemTableSize
	if err := badger.MigrateOversizedWAL(migrateCfg); err != nil {
		return nil, fmt.Errorf("graph: WAL migration %s: %w", name, err)
	}
	// The probe is closed right away: open it with the discard option so it
	// skips the relationship temporal rebuild (read-only, it leaves the
	// persisted definitions for the real open).
	probe, err := ts.newShardStore(probeCfg)
	if err == nil {
		if err := probe.Close(); err != nil {
			return nil, fmt.Errorf("graph: recovery probe close %s: %w", name, err)
		}
		return ts.newShardStore(ts.shardOpenCfg(name, false, cold, grow))
	}
	if !isTruncateNeeded(err) {
		return nil, err
	}
	slog.Warn("graph: recovering corrupt WAL by truncation", "shard", name)
	ts.walTruncations.Add(1)
	return ts.newShardStore(ts.shardOpenCfg(name, false, cold, grow))
}

// isTruncateNeeded checks whether the error indicates a Badger WAL truncation
// is required. Badger v4's y.Wrap uses %+v (not %w) when debugMode is off,
// which breaks errors.Is(). We fall back to string matching on the sentinel
// error message as a secondary check.
func isTruncateNeeded(err error) bool {
	if errors.Is(err, badgerv4.ErrTruncateNeeded) {
		return true
	}
	return strings.Contains(err.Error(), badgerv4.ErrTruncateNeeded.Error())
}
