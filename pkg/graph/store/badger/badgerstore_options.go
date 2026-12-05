package badger

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	badgerv4 "github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/badger/v4/options"
	"github.com/dgraph-io/badger/v4/skl"
)

// ErrOversizedWAL is returned when a data dir holds a WAL that cannot be safely
// opened at the configured MemTableSize and the store cannot flush it first —
// instead of letting Badger replay it into a too-small arena and abort the whole
// process via log.Fatal/os.Exit. Two cases: a read-only open (which cannot
// flush) over an oversized WAL, and a WAL written under a memtable larger than
// the 1GB cap (a foreign/older writer) that the migration cannot flush within
// supported bounds. The remedy is a single writable open at a large enough
// MemTableSize to migrate the dir first.
var ErrOversizedWAL = errors.New("graph: oversized WAL cannot be opened at the configured MemTableSize")

// ErrInvalidEncryptionKeyLength is returned when Config.EncryptionKey is set
// to a length other than 0 (disabled), 16, 24, or 32 bytes — the AES key
// sizes Badger accepts (AES-128/192/256).
var ErrInvalidEncryptionKeyLength = errors.New("graph: EncryptionKey length must be 0 (disabled), 16, 24, or 32 bytes (AES-128/192/256)")

// effectiveMemTableSize resolves the MemTableSize a Badger open will actually
// use: cfg.MemTableSize when explicitly tuned, else Badger's own stock
// default. Resolved from badgerv4.DefaultOptions rather than hardcoded, so a
// future Badger version bump that changes its default cannot silently desync
// this from reality — DefaultOptions builds a pure struct
// literal, no I/O, so this is a cheap in-memory computation.
func effectiveMemTableSize(cfg Config) int64 {
	if cfg.MemTableSize > 0 {
		return cfg.MemTableSize
	}
	return badgerv4.DefaultOptions("").MemTableSize
}

// ErrEncryptionRequiresBlockCache is returned when Config.EncryptionKey is
// set but Config.BlockCacheSize is 0. Badger PANICS at Open (not a returned
// error) when compression or encryption is enabled and its resolved
// BlockCacheSize is zero — verified against the Badger v4.9.2 source
// (db.go's checkAndSetOptions: "BlockCacheSize should be set since
// compression/encryption are enabled"). New() fails closed with this error
// instead of letting that panic escape; set Config.BlockCacheSize to a
// positive value (e.g. Badger's own stock default, 256MB) to proceed.
var ErrEncryptionRequiresBlockCache = errors.New("graph: EncryptionKey is set but BlockCacheSize is 0; Badger requires a non-zero BlockCacheSize when encryption is enabled — set Config.BlockCacheSize")

// ErrNoBlockCacheNeedsPlainTables is returned when Config.NoBlockCache is set
// without NoCompression, or with an EncryptionKey: badger decompresses and
// decrypts a block into its block cache and panics at Open without one
// (db.go checkAndSetOptions).
var ErrNoBlockCacheNeedsPlainTables = errors.New("graph: NoBlockCache needs NoCompression and no EncryptionKey; badger keeps compressed or encrypted blocks in its block cache")

// ErrEncryptionRequiresIndexCache is returned when Config.EncryptionKey is
// set but Config.IndexCacheSize is 0. Unlike BlockCacheSize (whose Badger
// stock default of 256MB already satisfies Badger's Open-time check),
// Badger's stock IndexCacheSize default is ALSO 0 — so encrypting a store
// without an explicit IndexCacheSize opens successfully but PANICS the
// first time an encrypted SSTable is created (memtable flush or
// compaction): table.go's fetchIndex() unconditionally requires a non-nil
// IndexCache for any table whose data key is set (shouldDecrypt() ==
// true), i.e. every table an encrypted store writes. Verified empirically
// (a live write-flush cycle under EncryptionKey with IndexCacheSize == 0
// panics "Index Cache must be set for encrypted workloads"; the identical
// cycle with IndexCacheSize > 0 succeeds). New() fails closed with this
// error instead of letting that panic escape at the first flush; set
// Config.IndexCacheSize to a positive value to proceed.
var ErrEncryptionRequiresIndexCache = errors.New("graph: EncryptionKey is set but IndexCacheSize is 0; Badger panics on the first encrypted SSTable flush without a non-zero IndexCacheSize — set Config.IndexCacheSize")

// Per-instance footprint tuning bounds. A non-zero Config knob outside its
// range is rejected at New() with a message naming the field, so a bad value
// fails loudly at construction instead of deep inside Badger's Open (or, for
// the memtable floor, with an obscure ValueThreshold panic).
const (
	// minValueLogFileSize / maxValueLogFileSize mirror Badger's own accepted
	// range for ValueLogFileSize: [1MB, 2GB).
	minValueLogFileSize = 1 << 20
	maxValueLogFileSize = 2<<30 - 1
	// minMemTableSize is the floor at badger's 1 MB ValueThreshold: badger's
	// Open rejects a MemTableSize where the threshold exceeds 15% of it, so
	// memtables below ~6.7MB fail; 8MB is the safe, round floor. With a
	// ValueThreshold set, the floor is minSmallMemTableSize and the threshold
	// is checked against 15% of the size (below).
	minMemTableSize      = 8 << 20
	minSmallMemTableSize = 1 << 20
	maxMemTableSize      = 1 << 30
	// minNumCompactors is Badger's documented minimum compactor count.
	minNumCompactors = 2
	// minBaseTableSize / maxBaseTableSize bound BaseTableSize: badger's
	// builder caps its first allocation at 256 MiB (table/builder.go
	// maxAllocatorInitialSz), above which a larger size allocates no more up
	// front; 1 MiB is a floor of rho's, not badger's.
	minBaseTableSize = 1 << 20
	maxBaseTableSize = 256 << 20
	// minZSTDCompressionLevel / maxZSTDCompressionLevel mirror the documented
	// bound in docs/architecture.md "Configuration": ZSTDCompressionLevel
	// (1-15, zero = Badger default 1).
	minZSTDCompressionLevel = 1
	maxZSTDCompressionLevel = 15
	// minValueThreshold keeps rho's small values (counters, meta, index
	// entries) inline: badger returns an empty value for a value-log read it
	// cannot do (iterator.go:158-187). maxValueThreshold is badger's own cap
	// (options.go:201, db.go:146-149).
	minValueThreshold = 1 << 10
	maxValueThreshold = 1 << 20
)

// ValidateMemTableSize reports whether size is a MemTableSize New accepts
// with valueThreshold: 0 (badger's stock) or within [8MB, 1GB], from 1MB with
// a threshold of at most 15% of it. The tiered store checks its
// WarmMemTableSize with it at New.
func ValidateMemTableSize(size, valueThreshold int64) error {
	return validateTuningConfig(Config{MemTableSize: size, ValueThreshold: valueThreshold})
}

// memTableFloor is the smallest MemTableSize cfg's ValueThreshold allows.
func memTableFloor(cfg Config) int64 {
	if cfg.ValueThreshold != 0 {
		return minSmallMemTableSize
	}
	return minMemTableSize
}

// WriteBufferBytes is the most the memtables of a writable open with cfg hold:
// badger allocates each memtable's arena whole (db.go arenaSize) and keeps the
// one written and up to NumMemtables being flushed. A read-only open holds none.
func WriteBufferBytes(cfg Config) int64 {
	if cfg.ReadOnly {
		return 0
	}
	opts := buildBadgerOptions(cfg)
	batch := opts.MemTableSize * 15 / 100
	arena := opts.MemTableSize + batch + batch/int64(skl.MaxNodeSize)*int64(skl.MaxNodeSize)
	return arena * int64(opts.NumMemtables+1)
}

// takeWriteBuffers takes cfg's write buffers from its allowance before the
// open that allocates them; give returns them after that handle's close.
func takeWriteBuffers(cfg Config) (give func(), err error) {
	n := WriteBufferBytes(cfg)
	if cfg.WriteBuffers == nil || n == 0 {
		return func() {}, nil
	}
	what := cfg.Dir
	if what == "" {
		what = "a shard in memory"
	}
	if err := cfg.WriteBuffers.Take(n, what); err != nil {
		return nil, err
	}
	return func() { cfg.WriteBuffers.Give(n) }, nil
}

// OpenDBWithin is OpenDB for cfg under its write buffer allowance, for a side
// index beside the store's shards; give is called once after the db's Close.
func OpenDBWithin(cfg Config) (db *badgerv4.DB, give func(), err error) {
	if give, err = takeWriteBuffers(cfg); err != nil {
		return nil, nil, err
	}
	if db, err = OpenDB(buildBadgerOptions(cfg)); err != nil {
		give()
		return nil, nil, err
	}
	return db, give, nil
}

// validateTuningConfig rejects out-of-range per-instance footprint knobs. Zero
// means "keep Badger's stock default" for every knob and always validates.
func validateTuningConfig(cfg Config) error {
	if err := validateHistoryAnchorInterval(cfg.HistoryAnchorInterval); err != nil {
		return err
	}
	if cfg.ValueLogFileSize != 0 &&
		(cfg.ValueLogFileSize < minValueLogFileSize || cfg.ValueLogFileSize > maxValueLogFileSize) {
		return fmt.Errorf("graph: ValueLogFileSize %d out of range [1MB, 2GB)", cfg.ValueLogFileSize)
	}
	if cfg.MemTableSize != 0 &&
		(cfg.MemTableSize < memTableFloor(cfg) || cfg.MemTableSize > maxMemTableSize) {
		return fmt.Errorf("graph: MemTableSize %d out of range [8MB, 1GB] (from 1MB with a ValueThreshold of at most 15%% of it)", cfg.MemTableSize)
	}
	if cfg.WALReplayMemTableSize != 0 &&
		(cfg.WALReplayMemTableSize < memTableFloor(cfg) || cfg.WALReplayMemTableSize > maxMemTableSize) {
		return fmt.Errorf("graph: WALReplayMemTableSize %d out of range [8MB, 1GB] (from 1MB with a ValueThreshold of at most 15%% of it)", cfg.WALReplayMemTableSize)
	}
	if cfg.ValueThreshold != 0 {
		// badger also refuses a threshold above its transaction limit, 15% of
		// MemTableSize (db.go:136, :153-157): at rho's 8 MB floor that is
		// 1,258,291 bytes, above the cap, but checked against the effective
		// size all the same.
		limit := min(int64(maxValueThreshold), effectiveMemTableSize(cfg)*15/100)
		if cfg.ValueThreshold < minValueThreshold || cfg.ValueThreshold > limit {
			return fmt.Errorf("graph: ValueThreshold %d out of range [1KB, %d] (1MB, at most 15%% of MemTableSize)", cfg.ValueThreshold, limit)
		}
	}
	if cfg.BlockCacheSize < 0 {
		return fmt.Errorf("graph: BlockCacheSize %d must not be negative", cfg.BlockCacheSize)
	}
	if cfg.ChangeLogInMemoryBytes < 0 {
		return fmt.Errorf("graph: ChangeLogInMemoryBytes %d must not be negative", cfg.ChangeLogInMemoryBytes)
	}
	if err := ValidateBlockCache(cfg); err != nil {
		return err
	}
	if cfg.IndexCacheSize < 0 {
		return fmt.Errorf("graph: IndexCacheSize %d must not be negative", cfg.IndexCacheSize)
	}
	if cfg.NumCompactors != 0 && cfg.NumCompactors < minNumCompactors {
		return fmt.Errorf("graph: NumCompactors %d must be 0 (badger default) or at least 2", cfg.NumCompactors)
	}
	if cfg.NumMemtables < 0 {
		return fmt.Errorf("graph: NumMemtables %d must be 0 (badger default) or at least 1", cfg.NumMemtables)
	}
	if cfg.BaseTableSize != 0 && (cfg.BaseTableSize < minBaseTableSize || cfg.BaseTableSize > maxBaseTableSize) {
		return fmt.Errorf("graph: BaseTableSize %d out of range [1MB, 256MB]", cfg.BaseTableSize)
	}
	if cfg.TableSizeMultiplier < 0 {
		return fmt.Errorf("graph: TableSizeMultiplier %d must be 0 (badger default) or at least 1", cfg.TableSizeMultiplier)
	}
	if cfg.ZSTDCompressionLevel != 0 &&
		(cfg.ZSTDCompressionLevel < minZSTDCompressionLevel || cfg.ZSTDCompressionLevel > maxZSTDCompressionLevel) {
		return fmt.Errorf("graph: ZSTDCompressionLevel %d out of range [1, 15]", cfg.ZSTDCompressionLevel)
	}
	if cfg.NoCompression && cfg.Compression != options.None {
		return fmt.Errorf("graph: NoCompression conflicts with Compression %s; set one of them", compressionName(cfg.Compression))
	}
	if cfg.EncryptionKeyRotation < 0 {
		return fmt.Errorf("graph: EncryptionKeyRotation %s must not be negative", cfg.EncryptionKeyRotation)
	}
	return nil
}

// ValidateBlockCache refuses a NoBlockCache that badger would panic on
// (ErrNoBlockCacheNeedsPlainTables) or that conflicts with a BlockCacheSize;
// New runs it, and so must an open of BadgerOptions outside New.
func ValidateBlockCache(cfg Config) error {
	if cfg.NoBlockCache && cfg.BlockCacheSize != 0 {
		return fmt.Errorf("graph: NoBlockCache conflicts with BlockCacheSize %d; set one of them", cfg.BlockCacheSize)
	}
	if cfg.NoBlockCache && (!cfg.NoCompression || len(cfg.EncryptionKey) > 0) {
		return ErrNoBlockCacheNeedsPlainTables
	}
	return nil
}

// validateEncryptionConfig rejects an EncryptionKey length Badger cannot use,
// and a combination that would otherwise reach Badger's Open and PANIC (see
// ErrEncryptionRequiresBlockCache). Zero-length key (encryption disabled)
// always validates regardless of BlockCacheSize.
func validateEncryptionConfig(cfg Config) error {
	switch len(cfg.EncryptionKey) {
	case 0, 16, 24, 32:
		// ok
	default:
		return fmt.Errorf("%w: got %d bytes", ErrInvalidEncryptionKeyLength, len(cfg.EncryptionKey))
	}
	if len(cfg.EncryptionKey) > 0 && cfg.BlockCacheSize == 0 {
		return ErrEncryptionRequiresBlockCache
	}
	if len(cfg.EncryptionKey) > 0 && cfg.IndexCacheSize == 0 {
		return ErrEncryptionRequiresIndexCache
	}
	return nil
}

// BadgerOptions is the badger options a store opened with cfg uses (the same
// single construction path): for a side index beside the store's shards, such
// as tiered's owner index (SHARD step 10), so it checksums, logs, encrypts
// and syncs as they do.
func BadgerOptions(cfg Config) badgerv4.Options { return buildBadgerOptions(cfg) }

// buildBadgerOptions translates a Config into Badger options. It is the SINGLE
// option-construction path — shared by New's open and the WAL-migration open —
// so the two can never drift (the ai-assisted-soc precedent: four hand-written
// option literals silently diverged). Every per-instance footprint knob is
// applied only when non-zero, so zero preserves Badger's stock default.
func buildBadgerOptions(cfg Config) badgerv4.Options {
	opts := badgerv4.DefaultOptions(cfg.Dir)
	// This store serializes all writes through its own buffer (appendOps → one
	// WriteBatch) and guards same-entity mutations with the 256-shard entity-lock
	// manager, so it owns conflict semantics above Badger. Metadata writes are
	// blind Sets; recovery's generation update exclusively owns the database.
	// No path relies on Badger's
	// per-commit read-conflict oracle (key fingerprinting on every txn) — it is
	// pure overhead here; disable it.
	opts = opts.WithDetectConflicts(false)
	if cfg.InMemory {
		opts = opts.WithInMemory(true)
	}
	if cfg.ReadOnly {
		opts = opts.WithReadOnly(true)
	}
	// badger reports a failed value-log read only by log: never nil
	// (BADGERLOG). Its info and debug lines go to slog's Debug level.
	opts = opts.WithLogger(badgerLogger(cfg))
	// Verify table blocks on read and value-log values (VERIFY): without
	// them a flipped byte reached callers as data or panicked badger
	// (measured before the change).
	opts = opts.WithChecksumVerificationMode(options.OnBlockRead).WithVerifyValueChecksum(true)
	if cfg.SyncWrites && !cfg.ReadOnly {
		opts = opts.WithSyncWrites(true)
	}
	// options.None is Compression's zero value and keeps badger's default
	// (Snappy), so only NoCompression selects it.
	switch {
	case cfg.NoCompression:
		opts = opts.WithCompression(options.None)
	case cfg.Compression != options.None:
		opts = opts.WithCompression(cfg.Compression)
	}
	if cfg.ZSTDCompressionLevel > 0 {
		opts = opts.WithZSTDCompressionLevel(cfg.ZSTDCompressionLevel)
	}
	if cfg.ValueLogFileSize > 0 {
		opts = opts.WithValueLogFileSize(cfg.ValueLogFileSize)
	}
	if cfg.MemTableSize > 0 {
		opts = opts.WithMemTableSize(cfg.MemTableSize)
	}
	if cfg.ValueThreshold > 0 {
		opts = opts.WithValueThreshold(cfg.ValueThreshold)
	}
	if cfg.BlockCacheSize > 0 {
		opts = opts.WithBlockCacheSize(cfg.BlockCacheSize)
	} else if cfg.NoBlockCache {
		opts = opts.WithBlockCacheSize(0)
	}
	if cfg.IndexCacheSize > 0 {
		opts = opts.WithIndexCacheSize(cfg.IndexCacheSize)
	}
	if cfg.NumCompactors > 0 {
		opts = opts.WithNumCompactors(cfg.NumCompactors)
	}
	if cfg.NumMemtables > 0 {
		opts = opts.WithNumMemtables(cfg.NumMemtables)
	}
	if cfg.BaseTableSize > 0 {
		opts = opts.WithBaseTableSize(cfg.BaseTableSize)
	}
	if cfg.TableSizeMultiplier > 0 {
		opts.TableSizeMultiplier = cfg.TableSizeMultiplier // badger has no With setter for it
	}
	if len(cfg.EncryptionKey) > 0 {
		opts = opts.WithEncryptionKey(cfg.EncryptionKey)
	}
	if cfg.EncryptionKeyRotation > 0 {
		opts = opts.WithEncryptionKeyRotationDuration(cfg.EncryptionKeyRotation)
	}
	if badgerOptionsHook != nil {
		opts = badgerOptionsHook(opts)
	}
	return opts
}

// badgerOptionsHook, nil outside tests, adjusts the options of every open
// last: the lend cost bench and test (LENDCOST) shrink the level sizes so a
// small store spreads its rows over L0 to L3.
var badgerOptionsHook func(badgerv4.Options) badgerv4.Options

// MigrateOversizedWAL one-time flushes WAL files written under a LARGER
// MemTableSize than cfg now configures, so a subsequent open at the smaller
// size does not fail with "Arena too small" while replaying them.
//
// The failure mode (caught only by a real production data dump, never by unit
// tests against a clean Close): a data dir copied from a RUNNING server — or
// left by a crash — holds live `.mem` WAL files. Badger replays each WAL into
// an arena sized by the CURRENT MemTableSize; entries beyond it abort the open.
// A clean Close flushes memtables to SSTs and deletes the WALs, so this is
// invisible until you meet real data.
//
// Badger creates each WAL at exactly 2x the memtable that wrote it, so the
// original size is recoverable from the file size. One open/close cycle at that
// recovered size flushes and deletes the WALs; the caller then opens at the
// tuned size. Runs only when an oversized WAL actually exists — clean dirs (no
// `.mem` files at all, or none larger than 2x the configured memtable) skip
// straight through.
//
// IMPORTANT (read-only probe): a read-only Badger open replays WALs into the
// same MemTableSize-bounded arena (badger memtable.go openMemTables runs before
// the read-only branch), so it ALSO fails on an oversized WAL — and "Arena too
// small" is not ErrTruncateNeeded. The tiered store therefore calls this
// EXPLICITLY before its read-only recovery probe; New runs it on the writable
// open. Both are gated to a writable, on-disk store; the comparison uses the
// EFFECTIVE MemTableSize (effectiveMemTableSize — cfg.MemTableSize when tuned,
// else Badger's own stock default), not a raw cfg.MemTableSize > 0 check:
// reverting an explicitly-tuned dir back to MemTableSize: 0
// ("use stock") is itself a shrink whenever stock is smaller than the
// previous tuning, and un-gating on ">0" alone would skip exactly that
// transition, reproducing the "Arena too small" os.Exit already fixed for the
// explicit-to-smaller-explicit case.
// Idempotent: a second call after the flush finds nothing to do.
//
// A cut WAL (P0 WALREPLAY):
// a writable open replays a leftover WAL and cuts the file to its
// content (badger memtable.go:212) before the memtable is flushed. A WAL that
// survives a second crash in that window is its content's size, not 2x its
// memtable, so the file size understates the memtable that wrote it: a cut
// 11 MiB WAL looks as if it fits 2 x 8 MiB, a cut 20 MiB one is flushed at
// 10 MiB, and both end the process in badger. cfg.WALReplayMemTableSize is the
// largest memtable the directory's owner opens it with: below it, any leftover
// WAL is flushed at max(that size, the file size / 2) first. Not covered: a
// MemTableSize lowered between runs with no such floor, plus the double crash
// (the old size is then unknown).
func MigrateOversizedWAL(cfg Config) error {
	if cfg.Dir == "" || cfg.InMemory {
		return nil
	}
	target := effectiveMemTableSize(cfg)
	maxWAL, err := maxWALFileSize(cfg.Dir)
	if err != nil {
		return err
	}
	floor := cfg.WALReplayMemTableSize
	if maxWAL == 0 || (maxWAL <= 2*target && floor <= target) {
		return nil // no WAL, or WALs that fit the configured (or stock) arena
	}

	// The flush open must size its arena to the WAL's ORIGINAL memtable
	// (maxWAL/2, or the owner's floor when the WAL may have been cut). If that
	// exceeds the 1GB cap, the WAL was written under a memtable larger than
	// this library supports (a foreign or pre-cap writer): opening at the
	// clamped 1GB would replay it into a too-small arena and os.Exit — the
	// exact crash this function exists to prevent. Fail closed BEFORE opening
	// instead.
	recovered := max(maxWAL/2, floor)
	if recovered > maxMemTableSize {
		return fmt.Errorf("%w: WAL in %s is %d bytes (written under a memtable larger than the 1GB cap); cannot flush within supported bounds",
			ErrOversizedWAL, cfg.Dir, maxWAL)
	}

	// Open once at the WALs' original memtable size to flush them, then close
	// (which deletes the flushed WALs). Reuse buildBadgerOptions so the flush
	// open matches the real open in every other respect. ReadOnly is forced
	// off: we must write to flush.
	flushCfg := cfg
	flushCfg.ReadOnly = false
	flushCfg.MemTableSize = recovered
	if cfg.Logger != nil {
		cfg.Logger.Infof("graph: flushing oversized WAL before memtable shrink: dir=%s wal_bytes=%d flush_memtable=%d target_memtable=%d",
			cfg.Dir, maxWAL, flushCfg.MemTableSize, target)
	}
	db, give, err := OpenDBWithin(flushCfg)
	if err != nil {
		return fmt.Errorf("graph: WAL migration open %s: %w", cfg.Dir, err)
	}
	defer give()
	// A tiered owner can call migration before New. Preserve the dirty-WAL
	// witness here before raw Close removes the files: a surviving close
	// header alone cannot vouch for a partially applied history index.
	format, guardErr := verifyAndStampWireFormatVersion(db, true, nil)
	if guardErr == nil {
		_, _, guardErr = prepareAsOfIndexOpen(db, format, false, true, nil)
	}
	if guardErr != nil {
		return errors.Join(guardErr, db.Close())
	}
	if err := db.Close(); err != nil {
		return fmt.Errorf("graph: WAL migration close %s: %w", cfg.Dir, err)
	}
	return nil
}

// guardReadOnlyOversizedWAL returns ErrOversizedWAL when a read-only open at
// the EFFECTIVE MemTableSize (effectiveMemTableSize — cfg.MemTableSize when
// tuned, else Badger's own stock default; same rationale as
// MigrateOversizedWAL) would replay an oversized WAL and terminate the
// process. A read-only open cannot flush, so there is no in-place recovery —
// the caller must do one writable open (which migrates) first. Gated by
// New() to on-disk, read-only opens.
func guardReadOnlyOversizedWAL(cfg Config) error {
	target := effectiveMemTableSize(cfg)
	maxWAL, err := maxWALFileSize(cfg.Dir)
	if err != nil {
		return err
	}
	if maxWAL <= 2*target {
		return nil
	}
	return fmt.Errorf("%w: read-only open at MemTableSize=%d cannot replay the %d-byte WAL in %s; open writable once to migrate first",
		ErrOversizedWAL, target, maxWAL, cfg.Dir)
}

// maxWALFileSize returns the largest apparent .mem (WAL) file size in dir, or 0
// if the dir has none or does not exist. Badger creates each WAL at exactly 2x
// the memtable that wrote it, so this is how the original memtable size is
// recovered.
func maxWALFileSize(dir string) (int64, error) {
	n, _, err := walFileState(dir)
	return n, err
}

// walFileState retains existence separately from size: zero/truncated WALs
// are evidence of an interrupted close, even though they need no size guard.
func walFileState(dir string) (int64, bool, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, false, nil // fresh dir — nothing to scan
		}
		return 0, false, fmt.Errorf("graph: scan %s for WAL files: %w", dir, err)
	}
	var maxWAL int64
	present := false
	for _, e := range entries {
		if filepath.Ext(e.Name()) != ".mem" {
			continue
		}
		present = true
		info, err := e.Info()
		if err != nil {
			return 0, true, fmt.Errorf("graph: stat WAL %s: %w", e.Name(), err)
		}
		if info.Size() > maxWAL {
			maxWAL = info.Size()
		}
	}
	return maxWAL, present, nil
}

// compressionName names a badger codec for an error (options.CompressionType
// has no String method).
func compressionName(c options.CompressionType) string {
	switch c {
	case options.None:
		return "None"
	case options.Snappy:
		return "Snappy"
	case options.ZSTD:
		return "ZSTD"
	}
	return fmt.Sprintf("%d", c)
}
