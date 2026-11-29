package badger

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"

	snowflake "github.com/bds421/rho-snowflake-2026"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
	"github.com/dgraph-io/badger/v4/options"
	"github.com/dgraph-io/badger/v4/y"
	"github.com/klauspost/compress/zstd"
)

// zstdSampleBlocks writes event-shaped nodes (host, user, process path,
// command line, address, counters) and some large inline rows into an
// uncompressed store, closes it and cuts its tables into blocks of size:
// table bytes as badger compresses them, 4 KiB blocks (BlockSize) or the
// block of a large inline value.
func zstdSampleBlocks(tb testing.TB, size int) [][]byte {
	tb.Helper()
	dir := tb.TempDir()
	bs, err := New(Config{Dir: dir, NoCompression: true})
	if err != nil {
		tb.Fatalf("New: %v", err)
	}
	for i := range 20000 {
		n := types.NewNode(types.NodeID(snowflake.ID(int64(i+1))), uint16(1+i%5), nil)
		props := map[string]any{
			"host":    fmt.Sprintf("ws-%04d.corp.example", i%700),
			"user":    fmt.Sprintf("user%03d", i%150),
			"image":   []string{`C:\Windows\System32\svchost.exe`, `C:\Program Files\App\app.exe`, "/usr/bin/python3", "/bin/bash"}[i%4],
			"cmdline": fmt.Sprintf("%s --session %d --config /etc/app/%d.conf", []string{"svchost.exe -k netsvcs", "app.exe", "python3 job.py", "bash -c run"}[i%4], i*7919%100000, i%13),
			"dst":     fmt.Sprintf("10.%d.%d.%d:%d", i%4, i%251, i*31%253, 443+i%3),
			"bytes":   int64(i * 1543 % 1000003),
			"ts":      int64(1_760_000_000_000 + i*977),
		}
		if i%2000 == 0 {
			props["payload"] = strings.Repeat(fmt.Sprintf("record %d field=value;", i), 12000) // about 300 KiB
		}
		for k, v := range props {
			if err := n.SetProperty(k, v); err != nil {
				tb.Fatalf("SetProperty: %v", err)
			}
		}
		if err := bs.PutNode(n); err != nil {
			tb.Fatalf("PutNode: %v", err)
		}
	}
	if err := bs.Close(); err != nil {
		tb.Fatalf("Close: %v", err)
	}
	ssts, err := filepath.Glob(filepath.Join(dir, "*.sst"))
	if err != nil || len(ssts) == 0 {
		tb.Fatalf("no tables in %s: %v", dir, err)
	}
	var blocks [][]byte
	for _, p := range ssts {
		data, err := os.ReadFile(p)
		if err != nil {
			tb.Fatalf("read table: %v", err)
		}
		for len(data) >= size {
			blocks = append(blocks, data[:size])
			data = data[size:]
		}
	}
	if len(blocks) == 0 {
		tb.Fatalf("tables hold no %d-byte block", size)
	}
	return blocks
}

// badgerDefaultZSTDEncoder is the encoder badger builds without rho
// (y.ZSTDCompress): klauspost's defaults at the level.
func badgerDefaultZSTDEncoder(level int) (*zstd.Encoder, error) {
	return zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.EncoderLevelFromZstd(level)))
}

// BenchmarkZSTDEncoder compares badger's default encoder with rho's on
// table blocks, all procs compressing at once as a table builder's block
// workers do: MB/s from SetBytes, ratio as uncompressed/compressed bytes.
func BenchmarkZSTDEncoder(b *testing.B) {
	for _, size := range []int{4 << 10, 256 << 10} {
		blocks := zstdSampleBlocks(b, size)
		for _, level := range []int{1, 3} {
			for _, enc := range []struct {
				name string
				mk   func(int) (*zstd.Encoder, error)
			}{{"badger", badgerDefaultZSTDEncoder}, {"rho", func(l int) (*zstd.Encoder, error) {
				return newZSTDEncoder(l, min(runtime.GOMAXPROCS(0), zstdEncoderMaxConcurrency))
			}}} {
				b.Run(fmt.Sprintf("block=%dKiB/level=%d/%s", size>>10, level, enc.name), func(b *testing.B) {
					e, err := enc.mk(level)
					if err != nil {
						b.Fatal(err)
					}
					var in, out int64
					for _, blk := range blocks {
						in += int64(len(blk))
						out += int64(len(e.EncodeAll(blk, nil)))
					}
					b.SetBytes(int64(size))
					b.ResetTimer()
					b.RunParallel(func(pb *testing.PB) {
						dst := make([]byte, 0, size+size/8)
						i := 0
						for pb.Next() {
							dst = e.EncodeAll(blocks[i%len(blocks)], dst[:0])
							i++
						}
					})
					b.ReportMetric(float64(in)/float64(out), "ratio")
				})
			}
		}
	}
}

// zstdFrameSrc is above the window, so a frame of it carries its window
// (no single segment), and compresses differently at levels 1 and 3.
func zstdFrameSrc() []byte {
	var b strings.Builder
	for i := range 40000 {
		fmt.Fprintf(&b, "host=ws-%04d user=u%03d dst=10.%d.%d.1:%d;", i%700, i%150, i%4, i%251, 443+i%3)
	}
	return []byte(b.String())
}

// TestSetProcessZSTDEncoder pins the process's encoder (not parallel: it
// must run before any parallel test compresses with ZSTD). A store open
// installs nothing; SetProcessZSTDEncoder(3, 2) fills badger's slot, a ZSTD
// store at level 1 then writes and reads back through it, badger's own
// y.ZSTDCompress (its level argument ignored past the first call) returns
// exactly rho's level-3 frame with rho's 1 MiB window and not the level-1
// one, a repeated call returns nil, another level or count
// ErrProcessZSTDEncoder, and ZSTDEncoderBytes is the two encoders' bound.
// It fails when a badger bump renames the linknamed y.encoder or
// y.encOnce (the frame is badger's own then). Mutations: an install in
// OpenDB (the open check), installing at the first call's level for every
// later one (the level-1 frame).
func TestSetProcessZSTDEncoder(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{Dir: dir, Compression: options.ZSTD, ZSTDCompressionLevel: 1}
	bs, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	processZSTD.mu.Lock()
	opened := processZSTD.set
	processZSTD.mu.Unlock()
	if opened || badgerZSTDEncoder != nil || ZSTDEncoderBytes() != 0 {
		t.Fatalf("an open installed an encoder: rho's %v, slot %p, bytes %d", opened, badgerZSTDEncoder, ZSTDEncoderBytes())
	}
	if err := SetProcessZSTDEncoder(3, 2); err != nil {
		t.Fatalf("SetProcessZSTDEncoder(3, 2): %v", err)
	}
	id := types.NodeID(snowflake.ID(9))
	big := strings.Repeat("large inline value spanning more than one zstd block;", 6000) // about 320 KiB
	n := types.NewNode(id, 7, nil)
	if err := n.SetProperty("payload", big); err != nil {
		t.Fatal(err)
	}
	if err := bs.PutNode(n); err != nil {
		t.Fatalf("PutNode: %v", err)
	}
	if err := bs.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if bs, err = New(cfg); err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer bs.Close()
	got, err := bs.GetNode(id)
	if err != nil {
		t.Fatalf("GetNode: %v", err)
	}
	if v, _ := got.GetProperty("payload"); v != big {
		t.Fatalf("payload read back %d bytes, want %d", len(fmt.Sprint(v)), len(big))
	}

	src := zstdFrameSrc()
	frame, err := y.ZSTDCompress(nil, src, 1)
	if err != nil {
		t.Fatal(err)
	}
	var h zstd.Header
	if err := h.Decode(frame); err != nil || h.SingleSegment || h.WindowSize != zstdEncoderWindow {
		t.Fatalf("badger's frame: window %d single %v (%v), want rho's %d", h.WindowSize, h.SingleSegment, err, zstdEncoderWindow)
	}
	for _, level := range []int{3, 1} {
		ref, err := newZSTDEncoder(level, 1)
		if err != nil {
			t.Fatal(err)
		}
		if same := string(ref.EncodeAll(src, nil)) == string(frame); same != (level == 3) {
			t.Fatalf("badger's frame equals rho's level-%d frame: %v, want %v", level, same, level == 3)
		}
	}
	if err := SetProcessZSTDEncoder(3, 2); err != nil {
		t.Fatalf("repeated SetProcessZSTDEncoder(3, 2): %v", err)
	}
	for _, c := range [][2]int{{1, 2}, {3, 4}} {
		if err := SetProcessZSTDEncoder(c[0], c[1]); !errors.Is(err, ErrProcessZSTDEncoder) {
			t.Fatalf("SetProcessZSTDEncoder(%d, %d) after (3, 2): %v, want ErrProcessZSTDEncoder", c[0], c[1], err)
		}
	}
	if got, want := ZSTDEncoderBytes(), 2*zstdEncoderBytesEach(3); got != want {
		t.Fatalf("ZSTDEncoderBytes = %d, want %d", got, want)
	}
}

// TestZSTDSlotRefuses pins the refusals on slots of the test's own: a slot
// badger filled first (its Once done without rho) refuses, as do a level
// outside 1-15 and a negative count; a refused call leaves a free slot free.
func TestZSTDSlotRefuses(t *testing.T) {
	var once sync.Once
	var enc *zstd.Encoder
	s := &zstdSlot{once: &once, enc: &enc}
	for _, c := range [][2]int{{0, 1}, {16, 1}, {3, -1}} {
		if err := s.install(c[0], c[1]); err == nil || errors.Is(err, ErrProcessZSTDEncoder) {
			t.Fatalf("install(%d, %d) = %v, want a range error", c[0], c[1], err)
		}
	}
	if err := s.install(1, 0); err != nil || enc == nil || s.bytes() != int64(min(runtime.GOMAXPROCS(0), zstdEncoderMaxConcurrency))*zstdEncoderBytesEach(1) {
		t.Fatalf("install(1, 0) on a free slot: %v, encoder %p, bytes %d", err, enc, s.bytes())
	}
	var badgerOnce sync.Once
	badgerOnce.Do(func() {}) // badger compressed first
	var badgerEnc *zstd.Encoder
	b := &zstdSlot{once: &badgerOnce, enc: &badgerEnc}
	if err := b.install(3, 2); !errors.Is(err, ErrProcessZSTDEncoder) || badgerEnc != nil || b.bytes() != 0 {
		t.Fatalf("install after badger's own: %v, encoder %p, bytes %d; want ErrProcessZSTDEncoder and nothing set", err, badgerEnc, b.bytes())
	}
}

// TestZSTDEncoderBytesBound measures the heap one encoder holds once it
// compressed a block above 128 KiB (the history allocation), rho's and
// badger's default (logged only), at the levels badger maps 1-15 to, against
// zstdEncoderBytesEach. One encoder each, so the measure does not depend on
// which encoders a pool hands out.
func TestZSTDEncoderBytesBound(t *testing.T) {
	src := []byte(strings.Repeat("event host=ws-0001 user=svc proc=/usr/bin/python3 dst=10.0.0.1:443;", 16000)) // about 1 MiB
	for _, level := range []int{1, 3, 6, 10} {
		for _, rho := range []bool{true, false} {
			var held int64
			for range 3 { // the most of three: a free elsewhere lowers one measure
				var before, after runtime.MemStats
				runtime.GC()
				runtime.ReadMemStats(&before)
				enc, err := newZSTDEncoder(level, 1)
				if !rho {
					enc, err = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.EncoderLevelFromZstd(level)), zstd.WithEncoderConcurrency(1))
				}
				if err != nil {
					t.Fatal(err)
				}
				_ = enc.EncodeAll(src, nil)
				runtime.GC()
				runtime.ReadMemStats(&after)
				runtime.KeepAlive(enc)
				held = max(held, int64(after.HeapAlloc)-int64(before.HeapAlloc))
			}
			bound := zstdEncoderBytesEach(level)
			t.Logf("level %d rho %v: one encoder holds %.2f MiB, rho's bound %d MiB", level, rho, float64(held)/(1<<20), bound>>20)
			if rho && held > bound {
				t.Errorf("level %d rho %v: one encoder holds %d bytes, above its bound %d", level, rho, held, bound)
			}
		}
	}
}

// TestTableBuildersMaxFollowsOptions pins that the compaction knobs reach
// badger's effective options and that MemoryAccount.TableBuildersMax is
// tableBuilderBytesMax over them: worked out by hand for an uncompressed
// store with no tables (ratio 1), 0 read-only. Mutation: dropping
// NumCompactors from buildBadgerOptions or the builder bound from
// MemoryAccount fails a row.
func TestTableBuildersMaxFollowsOptions(t *testing.T) {
	const mib = int64(1 << 20)
	dir := t.TempDir()
	cfg := Config{Dir: dir, NoCompression: true, MemTableSize: 16 * mib, NumCompactors: 2, BaseTableSize: 2 * mib, TableSizeMultiplier: 1}
	bs, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	opts := bs.DBForTest().Opts()
	if opts.NumCompactors != 2 || opts.BaseTableSize != 2*mib || opts.TableSizeMultiplier != 1 ||
		opts.MemTableSize != 16*mib || opts.Compression != options.None || opts.NumLevelZeroTablesStall != 15 {
		t.Fatalf("effective options: compactors %d, base table %d, multiplier %d, memtable %d, codec %v, L0 stall %d",
			opts.NumCompactors, opts.BaseTableSize, opts.TableSizeMultiplier, opts.MemTableSize, opts.Compression, opts.NumLevelZeroTablesStall)
	}
	// Largest builder: the L0->L0 one, 2 x 15 tables x 2 x 16 MiB = 960 MiB,
	// so a reused allocator holds 400 MiB: the flush's, 2 x 13 compaction
	// builders' and 8 kept, 35 x 400 MiB; the L0->L0 builder fits in 13 x 400.
	if got, want := bs.MemoryAccount().TableBuildersMax, 35*400*mib; got != want {
		t.Errorf("TableBuildersMax = %d MiB, want %d MiB", got/mib, want/mib)
	}
	if err := bs.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	cfg.ReadOnly = true
	ro, err := New(cfg)
	if err != nil {
		t.Fatalf("read-only New: %v", err)
	}
	defer ro.Close()
	if got := ro.MemoryAccount().TableBuildersMax; got != 0 {
		t.Errorf("read-only TableBuildersMax = %d, want 0 (no flush, no compaction)", got)
	}
}
