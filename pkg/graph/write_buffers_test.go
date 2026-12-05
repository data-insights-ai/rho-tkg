package graph_test

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/data-insights-ai/rho-tkg/v4/internal/testtier"
	graphpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/badger"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/tiered"
)

// sbConfig is a store of day shards in up to parts parts with write buffers of 2 MB under wb.
func sbConfig(dir string, parts int, wb *storepkg.WriteBuffers) tiered.Config {
	return tiered.Config{
		DataDir: dir, RefLabels: []string{"P"},
		ShardWindow: 24 * time.Hour, ShardWindowLocation: time.UTC,
		MintAtValidFrom: true, RelsByMint: true, AdjacencyByValidStart: true,
		Clock:     func() time.Time { return ptDay.Add(36 * time.Hour) },
		ColdAfter: 400 * 24 * time.Hour, AdjacencyIndexOnDisk: true, LabelIndexOnDisk: true, PropertyIndexOnDisk: true,
		DisablePlannerStats: true, NoCompression: true,
		BlockCacheSizeFor: func(tiered.BlockCacheOpen) int64 { return 0 },
		MemTableSize:      2 << 20, WarmMemTableSize: 2 << 20, ValueThreshold: 256 << 10, NumMemtables: 1,
		Parts: parts, WriteBuffers: wb,
	}
}

// One allowance bounds the write buffers of a store over all its days and parts: a
// store whose first handles do not fit is refused at New, a day or a part that does
// not fit is refused by name before it opens, and the close gives everything back.
func TestWriteBuffers_OneAllowanceBoundsTheWriteBuffers(t *testing.T) {
	testtier.Slow(t)
	handle := badger.WriteBufferBytes(badger.Config{MemTableSize: 2 << 20, ValueThreshold: 256 << 10, NumMemtables: 1})

	short := storepkg.NewWriteBuffers(handle + handle/2)
	if _, err := tiered.New(sbConfig(t.TempDir(), 0, short)); !errors.Is(err, storepkg.ErrWriteBufferAllowance) {
		t.Fatalf("a store whose first handles do not fit: %v, want ErrWriteBufferAllowance", err)
	}
	if short.Held() != 0 {
		t.Fatalf("the refused open holds %d bytes", short.Held())
	}

	// open is a store with that many parts after its open and one unique key.
	open := func(parts int, wb *storepkg.WriteBuffers) *graphpkg.Graph {
		t.Helper()
		st, err := tiered.New(sbConfig(t.TempDir(), parts, wb))
		if err != nil {
			t.Fatal(err)
		}
		g, err := graphpkg.New(graphpkg.Config{Store: st, UntimedValidStart: graphpkg.UntimedUnbounded})
		if err != nil {
			_ = st.Close()
			t.Fatal(err)
		}
		if err := g.Constraints().CreateUnique(context.Background(), "P", "key"); err != nil {
			_ = g.Close()
			t.Fatal(err)
		}
		return g
	}
	one := storepkg.NewWriteBuffers(1 << 40)
	g := open(0, one)
	first := one.Held()
	if first < 2*handle || first%handle != 0 {
		t.Fatalf("one store holds %d bytes after its open, want whole handles of %d, at least two", first, handle)
	}
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
	if one.Held() != 0 {
		t.Fatalf("the closed store holds %d bytes", one.Held())
	}

	// A writer in the second part of four: each day takes its first part and that part, and two days fit.
	wb := storepkg.NewWriteBuffers(first + 4*handle + handle/2)
	g = open(4, wb)
	if wb.Held() != first {
		t.Fatalf("four parts hold %d bytes after the open, want one store's %d", wb.Held(), first)
	}
	ctx := storepkg.WithWriter(context.Background(), 4)
	a, _, errA := g.Nodes().GetOrCreateByKey(ctx, "P", "key", "a", nil)
	b, _, errB := g.Nodes().GetOrCreateByKey(ctx, "P", "key", "b", nil)
	if err := errors.Join(errA, errB); err != nil {
		t.Fatal(err)
	}
	var refused error
	days := 0
	for ; days < 8 && refused == nil; days++ {
		at := ptDay.Add(-time.Duration(days) * 24 * time.Hour).UnixMilli()
		_, refused = g.Rels().AddByID(ctx, "E", a.ID(), b.ID(), map[string]any{"tkg_valid_from": at, "rec": "r" + strconv.Itoa(days)})
	}
	if !errors.Is(refused, storepkg.ErrWriteBufferAllowance) {
		t.Fatalf("after %d days: %v, want a day refused with ErrWriteBufferAllowance", days, refused)
	}
	if wb.Peak() > wb.Limit() || wb.Held() > wb.Limit() {
		t.Fatalf("held %d, peak %d of an allowance of %d", wb.Held(), wb.Peak(), wb.Limit())
	}
	if n, err := g.Rels().CountByType("E"); err != nil || n != days-1 {
		t.Fatalf("%d edges written before the refusal (%v), want %d", n, err, days-1)
	}
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
	if wb.Held() != 0 {
		t.Fatalf("the closed store holds %d bytes", wb.Held())
	}
}
