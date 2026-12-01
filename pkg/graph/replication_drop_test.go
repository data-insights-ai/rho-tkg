package graph_test

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	graphpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
	tkgio "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/io"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/badger"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/memory"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/sharded"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/tiered"
)

func addItems(t *testing.T, g *graphpkg.Graph, n int) uint64 {
	t.Helper()
	for i := 0; i < n; i++ {
		if _, err := g.Nodes().Add(context.Background(), []string{"Item"}, map[string]any{"i": int64(i)}); err != nil {
			t.Fatalf("Add: %v", err)
		}
	}
	last, err := g.Replication().LastCommittedLSN()
	if err != nil {
		t.Fatalf("LastCommittedLSN: %v", err)
	}
	return last
}

// watchThrough follows the feed with Watch from fromLSN up to last, dropping
// what it has read after every batch of five records, and returns the LSNs read.
func watchThrough(t *testing.T, g *graphpkg.Graph, fromLSN, last uint64) []uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var seen []uint64
	for rec, err := range g.Replication().Watch(ctx, fromLSN) {
		if err != nil {
			t.Fatalf("Watch: %v", err)
		}
		seen = append(seen, rec.LSN)
		if len(seen)%5 == 0 || rec.LSN == last {
			if err := g.Replication().DropChangesThrough(ctx, rec.LSN); err != nil {
				t.Fatalf("DropChangesThrough(%d): %v", rec.LSN, err)
			}
		}
		if rec.LSN == last {
			break
		}
	}
	return seen
}

// logStores opens a graph with the change log on over each store that can
// drop the read part of its log.
var logStores = map[string]func(t *testing.T) *graphpkg.Graph{
	"memory": func(t *testing.T) *graphpkg.Graph {
		g, err := graphpkg.New(graphpkg.Config{Store: memory.New(memory.WithChangeLog())})
		if err != nil {
			t.Fatalf("graph.New: %v", err)
		}
		return g
	},
	"badger": func(t *testing.T) *graphpkg.Graph {
		bs, err := badger.New(badger.Config{InMemory: true, ChangeLog: true, SyncWrites: true}) // each write durable
		if err != nil {
			t.Fatalf("badger.New: %v", err)
		}
		g, err := graphpkg.New(graphpkg.Config{Store: bs})
		if err != nil {
			t.Fatalf("graph.New: %v", err)
		}
		return g
	},
	"tiered": func(t *testing.T) *graphpkg.Graph {
		ts, err := tiered.New(tiered.Config{InMemory: true, ChangeLog: true, ShardWindow: 24 * time.Hour})
		if err != nil {
			t.Fatalf("tiered.New: %v", err)
		}
		g, err := graphpkg.New(graphpkg.Config{Store: ts})
		if err != nil {
			t.Fatalf("graph.New: %v", err)
		}
		return g
	},
}

// A consumer follows the log with Watch and drops each batch it has read: it
// reads every record once, and every door that reads below the dropped
// records fails instead of returning a gap.
func TestReplicationDropChangesThrough(t *testing.T) {
	for name, open := range logStores {
		t.Run(name, func(t *testing.T) {
			g := open(t)
			defer g.Close()
			replicationDropChangesThrough(t, g)
		})
	}
	ctx := context.Background()
	off, err := graphpkg.New(graphpkg.Config{Store: memory.New()})
	if err != nil {
		t.Fatalf("graph.New: %v", err)
	}
	defer off.Close()
	if err := off.Replication().DropChangesThrough(ctx, 0); !errors.Is(err, graphpkg.ErrCapabilityNotSupported) {
		t.Fatalf("DropChangesThrough with the log off = %v; want ErrCapabilityNotSupported", err)
	}
}

func replicationDropChangesThrough(t *testing.T, g *graphpkg.Graph) {
	repl := g.Replication()
	ctx := context.Background()

	last := addItems(t, g, 20)
	seen := watchThrough(t, g, 1, last)
	if uint64(len(seen)) != last || seen[0] != 1 {
		t.Fatalf("Watch read LSNs %v; want 1..%d", seen, last)
	}
	floor, err := repl.ChangeLogFloor()
	if err != nil || floor != last {
		t.Fatalf("ChangeLogFloor = %d, %v; want %d", floor, err, last)
	}
	if got, err := repl.LastCommittedLSN(); err != nil || got != last {
		t.Fatalf("LastCommittedLSN after the drops = %d, %v; want %d", got, err, last)
	}

	next := addItems(t, g, 3)
	if again := watchThrough(t, g, floor+1, next); len(again) == 0 || again[0] != floor+1 {
		t.Fatalf("Watch from the floor + 1 read %v; want from %d", again, floor+1)
	}
	floor = next

	watchCtx, stopWatch := context.WithTimeout(ctx, time.Second)
	defer stopWatch()
	var watchErr error
	for _, err := range repl.Watch(watchCtx, floor) {
		watchErr = err
		break
	}
	if !errors.Is(watchErr, graphpkg.ErrChangesDropped) {
		t.Fatalf("Watch from the dropped LSN %d = %v; want ErrChangesDropped", floor, watchErr)
	}
	if _, err := repl.ChangeFeed(floor-1, 0); !errors.Is(err, graphpkg.ErrChangesDropped) {
		t.Fatalf("ChangeFeed below the floor = %v; want ErrChangesDropped", err)
	}
	var buf bytes.Buffer
	if err := g.IO().ExportSince(&buf, tkgio.Cursor{}); !errors.Is(err, graphpkg.ErrChangesDropped) || buf.Len() != 0 {
		t.Fatalf("ExportSince(zero cursor) = %v with %d bytes written; want ErrChangesDropped and nothing written", err, buf.Len())
	}
	wm, err := g.IO().Watermark()
	if err != nil {
		t.Fatalf("Watermark: %v", err)
	}
	if err := g.IO().ExportSince(&buf, tkgio.Cursor{LSN: floor, Epoch: wm.Epoch}); err != nil {
		t.Fatalf("ExportSince(the floor): %v", err)
	}

	if err := repl.DropChangesThrough(ctx, floor+1); !errors.Is(err, storepkg.ErrInvalidStoreMutation) {
		t.Fatalf("DropChangesThrough above the last LSN = %v; want ErrInvalidStoreMutation", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := repl.DropChangesThrough(cancelled, floor); !errors.Is(err, context.Canceled) {
		t.Fatalf("DropChangesThrough with a cancelled context = %v; want context.Canceled", err)
	}
	//nolint:staticcheck // a nil context is the case under test
	if err := repl.DropChangesThrough(nil, floor); !errors.Is(err, graphpkg.ErrNilContext) {
		t.Fatalf("DropChangesThrough with a nil context = %v; want ErrNilContext", err)
	}
}

// The sharded store keeps its whole log: the drop and the floor are refused
// with the missing-capability error and the feed is unchanged.
func TestReplicationDropRefusedOnShardedStore(t *testing.T) {
	ctx := context.Background()
	st, err := sharded.New(sharded.Config{InMemory: true, BaseSlot: 0, SlotCount: 2, ChangeLog: true})
	if err != nil {
		t.Fatalf("sharded.New: %v", err)
	}
	g, err := graphpkg.New(graphpkg.Config{Store: st})
	if err != nil {
		t.Fatalf("graph.New: %v", err)
	}
	defer g.Close()
	last := addItems(t, g, 3)
	if last == 0 {
		t.Fatalf("the change log is off")
	}
	if err := g.Replication().DropChangesThrough(ctx, last); !errors.Is(err, graphpkg.ErrCapabilityNotSupported) {
		t.Fatalf("DropChangesThrough = %v; want ErrCapabilityNotSupported", err)
	}
	if _, err := g.Replication().ChangeLogFloor(); !errors.Is(err, graphpkg.ErrCapabilityNotSupported) {
		t.Fatalf("ChangeLogFloor = %v; want ErrCapabilityNotSupported", err)
	}
	recs, err := g.Replication().ChangeFeed(0, 0)
	if err != nil || uint64(len(recs)) != last {
		t.Fatalf("ChangeFeed(0) after the refusal = %d records, %v; want %d", len(recs), err, last)
	}
}

// dropOnWrite is an export's writer that drops the whole log at its first
// write, as a follower dropping beside the export would.
type dropOnWrite struct {
	g       *graphpkg.Graph
	through uint64
	dropped bool
	bytes.Buffer
}

func (w *dropOnWrite) Write(p []byte) (int, error) {
	if !w.dropped {
		w.dropped = true
		if err := w.g.Replication().DropChangesThrough(context.Background(), w.through); err != nil {
			return 0, err
		}
	}
	return w.Buffer.Write(p)
}

// An export from the floor that a drop overtakes after its floor check is
// either whole or refused with ErrChangesDropped before any byte is written.
func TestExportSinceDroppedBesideItWritesNothing(t *testing.T) {
	g, err := graphpkg.New(graphpkg.Config{Store: memory.New(memory.WithChangeLog())})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = g.Close() }()
	last := addItems(t, g, 10)
	cur, err := g.IO().Watermark()
	if err != nil {
		t.Fatal(err)
	}
	cur.LSN = 0
	w := &dropOnWrite{g: g, through: last}
	if err := g.IO().ExportSince(w, cur); err != nil && (!errors.Is(err, graphpkg.ErrChangesDropped) || w.Len() != 0) {
		t.Errorf("an export overtaken by a drop: %v after %d bytes, want the whole export or ErrChangesDropped with none written", err, w.Len())
	}
}
