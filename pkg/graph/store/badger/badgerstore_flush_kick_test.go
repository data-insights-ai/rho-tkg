package badger

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// TestFlushKick_TheWriterNeverFlushes: with Config.FlushKick a writer past the buffer's bound wakes the owner and
// goes on without a flush of its own; at the hard bound it waits until a flush takes the buffer, and every row is
// read back after it.
func TestFlushKick_TheWriterNeverFlushes(t *testing.T) {
	var kicks, rowFlushes atomic.Int64
	bs, err := New(Config{InMemory: true, MaxPendingWrites: 50, FlushInterval: 1<<63 - 1,
		FlushKick:       func() bool { kicks.Add(1); return true },
		BeforeFlushRows: func(bool) error { rowFlushes.Add(1); return nil }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bs.Close() })
	next := types.NodeID(0)
	put := func() error {
		next++
		return bs.PutNode(types.NewNode(next, 1, nil))
	}
	// A node is two entries. Past the bound (50 entries) and below the hard bound (100): no flush, the owner woken.
	for range 30 {
		if err := put(); err != nil {
			t.Fatal(err)
		}
	}
	if kicks.Load() == 0 || rowFlushes.Load() != 0 {
		t.Fatalf("past the bound: kicks %d, flushes by the writer %d; want kicks and no flush", kicks.Load(), rowFlushes.Load())
	}
	// At the hard bound the writer waits for the owner's flush.
	done := make(chan error, 1)
	go func() {
		for range 60 {
			if err := put(); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	select {
	case err := <-done:
		t.Fatalf("the writer passed the hard bound without a flush (err %v)", err)
	case <-time.After(200 * time.Millisecond):
	}
	if rowFlushes.Load() != 0 {
		t.Fatalf("the writer flushed %d times itself", rowFlushes.Load())
	}
	if err := bs.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := bs.Flush(); err != nil {
		t.Fatal(err)
	}
	for id := types.NodeID(1); id <= next; id++ {
		if n, err := bs.GetNode(id); err != nil || n == nil {
			t.Fatalf("node %d after the flushes: %v, %v", id, n, err)
		}
	}
}
