package badger

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// TestFlushInBackground_TheWriterNeverFlushes: with Config.FlushInBackground a writer past the buffer's bound wakes
// the store's flush goroutine and goes on while that flush waits before its rows; at the hard bound it waits until
// a flush takes the buffer, and every row is read back after it.
func TestFlushInBackground_TheWriterNeverFlushes(t *testing.T) {
	var rowFlushes atomic.Int64
	release := make(chan struct{})
	bs, err := New(Config{InMemory: true, MaxPendingWrites: 50, FlushInterval: time.Hour, FlushInBackground: true,
		BeforeFlushRows: func(bool) error { rowFlushes.Add(1); <-release; return nil }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bs.Close() })
	next := types.NodeID(0)
	put := func() error {
		next++
		return bs.PutNode(types.NewNode(next, 1, nil))
	}
	// A node is two entries. Past the bound (50 entries) and below the hard bound (100): the writer goes on while
	// the store's flush waits before its rows.
	for range 30 {
		if err := put(); err != nil {
			t.Fatal(err)
		}
	}
	for deadline := time.Now().Add(5 * time.Second); rowFlushes.Load() == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("past the bound, no flush started")
		}
	}
	// The flush took the buffer; at the next hard bound the writer waits for a flush.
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
	if n := rowFlushes.Load(); n != 1 {
		t.Fatalf("%d flushes reached their rows while the first waits; the writer flushed itself", n)
	}
	close(release)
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
