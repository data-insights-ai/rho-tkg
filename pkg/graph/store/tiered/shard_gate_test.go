package tiered

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/data-insights-ai/rho-tkg/v4/internal/testtier"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// steadyReaders read id from es in a loop, n goroutines, a pin at a time with no pause between them, until
// stop closes; done returns the number of reads and the first error.
func steadyReaders(ts *Store, es *EventShard, id types.NodeID, n int, stop <-chan struct{}) (done func() (int64, error)) {
	var reads atomic.Int64
	var first atomic.Value
	var wg sync.WaitGroup
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				store, unpin, err := es.checkoutStoreReadOnly(ts)
				if err == nil {
					_, err = store.GetNode(id)
					unpin()
				}
				if err != nil && first.Load() == nil {
					first.Store(err)
				}
				reads.Add(1)
			}
		}()
	}
	return func() (int64, error) {
		wg.Wait()
		err, _ := first.Load().(error)
		return reads.Load(), err
	}
}

// TestMoveBesideSteadyReaderCompletes: readers that pin a warm shard again as soon as they let it go, three
// at once, keep reading, and each move, to the warm volume and back, completes once tried again; once the
// readers stop, a move completes on its first call.
func TestMoveBesideSteadyReaderCompletes(t *testing.T) {
	testtier.Slow(t)
	t.Parallel()
	ts, _, n, _, old, _ := warmMoveFixture(t)
	defer func() { _ = ts.Close() }()
	stop := make(chan struct{})
	done := steadyReaders(ts, ts.EventShardsForTest()[old], n.ID(), 3, stop)
	for i, vol := range []string{VolumeWarm, VolumeHot, VolumeWarm, VolumeHot} {
		err := ts.MoveShard(context.Background(), old, vol)
		for try := 0; errors.Is(err, ErrShardPinned) && try < 20; try++ {
			err = ts.MoveShard(context.Background(), old, vol)
		}
		if err != nil {
			close(stop)
			_, _ = done()
			t.Fatalf("move %d to %s beside a steady reader: %v", i, vol, err)
		}
	}
	close(stop)
	if reads, err := done(); err != nil || reads == 0 {
		t.Fatalf("the reader: %d reads, %v", reads, err)
	}
	if err := ts.MoveShard(context.Background(), old, VolumeWarm); err != nil {
		t.Fatalf("the first move after the readers stopped: %v", err)
	}
}

// TestColdUpgradeBesideSteadyReaderCompletes: readers that pin a cold shard's read-only handle again as soon
// as they let it go, three at once, do not keep a writer, which needs the handle writable, out: the write
// lands.
func TestColdUpgradeBesideSteadyReaderCompletes(t *testing.T) {
	testtier.Slow(t)
	t.Parallel()
	ts, n, spare, old, tok := coldROFixture(t)
	es := ts.EventShardsForTest()[old]
	stop := make(chan struct{})
	done := steadyReaders(ts, es, n.ID(), 3, stop)
	for open, _ := storeIsRO(es); !open; open, _ = storeIsRO(es) {
		time.Sleep(time.Millisecond)
	}
	wrote := make(chan error, 1)
	go func() {
		wrote <- ts.PutNode(types.NewNode(spare, tok, nil))
	}()
	select {
	case err := <-wrote:
		close(stop)
		if err != nil {
			t.Fatalf("the write beside a steady reader: %v", err)
		}
	case <-time.After(5 * time.Second):
		close(stop)
		t.Fatal("the write waited 5 s for a steady reader of the read-only handle")
	}
	if reads, err := done(); err != nil || reads == 0 {
		t.Fatalf("the reader: %d reads, %v", reads, err)
	}
	if _, err := ts.GetNode(spare); err != nil {
		t.Fatalf("the written node: %v", err)
	}
}
