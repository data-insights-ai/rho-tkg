package badger

import (
	"context"
	"errors"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	badgerv4 "github.com/dgraph-io/badger/v4"

	"github.com/data-insights-ai/rho-tkg/v4/internal/testtier"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/storeutil"
	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// byStartGather is the door's answer at node 1 over starts, at most limit rows.
func byStartGather(bs *Store, starts storecontract.ValidStartRange, limit int) ([]AdjacentByStartRow, error) {
	ctx, _ := storecontract.WithReadBudget(context.Background(), storecontract.ReadBudget{})
	rows, _, err := bs.GatherAdjacentByValidStart(1, 7, false, starts, false, nil, limit, storecontract.ReadMeterFrom(ctx).Tally("test"), nil)
	return rows, err
}

// A gather that took an edge's entry from the write buffer still returns the edge when a flush commits it, marks it
// clean and evicts it before the gather reads its row.
func TestGatherKeepsAnEdgeTheFlushCommitsBesideIt(t *testing.T) {
	bs := newFlushParkStore(t, func(c *Config) { c.AdjacencyByValidStart = true; c.CacheCapacity = 2 })
	putTestNode(t, bs, 1, 10, nil)
	putTestNode(t, bs, 2, 10, nil)
	if err := bs.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := bs.PutRelationship(byStartRel(100, 100)); err != nil {
		t.Fatal(err)
	}
	for i := int64(0); i < 4; i++ { // later edges of another type push 100 to the cache's tail
		r := types.NewRelationship(types.RelID(200+i), 8, types.NodeID(1), types.NodeID(2))
		r.SetTemporal(&types.TemporalMetadata{TxFrom: 10, ValidFrom: 50})
		if err := bs.PutRelationship(r); err != nil {
			t.Fatal(err)
		}
	}
	opened, proceed := make(chan struct{}), make(chan struct{})
	adjByStartIterOptsTestHook = func(badgerv4.IteratorOptions) { close(opened); <-proceed }
	t.Cleanup(func() { adjByStartIterOptsTestHook = nil })
	type answer struct {
		rows []AdjacentByStartRow
		err  error
	}
	got := make(chan answer, 1)
	go func() {
		rows, err := byStartGather(bs, storecontract.ValidStartRange{From: math.MinInt64, To: math.MaxInt64}, 10)
		got <- answer{rows, err}
	}()
	<-opened // the gather holds the buffer's entry and a transaction older than the flush
	if err := bs.Flush(); err != nil {
		t.Fatal(err)
	}
	close(proceed)
	a := <-got
	if a.err != nil {
		t.Fatal(a.err)
	}
	if len(a.rows) != 1 || a.rows[0].Rel.ID() != 100 {
		t.Fatalf("gather returned %d rows, want relationship 100", len(a.rows))
	}
}

// A live edge whose row is gone from the store fails the gather as corruption naming it, not as a shorter answer.
func TestGatherReportsALiveEdgeWithoutRowAsCorruption(t *testing.T) {
	bs := newFlushParkStore(t, func(c *Config) { c.AdjacencyByValidStart = true })
	putTestNode(t, bs, 1, 10, nil)
	putTestNode(t, bs, 2, 10, nil)
	if err := bs.PutRelationship(byStartRel(100, 100)); err != nil {
		t.Fatal(err)
	}
	if err := bs.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := bs.DBForTest().Update(func(txn *badgerv4.Txn) error { return txn.Delete(storepkg.RelKey(100)) }); err != nil {
		t.Fatal(err)
	}
	bs.relCache.ResetForTest()
	_, err := byStartGather(bs, storecontract.ValidStartRange{From: math.MinInt64, To: math.MaxInt64}, 10)
	if !errors.Is(err, storecontract.ErrCorruptWire) || !strings.Contains(err.Error(), "relationship 100") {
		t.Fatalf("gather of a live edge without its row: %v, want ErrCorruptWire naming relationship 100", err)
	}
	if _, err := bs.GetNode(1); err != nil {
		t.Fatalf("the store after the failed read: %v", err)
	}
}

// byStartStress runs one writer beside three gathering readers for d with the flush loop at 1 ms and a small cache.
// With deletes set the writer deletes every other edge after writing the next. It answers the gathers, the gathers
// short of an edge written before they began, and the first error a gather returned.
func byStartStress(t *testing.T, d time.Duration, deletes bool) (reads, short int64, err error) {
	t.Helper()
	bs, err := New(Config{InMemory: true, AdjacencyByValidStart: true, FlushInterval: time.Millisecond, CacheCapacity: 64})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = bs.Close() }()
	putTestNode(t, bs, 1, 10, nil)
	putTestNode(t, bs, 2, 10, nil)
	var done atomic.Int64 // edges 1000 .. 1000+done-1 are written
	var nReads, nShort atomic.Int64
	var first atomic.Pointer[error]
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := int64(0); ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			if err := bs.PutRelationship(byStartRel(1000+i, types.Instant(1000+i))); err != nil {
				first.CompareAndSwap(nil, &err)
				return
			}
			done.Store(i + 1)
			if deletes && i%2 == 1 {
				if err := bs.DeleteRelationship(types.RelID(1000 + i - 1)); err != nil {
					first.CompareAndSwap(nil, &err)
					return
				}
			}
		}
	}()
	for range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				n := done.Load()
				if n == 0 {
					continue
				}
				from := max(0, n-50) // the last 50 edges written
				rows, err := byStartGather(bs, storecontract.ValidStartRange{From: types.Instant(1000 + from), To: types.Instant(1000 + n - 1)}, 1000)
				if err != nil {
					first.CompareAndSwap(nil, &err)
					return
				}
				nReads.Add(1)
				if !deletes && int64(len(rows)) != n-from {
					nShort.Add(1)
				}
			}
		}()
	}
	time.Sleep(d)
	close(stop)
	wg.Wait()
	if e := first.Load(); e != nil {
		err = *e
	}
	return nReads.Load(), nShort.Load(), err
}

// Every edge written before a gather began is in its answer while the flush loop commits beside it.
func TestGatherBesideTheFlushHoldsEveryEarlierEdge(t *testing.T) {
	testtier.Slow(t)
	reads, short, err := byStartStress(t, 5*time.Second, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%d gathers, %d short of an edge", reads, short)
	if short > 0 {
		t.Fatalf("%d of %d gathers missed an edge written before they began", short, reads)
	}
}

// A gather racing deletes never reports a deleted edge as a missing row.
func TestGatherBesideDeletesReportsNoCorruption(t *testing.T) {
	testtier.Slow(t)
	reads, _, err := byStartStress(t, 3*time.Second, true)
	if errors.Is(err, storecontract.ErrCorruptWire) {
		t.Fatalf("a gather racing deletes after %d gathers: %v", reads, err)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%d gathers beside deletes, none failed", reads)
}
