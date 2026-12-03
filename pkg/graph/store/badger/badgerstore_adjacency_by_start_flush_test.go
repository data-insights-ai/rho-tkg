package badger

import (
	"context"
	"errors"
	"math"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	snowflake "github.com/bds421/rho-snowflake-2026"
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

// A gather returns an edge once at its latest start when the edge was moved, once or twice, before the gather
// began: with the move in the buffer, and with a flush committing it and the cache evicting its row after the
// gather took its entries.
func TestGatherKeepsAnEdgeMovedBesideTheFlush(t *testing.T) {
	for _, c := range []struct {
		name  string
		moves []types.Instant // the last one stays in the buffer
		flush bool
	}{
		{"moved, the move buffered", []types.Instant{900}, false},
		{"moved, the move flushed beside the gather", []types.Instant{900}, true},
		{"moved twice, both flushed beside the gather", []types.Instant{500, 900}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			bs := newFlushParkStore(t, func(c *Config) { c.AdjacencyByValidStart = true; c.CacheCapacity = 2 })
			putTestNode(t, bs, 1, 10, nil)
			putTestNode(t, bs, 2, 10, nil)
			if err := bs.PutRelationship(byStartRel(100, 100)); err != nil {
				t.Fatal(err)
			}
			if err := bs.Flush(); err != nil {
				t.Fatal(err)
			}
			for _, at := range c.moves {
				if err := bs.ReplaceRelationship(byStartRel(100, at)); err != nil {
					t.Fatal(err)
				}
			}
			for i := int64(0); i < 4; i++ { // later edges of another type push 100 to the cache's tail
				r := types.NewRelationship(types.RelID(200+i), 8, types.NodeID(1), types.NodeID(2))
				r.SetTemporal(&types.TemporalMetadata{TxFrom: 10, ValidFrom: 50})
				if err := bs.PutRelationship(r); err != nil {
					t.Fatal(err)
				}
			}
			if !c.flush {
				rows, err := byStartGather(bs, storecontract.ValidStartRange{From: math.MinInt64, To: math.MaxInt64}, 10)
				if err != nil || len(rows) != 1 || rows[0].Start != 900 {
					t.Fatalf("gather: %d rows, %v; want relationship 100 at 900", len(rows), err)
				}
				return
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
			<-opened
			if err := bs.Flush(); err != nil {
				t.Fatal(err)
			}
			close(proceed)
			a := <-got
			if a.err != nil {
				t.Fatal(a.err)
			}
			if len(a.rows) != 1 || a.rows[0].Rel.ID() != 100 || a.rows[0].Start != 900 {
				t.Fatalf("gather returned %d rows, want relationship 100 once at 900", len(a.rows))
			}
		})
	}
}

// A gather whose rows all miss the cache after a flush moved the cache's epoch reads them in one more transaction,
// at the cost of reading them in its own. Serial: readTxnsTotal counts every store.
func TestGatherReReadsInOneTransactionPerFlush(t *testing.T) {
	bs := newFlushParkStore(t, func(c *Config) { c.AdjacencyByValidStart = true; c.CacheCapacity = 16 })
	putTestNode(t, bs, 1, 10, nil)
	putTestNode(t, bs, 2, 10, nil)
	const n = 2000
	for i := int64(0); i < n; i++ {
		if err := bs.PutRelationship(byStartRel(1000+i, types.Instant(1000+i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := bs.Flush(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { adjByStartIterOptsTestHook = nil })
	gather := func(moved bool) (time.Duration, int64) {
		bs.relCache.ResetForTest()
		adjByStartIterOptsTestHook = nil
		if moved { // a flush marks a row clean after the gather's transaction opened
			adjByStartIterOptsTestHook = func(badgerv4.IteratorOptions) { bs.relCache.MarkFlushed(map[snowflake.ID]uint64{1: 1}) }
		}
		before, start := readTxnsTotal.Load(), time.Now()
		rows, err := byStartGather(bs, storecontract.ValidStartRange{From: math.MinInt64, To: math.MaxInt64}, n)
		took, txns := time.Since(start), readTxnsTotal.Load()-before
		if err != nil || len(rows) != n {
			t.Fatalf("gather: %d rows, %v", len(rows), err)
		}
		return took, txns
	}
	quiet, moved := time.Duration(math.MaxInt64), time.Duration(math.MaxInt64)
	var quietTxns, movedTxns int64
	for range 5 {
		d, q := gather(false)
		quiet, quietTxns = min(quiet, d), q
		d, m := gather(true)
		moved, movedTxns = min(moved, d), m
	}
	t.Logf("%d rows read in the gather's transaction: %v, %d transactions; re-read after the epoch moved: %v, %d transactions", n, quiet, quietTxns, moved, movedTxns)
	if movedTxns > quietTxns+1 {
		t.Fatalf("the re-read opened %d transactions, the found path %d: want at most one more", movedTxns, quietTxns)
	}
	if float64(moved) > 1.2*float64(quiet) {
		t.Fatalf("the re-read of %d rows took %v, the found path %v: more than 1.2 times", n, moved, quiet)
	}
}

// churnEdge is the writer's record of one edge of node 1, in the writer's sequence numbers (0: not yet).
type churnEdge struct {
	created, delStarted, deleted atomic.Int64
}

// byStartChurn runs one writer that creates, moves (with and without history), deletes (with and without a
// tombstone) and truncates the history of edges of node 1 beside four gathers, on an on-disk store with a cache of
// 16, a 1 ms flush and value-log GC every 50 ms, for d. A gather must return no error, every edge created before it
// began and not deleted before it ended exactly once, and no edge deleted before it began. It answers the gathers
// and the ones that broke that.
func byStartChurn(t *testing.T, seed uint64, d time.Duration) (gathers, wrong int64) {
	t.Helper()
	bs, err := New(Config{Dir: t.TempDir(), AdjacencyByValidStart: true, FlushInterval: time.Millisecond, CacheCapacity: 16,
		GCInterval: 50 * time.Millisecond, GCDiscardRatio: 0.01, ValueLogFileSize: 1 << 20, ValueThreshold: 1024})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = bs.Close() }()
	putTestNode(t, bs, 1, 10, nil)
	putTestNode(t, bs, 2, 10, nil)
	const most = 200_000
	edges := make([]churnEdge, most)
	var seq, made, nGathers, nWrong atomic.Int64
	pad := string(make([]byte, 2048))
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var first atomic.Pointer[error]
	failed := func(err error) { first.CompareAndSwap(nil, &err) }
	wg.Add(1)
	go func() {
		defer wg.Done()
		rng := rand.New(rand.NewPCG(seed, 7))
		var live []int64
		rows := map[int64]*types.Relationship{}
		row := func(i int64, version uint32) *types.Relationship {
			r := byStartRel(1000+i, types.Instant(1+rng.Int64N(1_000_000)))
			r.SetVersion(version)
			_ = r.SetProperty("pad", pad)
			return r
		}
		for {
			select {
			case <-stop:
				return
			default:
			}
			switch op := rng.IntN(100); {
			case op < 45 || len(live) < 50:
				i := made.Load()
				if i >= most {
					return
				}
				r := row(i, 0)
				if err := bs.PutRelationship(r); err != nil {
					failed(err)
					return
				}
				rows[i] = r
				edges[i].created.Store(seq.Add(1))
				made.Store(i + 1)
				live = append(live, i)
			case op < 70:
				i := live[rng.IntN(len(live))]
				prev := rows[i]
				r := row(i, prev.Version()+1)
				var err error
				if rng.IntN(2) == 0 {
					err = bs.ReplaceRelationship(r)
				} else {
					err = bs.ReplaceRelWithHistory(r, prev.Version(), prev)
				}
				if err != nil {
					failed(err)
					return
				}
				rows[i] = r
			case op < 80:
				if err := bs.TruncateRelHistory(types.RelID(1000+live[rng.IntN(len(live))]), 1); err != nil {
					failed(err)
					return
				}
			default:
				k := rng.IntN(len(live))
				i := live[k]
				live = append(live[:k], live[k+1:]...)
				edges[i].delStarted.Store(seq.Add(1))
				var err error
				if rng.IntN(2) == 0 {
					err = bs.DeleteRelationship(types.RelID(1000 + i))
				} else {
					err = bs.DeleteRelWithHistory(types.RelID(1000+i), rows[i].Version(), rows[i])
				}
				if err != nil {
					failed(err)
					return
				}
				edges[i].deleted.Store(seq.Add(1))
			}
		}
	}()
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				begin, n := seq.Load(), made.Load()
				rows, err := byStartGather(bs, storecontract.ValidStartRange{From: math.MinInt64, To: math.MaxInt64}, 1<<20)
				end := seq.Load()
				if err != nil {
					failed(err)
					return
				}
				nGathers.Add(1)
				seen := map[int64]int{}
				bad := false
				for _, r := range rows {
					i := int64(r.Rel.ID()) - 1000
					seen[i]++
					if dd := edges[i].deleted.Load(); seen[i] > 1 || (dd != 0 && dd <= begin) {
						bad = true
					}
				}
				for i := int64(0); i < n && !bad; i++ {
					c := edges[i].created.Load()
					if ds := edges[i].delStarted.Load(); c != 0 && c <= begin && (ds == 0 || ds > end) && seen[i] != 1 {
						bad = true
					}
				}
				if bad {
					nWrong.Add(1)
				}
			}
		}()
	}
	time.Sleep(d)
	close(stop)
	wg.Wait()
	if e := first.Load(); e != nil {
		t.Fatalf("seed %d: %v", seed, *e)
	}
	return nGathers.Load(), nWrong.Load()
}

// Gathers beside a writer that creates, moves and deletes edges, with history, on a store with a small cache, a
// fast flush and value-log GC, each answer the store as of one instant.
func TestGatherBesideChurnAnswersOneInstant(t *testing.T) {
	testtier.Slow(t)
	for seed := uint64(1); seed <= 3; seed++ {
		gathers, wrong := byStartChurn(t, seed, 5*time.Second)
		t.Logf("seed %d: %d gathers, %d wrong", seed, gathers, wrong)
		if wrong > 0 {
			t.Errorf("seed %d: %d of %d gathers missed a live edge, returned one twice or returned a deleted one", seed, wrong, gathers)
		}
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
