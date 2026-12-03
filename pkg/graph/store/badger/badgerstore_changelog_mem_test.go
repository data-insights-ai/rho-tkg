package badger

import (
	"errors"
	"expvar"
	"fmt"
	"math/rand"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	snowflake "github.com/bds421/rho-snowflake-2026"
	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// memLogBound is a bound small enough that the tests spill.
const memLogBound = 4 << 10

func memLogConfig(dir string, inMemory bool) Config {
	return Config{Dir: dir, ChangeLog: true, FlushInterval: time.Hour, ChangeLogInMemory: inMemory, ChangeLogInMemoryBytes: memLogBound}
}

func openMem(t *testing.T, cfg Config) *Store {
	t.Helper()
	bs, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return bs
}

// memPair runs the same writes on a store with the change log in badger and
// one with it in memory.
type memPair struct {
	t         *testing.T
	rng       *rand.Rand
	cfg       [2]Config
	st        [2]*Store
	nextID    int64
	nodes     []int64
	rels      [][3]int64
	follow    uint64 // the follower that reads and drops
	lag       uint64 // the follower that reads and never drops
	readsDone int
}

func newMemPair(t *testing.T, seed int64) *memPair {
	p := &memPair{t: t, rng: rand.New(rand.NewSource(seed)), nextID: 1000}
	p.cfg[0] = memLogConfig(t.TempDir(), false)
	p.cfg[1] = memLogConfig(t.TempDir(), true)
	p.cfg[1].ChangeLogInMemoryBytes = 256 << p.rng.Intn(6)
	for i := range p.st {
		p.st[i] = openMem(t, p.cfg[i])
	}
	t.Cleanup(func() {
		for _, s := range p.st {
			_ = s.Close()
		}
	})
	return p
}

// both runs fn on each store and fails unless the two errors agree.
func (p *memPair) both(what string, fn func(*Store) error) {
	p.t.Helper()
	var errs [2]error
	for i, s := range p.st {
		errs[i] = fn(s)
	}
	if (errs[0] == nil) != (errs[1] == nil) || errors.Is(errs[0], storecontract.ErrChangesDropped) != errors.Is(errs[1], storecontract.ErrChangesDropped) {
		p.t.Fatalf("%s: off %v, on %v", what, errs[0], errs[1])
	}
	if errs[0] != nil && !errors.Is(errs[0], storecontract.ErrChangesDropped) && !errors.Is(errs[0], ErrInvalidStoreMutation) {
		p.t.Fatalf("%s: %v", what, errs[0])
	}
}

// feed reads after lsn on both stores (limit 0: all) and fails unless they agree.
func (p *memPair) feed(after uint64, limit int) ([]storecontract.ChangeRecord, error) {
	p.t.Helper()
	var got [2][]storecontract.ChangeRecord
	i := 0
	p.both(fmt.Sprintf("feed after %d limit %d", after, limit), func(s *Store) error {
		recs, err := s.ChangeFeed(after, limit)
		got[i] = recs
		i++
		return err
	})
	sameRecords(p.t, got[1], got[0], fmt.Sprintf("feed after %d limit %d", after, limit))
	if len(got[0]) == 0 && after > 0 {
		_, err := p.st[0].ChangeFeed(after, 1)
		return nil, err
	}
	return got[0], nil
}

// watermarks fails unless both stores report the same LSNs.
func (p *memPair) watermarks() {
	p.t.Helper()
	var last, high, floor [2]uint64
	for i, s := range p.st {
		var err error
		if last[i], err = s.LastCommittedLSN(); err != nil {
			p.t.Fatal(err)
		}
		if high[i], err = s.ChangeLogHighLSN(); err != nil {
			p.t.Fatal(err)
		}
		if floor[i], err = s.ChangeLogFloor(); err != nil {
			p.t.Fatal(err)
		}
	}
	if last[0] != last[1] || high[0] != high[1] || floor[0] != floor[1] {
		p.t.Fatalf("watermarks: last %v high %v floor %v (off, on)", last, high, floor)
	}
	if b, bound := p.st[1].ChangeLogInMemoryBytes(), p.cfg[1].ChangeLogInMemoryBytes; b > bound {
		p.t.Fatalf("in-memory log holds %d bytes, bound %d", b, bound)
	}
}

func (p *memPair) putNode(id int64, replace bool) {
	extras := []uint16{uint16(2 + p.rng.Intn(3))}
	p.both("put node", func(s *Store) error {
		n := types.NewNode(types.NodeID(snowflake.ID(id)), 1, extras)
		if replace {
			return s.ReplaceNode(n)
		}
		return s.PutNode(n)
	})
}

// step runs one random operation on both stores.
func (p *memPair) step() {
	t := p.t
	switch r := p.rng.Intn(100); {
	case r < 35 || len(p.nodes) < 2:
		p.nextID++
		p.nodes = append(p.nodes, p.nextID)
		p.putNode(p.nextID, false)
	case r < 47:
		p.putNode(p.nodes[p.rng.Intn(len(p.nodes))], true)
	case r < 57:
		p.nextID++
		rel := [3]int64{p.nextID, p.nodes[p.rng.Intn(len(p.nodes))], p.nodes[p.rng.Intn(len(p.nodes))]}
		p.rels = append(p.rels, rel)
		p.both("put rel", func(s *Store) error {
			return s.PutRelationship(types.NewRelationship(types.RelID(snowflake.ID(rel[0])), 1, types.NodeID(snowflake.ID(rel[1])), types.NodeID(snowflake.ID(rel[2]))))
		})
	case r < 61 && len(p.rels) > 0:
		i := p.rng.Intn(len(p.rels))
		id := p.rels[i][0]
		p.rels = append(p.rels[:i], p.rels[i+1:]...)
		p.both("delete rel", func(s *Store) error { return s.DeleteRelationship(types.RelID(snowflake.ID(id))) })
	case r < 63:
		i := p.rng.Intn(len(p.nodes))
		id := p.nodes[i]
		p.nodes = append(p.nodes[:i], p.nodes[i+1:]...)
		kept := p.rels[:0]
		for _, rel := range p.rels {
			if rel[1] != id && rel[2] != id {
				kept = append(kept, rel)
			}
		}
		p.rels = kept
		p.both("delete node", func(s *Store) error { return s.DeleteNode(types.NodeID(snowflake.ID(id))) })
	case r < 68:
		n := 1 + p.rng.Intn(6)
		for _, s := range p.st {
			s.BeginGroupCommit()
		}
		for range n {
			p.nextID++
			p.nodes = append(p.nodes, p.nextID)
			p.putNode(p.nextID, false)
		}
		p.both("end group", func(s *Store) error { return s.EndGroupCommit() })
	case r < 76:
		p.both("flush", func(s *Store) error { return s.Flush() })
	case r < 84:
		recs, err := p.feed(p.follow, 0)
		if err != nil {
			t.Fatalf("follower after %d: %v", p.follow, err)
		}
		if len(recs) > 0 {
			p.follow = recs[p.rng.Intn(len(recs))].LSN
			if p.rng.Intn(4) > 0 {
				p.follow = recs[len(recs)-1].LSN
			}
			p.both("drop", func(s *Store) error { return s.DropChangesThrough(p.follow) })
		}
		p.readsDone++
	case r < 89:
		recs, err := p.feed(p.lag, 1+p.rng.Intn(300))
		if errors.Is(err, storecontract.ErrChangesDropped) {
			p.lag = p.follow
		} else if len(recs) > 0 {
			p.lag = recs[len(recs)-1].LSN
		}
	case r < 93:
		last, _ := p.st[0].LastCommittedLSN()
		_, _ = p.feed(uint64(p.rng.Int63n(int64(last)+2)), 0)
	case r < 95:
		p.reopen()
	default:
		p.watermarks()
	}
}

// reopen closes both stores cleanly and opens them again.
func (p *memPair) reopen() {
	p.t.Helper()
	for i, s := range p.st {
		if err := s.Close(); err != nil {
			p.t.Fatalf("Close: %v", err)
		}
		p.st[i] = openMem(p.t, p.cfg[i])
	}
	p.watermarks()
}

// The feed of a store whose change log is in memory equals the feed of one
// whose change log is in badger, through random writes, reads, drops, spills
// and reopens.
func TestChangeLogInMemoryEqualsInBadger(t *testing.T) {
	seeds, steps := 1, 150
	if !testing.Short() || os.Getenv("RHO_GATE") != "" {
		seeds, steps = 10, 1000
	}
	base := time.Now().UnixNano()
	for i := range seeds {
		seed := base + int64(i)
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			p := newMemPair(t, seed)
			for range steps {
				p.step()
			}
			p.both("flush", func(s *Store) error { return s.Flush() })
			p.watermarks()
			_, _ = p.feed(p.follow, 0)
			p.reopen()
			_, _ = p.feed(p.follow, 0)
			_, _ = p.feed(p.lag, 0)
			if p.readsDone == 0 {
				t.Fatalf("seed %d: no follower read", seed)
			}
		})
	}
}

// writeNodes puts n new nodes from id on and flushes.
func writeNodes(t *testing.T, bs *Store, id *int64, n int) {
	t.Helper()
	for range n {
		*id++
		putTestNode(t, bs, *id, 1, nil)
	}
	if err := bs.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
}

// Records not read at a close or past the bound are served after the reopen
// or the spill, once each, whether the store reopens with the option or not.
func TestChangeLogInMemoryCloseAndSpillKeepEveryRecord(t *testing.T) {
	ref := openMem(t, memLogConfig(t.TempDir(), false))
	defer func() { _ = ref.Close() }()
	dir := t.TempDir()
	var refID, id int64
	modes := []bool{true, false, true, true, false, false, true}
	var bs *Store
	var cursor uint64
	for i, on := range modes {
		bs = openMem(t, memLogConfig(dir, on))
		writeNodes(t, bs, &id, 150)
		writeNodes(t, ref, &refID, 150)
		if on && bs.ChangeLogInMemoryBytes() > memLogBound {
			t.Fatalf("round %d: %d bytes held, bound %d", i, bs.ChangeLogInMemoryBytes(), memLogBound)
		}
		want, err := ref.ChangeFeed(cursor, 0)
		if err != nil {
			t.Fatal(err)
		}
		got, err := bs.ChangeFeed(cursor, 0)
		if err != nil {
			t.Fatal(err)
		}
		sameRecords(t, got, want, fmt.Sprintf("round %d after %d", i, cursor))
		if i%2 == 1 { // a follower reads half and drops it on both
			cursor = want[len(want)/2].LSN
			for _, s := range []*Store{bs, ref} {
				if err := s.DropChangesThrough(cursor); err != nil {
					t.Fatal(err)
				}
			}
		}
		if err := bs.Close(); err != nil {
			t.Fatalf("round %d: Close: %v", i, err)
		}
	}
	bs = openMem(t, memLogConfig(dir, false))
	defer func() { _ = bs.Close() }()
	want, _ := ref.ChangeFeed(cursor, 0)
	got, err := bs.ChangeFeed(cursor, 0)
	if err != nil {
		t.Fatal(err)
	}
	sameRecords(t, got, want, "after the last reopen")
}

// crashStore ends a session without Close: the write buffer flushed, nothing
// written for the close.
func crashStore(t *testing.T, bs *Store) {
	t.Helper()
	if err := bs.Flush(); err != nil {
		t.Fatal(err)
	}
	bs.SetDBClosedForTest(true)
	if err := bs.DBForTest().Close(); err != nil {
		t.Fatal(err)
	}
}

// A crash with records not read makes the reopened feed refuse a resume
// across them by ErrChangesDropped, with or without the option; the rows stay.
func TestChangeLogInMemoryCrashRefusesTheResume(t *testing.T) {
	for _, reopenOn := range []bool{true, false} {
		t.Run(fmt.Sprint("reopen in memory ", reopenOn), func(t *testing.T) {
			dir := t.TempDir()
			bs := openMem(t, memLogConfig(dir, true))
			var id int64
			writeNodes(t, bs, &id, 40)
			recs, err := bs.ChangeFeed(0, 0)
			if err != nil || len(recs) != 40 {
				t.Fatalf("feed: %d records, %v", len(recs), err)
			}
			read := recs[19].LSN
			if err := bs.DropChangesThrough(read); err != nil {
				t.Fatal(err)
			}
			writeNodes(t, bs, &id, 30)
			last, _ := bs.LastCommittedLSN()
			crashStore(t, bs)

			bs = openMem(t, memLogConfig(dir, reopenOn))
			defer func() { _ = bs.Close() }()
			if _, err := bs.ChangeFeed(read, 0); !errors.Is(err, storecontract.ErrChangesDropped) {
				t.Fatalf("resume after %d across the lost records: %v, want ErrChangesDropped", read, err)
			}
			if floor, err := bs.ChangeLogFloor(); err != nil || floor != last {
				t.Fatalf("floor = %d, %v; want %d", floor, err, last)
			}
			for n := int64(1); n <= id; n++ {
				if _, err := bs.GetNode(types.NodeID(snowflake.ID(n))); err != nil {
					t.Fatalf("node %d after the crash: %v", n, err)
				}
			}
			writeNodes(t, bs, &id, 3)
			if recs, err := bs.ChangeFeed(last, 0); err != nil || len(recs) != 3 || recs[0].LSN != last+1 {
				t.Fatalf("the feed after the floor: %d records, %v", len(recs), err)
			}
			if err := bs.Close(); err != nil {
				t.Fatal(err)
			}
			bs = openMem(t, memLogConfig(dir, reopenOn))
			if recs, err := bs.ChangeFeed(last, 0); err != nil || len(recs) != 3 {
				t.Fatalf("a clean reopen after the crash: %d records, %v", len(recs), err)
			}
		})
	}
}

// badgerUserBytes is badger's count of the bytes written to it, process-wide.
func badgerUserBytes() int64 {
	return expvar.Get("badger_write_bytes_user").(*expvar.Int).Value()
}

// committedBytesFor writes n nodes with a follower that reads and drops after
// every flush (follow) and returns the bytes handed to badger, the close
// included, and the most the in-memory log held.
func committedBytesFor(t *testing.T, on bool, n, every int, follow bool) (int64, int64) {
	t.Helper()
	bs := openMem(t, memLogConfig(t.TempDir(), on))
	start := badgerUserBytes()
	var id int64
	var cursor uint64
	var held int64
	for done := 0; done < n; done += every {
		writeNodes(t, bs, &id, every)
		held = max(held, bs.ChangeLogInMemoryBytes())
		if !follow {
			continue
		}
		if err := bs.ForEachChange(cursor, func(r storecontract.ChangeRecord) bool {
			cursor = r.LSN
			return true
		}); err != nil {
			t.Fatal(err)
		}
		if err := bs.DropChangesThrough(cursor); err != nil {
			t.Fatal(err)
		}
	}
	if err := bs.Close(); err != nil {
		t.Fatal(err)
	}
	return badgerUserBytes() - start, held
}

// With a follower that keeps up, the bytes handed to badger drop by the change
// log's share at N and 4N; a lagging follower leaves memory at the bound.
func TestChangeLogInMemoryBytesToBadger(t *testing.T) {
	const n, every = 1000, 20
	for _, scale := range []int{1, 4} {
		off, _ := committedBytesFor(t, false, scale*n, every, true)
		on, _ := committedBytesFor(t, true, scale*n, every, true)
		share := float64(on) / float64(off)
		t.Logf("%d writes: %d bytes to badger in memory, %d in badger, share %.2f", scale*n, on, off, share)
		if share > 0.75 {
			t.Fatalf("%d writes: in-memory change log hands badger %.2f of the bytes, want at most 0.75", scale*n, share)
		}
	}
	_, held1 := committedBytesFor(t, true, n, every, false)
	_, held2 := committedBytesFor(t, true, 2*n, every, false)
	t.Logf("lagging follower: %d bytes held at %d writes, %d at %d", held1, n, held2, 2*n)
	if held1 > memLogBound || held2 > memLogBound || float64(held2) > 1.2*float64(held1) {
		t.Fatalf("lagging follower: %d bytes held at %d writes, %d at %d; bound %d", held1, n, held2, 2*n, memLogBound)
	}
}

// Writers, a follower that reads and drops, spills and a close: every record
// is read once, in order, before the close or after the reopen.
func TestChangeLogInMemoryConcurrent(t *testing.T) {
	dir := t.TempDir()
	cfg := memLogConfig(dir, true)
	cfg.FlushInterval = time.Millisecond
	bs := openMem(t, cfg)
	const writers, each = 4, 150
	var wg sync.WaitGroup
	var stop atomic.Bool
	var seen []uint64
	followerDone := make(chan error, 1)
	go func() {
		var cursor uint64
		for !stop.Load() {
			err := bs.ForEachChange(cursor, func(r storecontract.ChangeRecord) bool {
				if r.LSN <= cursor {
					followerDone <- fmt.Errorf("LSN %d after %d", r.LSN, cursor)
					return false
				}
				cursor = r.LSN
				seen = append(seen, r.LSN)
				return true
			})
			if err == nil && cursor > 0 {
				err = bs.DropChangesThrough(cursor)
			}
			if err != nil {
				followerDone <- err
				return
			}
			time.Sleep(time.Millisecond)
		}
		followerDone <- nil
	}()
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range each {
				if err := bs.PutNode(types.NewNode(types.NodeID(snowflake.ID(int64(w*each+i+1))), 1, nil)); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	stop.Store(true)
	if err := <-followerDone; err != nil {
		t.Fatal(err)
	}
	if err := bs.Close(); err != nil {
		t.Fatal(err)
	}
	bs = openMem(t, cfg)
	defer func() { _ = bs.Close() }()
	var cursor uint64
	if len(seen) > 0 {
		cursor = seen[len(seen)-1]
	}
	if err := bs.ForEachChange(cursor, func(r storecontract.ChangeRecord) bool {
		seen = append(seen, r.LSN)
		return true
	}); err != nil {
		t.Fatal(err)
	}
	if len(seen) != writers*each {
		t.Fatalf("%d records read, want %d", len(seen), writers*each)
	}
	for i, lsn := range seen {
		if lsn != uint64(i+1) {
			t.Fatalf("record %d has LSN %d, want %d", i, lsn, i+1)
		}
	}
}

// A kill inside a close, after the unread records are written and before the
// floor and the marker commit, leaves the marker: the reopen refuses the
// resume across them, never serves a gap.
func TestChangeLogInMemoryKillInsideThePersist(t *testing.T) {
	dir := t.TempDir()
	bs := openMem(t, memLogConfig(dir, true))
	var id int64
	writeNodes(t, bs, &id, 20)
	if err := bs.DropChangesThrough(10); err != nil {
		t.Fatal(err)
	}
	writeNodes(t, bs, &id, 5)
	bs.flushMu.Lock()
	bs.memLog.mu.Lock()
	recs := append([]pendingLogRecord(nil), bs.memLog.recs[bs.memLog.head:]...)
	bs.memLog.mu.Unlock()
	_, err := bs.writeLogRecords(recs)
	bs.flushMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	crashStore(t, bs)
	bs = openMem(t, memLogConfig(dir, true))
	defer func() { _ = bs.Close() }()
	if _, err := bs.ChangeFeed(10, 0); !errors.Is(err, storecontract.ErrChangesDropped) {
		t.Fatalf("resume after 10: %v, want ErrChangesDropped", err)
	}
	if floor, err := bs.ChangeLogFloor(); err != nil || floor != 25 {
		t.Fatalf("floor = %d, %v; want 25", floor, err)
	}
}
