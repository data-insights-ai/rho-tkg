package tiered

import (
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/data-insights-ai/rho-tkg/v4/internal/testtier"
	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// memDayConfig is a store of day shards with the change log in badger or, with
// a small bound, in memory.
func memDayConfig(dir string, inMemory bool, bound int64) Config {
	cfg := diskChangeLogConfig(dir)
	cfg.ShardWindow = 24 * time.Hour
	cfg.ChangeLogInMemory = inMemory
	cfg.ChangeLogInMemoryBytes = bound
	return cfg
}

// tieredMemPair runs the same writes on a tiered store with the change log in
// badger and one with it in memory.
type tieredMemPair struct {
	t           *testing.T
	rng         *rand.Rand
	cfg         [2]Config
	st          [2]*Store
	caseTok     uint16
	signalTok   uint16
	follow, lag uint64
	reads       int
}

func (p *tieredMemPair) open() {
	p.t.Helper()
	for i := range p.st {
		ts, err := New(p.cfg[i])
		if err != nil {
			p.t.Fatalf("New: %v", err)
		}
		p.st[i] = ts
		p.caseTok, p.signalTok = wireRegistry(p.t, ts)
	}
}

// both runs fn on each store and fails unless the two errors agree.
func (p *tieredMemPair) both(what string, fn func(*Store) error) {
	p.t.Helper()
	var errs [2]error
	for i, s := range p.st {
		errs[i] = fn(s)
	}
	dropped := errors.Is(errs[0], storecontract.ErrChangesDropped)
	if (errs[0] == nil) != (errs[1] == nil) || dropped != errors.Is(errs[1], storecontract.ErrChangesDropped) {
		p.t.Fatalf("%s: off %v, on %v", what, errs[0], errs[1])
	}
	if errs[0] != nil && !dropped {
		p.t.Fatalf("%s: %v", what, errs[0])
	}
}

// feed reads after lsn on both stores and fails unless they return the same.
func (p *tieredMemPair) feed(after uint64, limit int) ([]storecontract.ChangeRecord, error) {
	p.t.Helper()
	var got [2][]storecontract.ChangeRecord
	var errs [2]error
	for i, s := range p.st {
		got[i], errs[i] = s.ChangeFeed(after, limit)
	}
	what := fmt.Sprintf("feed after %d limit %d", after, limit)
	if (errs[0] == nil) != (errs[1] == nil) || errors.Is(errs[0], storecontract.ErrChangesDropped) != errors.Is(errs[1], storecontract.ErrChangesDropped) {
		p.t.Fatalf("%s: off %v, on %v", what, errs[0], errs[1])
	}
	if errs[0] != nil && !errors.Is(errs[0], storecontract.ErrChangesDropped) {
		p.t.Fatalf("%s: %v", what, errs[0])
	}
	sameFeed(p.t, got[1], got[0], what)
	return got[0], errs[0]
}

// watermarks fails unless both stores report the same LSNs.
func (p *tieredMemPair) watermarks() {
	p.t.Helper()
	var last, floor [2]uint64
	for i, s := range p.st {
		var err error
		if last[i], err = s.LastCommittedLSN(); err != nil {
			p.t.Fatal(err)
		}
		if floor[i], err = s.ChangeLogFloor(); err != nil {
			p.t.Fatal(err)
		}
	}
	if last != [2]uint64{last[0], last[0]} || floor != [2]uint64{floor[0], floor[0]} {
		p.t.Fatalf("watermarks: last %v floor %v (off, on)", last, floor)
	}
}

// closedDays returns the names of the event shards other than the hot one,
// sorted, of store i.
func (p *tieredMemPair) closedDays(i int) []string {
	ts := p.st[i]
	ts.MuForTest().RLock()
	defer ts.MuForTest().RUnlock()
	var names []string
	for name, es := range ts.EventShardsForTest() {
		if es != ts.HotShardForTest() && es.Store() != nil {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return names
}

func (p *tieredMemPair) step(gen func() types.NodeID) {
	t := p.t
	switch r := p.rng.Intn(100); {
	case r < 50:
		tok := p.signalTok
		if p.rng.Intn(3) == 0 {
			tok = p.caseTok
		}
		n := 1 + p.rng.Intn(4)
		ids := make([]types.NodeID, n)
		for i := range ids {
			ids[i] = gen()
		}
		p.both("put", func(s *Store) error {
			for _, id := range ids {
				if err := s.PutNode(types.NewNode(id, tok, nil)); err != nil {
					return err
				}
			}
			return nil
		})
	case r < 54:
		for _, s := range p.st {
			forceRotation(t, s)
		}
	case r < 58:
		days := [2][]string{p.closedDays(0), p.closedDays(1)}
		if len(days[0]) > 0 && len(days[0]) == len(days[1]) {
			k := p.rng.Intn(len(days[0]))
			for i, s := range p.st {
				sealDay(t, s, days[i][k])
			}
		}
	case r < 72:
		recs, err := p.feed(p.follow, 0)
		if err != nil {
			t.Fatalf("follower after %d: %v", p.follow, err)
		}
		if len(recs) > 0 {
			p.follow = recs[len(recs)-1].LSN
			if p.rng.Intn(4) == 0 {
				p.follow = recs[p.rng.Intn(len(recs))].LSN
			}
			p.both("drop", func(s *Store) error { return s.DropChangesThrough(p.follow) })
		}
		p.reads++
	case r < 82:
		recs, err := p.feed(p.lag, 1+p.rng.Intn(100))
		if errors.Is(err, storecontract.ErrChangesDropped) {
			p.lag = p.follow
		} else if len(recs) > 0 {
			p.lag = recs[len(recs)-1].LSN
		}
	case r < 90:
		last, _ := p.st[0].LastCommittedLSN()
		_, _ = p.feed(uint64(p.rng.Int63n(int64(last)+2)), 0)
	case r < 93:
		p.reopen()
	default:
		p.watermarks()
	}
}

// reopen closes both stores cleanly and opens them again.
func (p *tieredMemPair) reopen() {
	p.t.Helper()
	for _, s := range p.st {
		if err := s.Close(); err != nil {
			p.t.Fatalf("Close: %v", err)
		}
	}
	p.open()
	p.watermarks()
}

// The merged feed of a tiered store whose shards keep the change log in memory
// equals the feed of one whose shards keep it in badger, through writes on the
// reference shard and on day shards, rotations, days sealed and reopened by
// the feed, drops, a lagging reader and reopens.
func TestTieredChangeLogInMemoryEqualsInBadger(t *testing.T) {
	testtier.Slow(t)
	const seeds, steps = 4, 150
	base := time.Now().UnixNano()
	for i := range seeds {
		seed := base + int64(i)
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			rng := rand.New(rand.NewSource(seed))
			p := &tieredMemPair{t: t, rng: rng}
			p.cfg[0] = memDayConfig(t.TempDir(), false, 0)
			p.cfg[1] = memDayConfig(t.TempDir(), true, 256<<rng.Intn(5))
			p.open()
			defer func() {
				for _, s := range p.st {
					_ = s.Close()
				}
			}()
			ng := tieredNodeGen(t)
			gen := func() types.NodeID { return types.NodeID(ng.Generate()) }
			for range steps {
				p.step(gen)
			}
			p.watermarks()
			_, _ = p.feed(p.follow, 0)
			p.reopen()
			_, _ = p.feed(p.follow, 0)
			if p.reads == 0 {
				t.Fatalf("seed %d: no follower read", seed)
			}
		})
	}
}

// Writers on the reference and a day shard, a follower that reads and drops,
// days rotating and closing, and a bound that spills: every record is read
// once, in order, before the close or after the reopen.
func TestTieredChangeLogInMemoryConcurrent(t *testing.T) {
	testtier.Slow(t)
	dir := t.TempDir()
	cfg := memDayConfig(dir, true, 512)
	cfg.FlushInterval = time.Millisecond
	ts, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	caseTok, signalTok := wireRegistry(t, ts)
	ng := tieredNodeGen(t)
	const writers, each = 3, 100
	var wg sync.WaitGroup
	var stop atomic.Bool
	var seen []uint64
	followerDone := make(chan error, 1)
	go func() {
		var cursor uint64
		for !stop.Load() {
			err := ts.ForEachChange(cursor, func(r storecontract.ChangeRecord) bool {
				cursor = r.LSN
				seen = append(seen, r.LSN)
				return true
			})
			if err == nil && cursor > 0 {
				err = ts.DropChangesThrough(cursor)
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
				tok := signalTok
				if (w+i)%3 == 0 {
					tok = caseTok
				}
				if err := ts.PutNode(types.NewNode(types.NodeID(ng.Generate()), tok, nil)); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	for range 3 {
		time.Sleep(5 * time.Millisecond)
		forceRotation(t, ts)
		ts.SetIdleTimeoutForTest(time.Nanosecond)
		ts.CloseIdleShardsForTest()
	}
	wg.Wait()
	stop.Store(true)
	if err := <-followerDone; err != nil {
		t.Fatal(err)
	}
	if err := ts.Close(); err != nil {
		t.Fatal(err)
	}
	ts, err = New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ts.Close() }()
	wireRegistry(t, ts)
	var cursor uint64
	if len(seen) > 0 {
		cursor = seen[len(seen)-1]
	}
	if err := ts.ForEachChange(cursor, func(r storecontract.ChangeRecord) bool {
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
