package graph_test

import (
	"errors"
	"fmt"
	"math/rand"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/data-insights-ai/rho-tkg/v4/internal/testtier"
	graphpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/tiered"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// Callers of a tiered store beside a shard's mover, its writable upgrade or its idle close: each actor
// must keep finishing its steps, else the run fails with every goroutine printed.

// pwMoves is how many mover calls may return while an actor finishes no step, unless the actor sets its
// own: a write waits for the move of each day it touches.
const pwMoves = 20

// pwHang is how long a single call may go without returning, the same for every run.
const pwHang = 60 * time.Second

// pwActor is one goroutine of a run. An actor with n > 0 is a unit stream and the run ends when every
// unit stream has done its n steps; an actor with n == 0 runs beside them until then.
type pwActor struct {
	name string
	n    int
	step func(i int) error
	// errs counts a step's error as a failure; a mover's refusal is not one.
	errs bool
	// mover marks an actor whose calls are the moves the others may wait for.
	mover bool
	// moves is how many mover calls may return while this actor finishes no step; 0 is the run's count.
	moves int64
}

// pwRun runs the actors under pwWatch with pwMoves and pwHang.
func pwRun(t *testing.T, actors []pwActor) bool {
	t.Helper()
	return pwWatch(t, actors, pwMoves, pwHang)
}

// pwWatch runs the actors and fails when an actor that is not a mover finishes no step while more than
// moves mover calls return, a mover is refused more than moves times in a row, or one call runs past hang.
// A failed run stops its actors at their next step and leaves the store open; the caller closes it on true.
func pwWatch(tb testing.TB, actors []pwActor, moves int64, hang time.Duration) bool {
	tb.Helper()
	type state struct {
		since   atomic.Int64 // start of the current call in Unix ns, 0 between calls
		count   atomic.Int64 // a mover's refused calls; unused for the others
		mark    atomic.Int64 // the counted calls at the last finished step
		steps   atomic.Int64
		gap     atomic.Int64 // the most counted calls between two finished steps
		longest atomic.Int64 // the longest single call in ns
		ended   atomic.Bool
		err     atomic.Value
	}
	var moverCalls atomic.Int64
	counted := func(a pwActor, st *state) int64 {
		if a.mover {
			return st.count.Load()
		}
		return moverCalls.Load()
	}
	sts := make([]*state, len(actors))
	for k := range sts {
		sts[k] = &state{}
	}
	var failed atomic.Pointer[string]
	woken := make(chan struct{}, 1)
	fail := func(msg string) {
		if failed.CompareAndSwap(nil, &msg) {
			woken <- struct{}{}
		}
	}
	allowed := func(a pwActor) int64 {
		if a.moves > 0 && !a.mover {
			return a.moves
		}
		return moves
	}
	over := func() {
		for k, st := range sts {
			if st.ended.Load() {
				continue
			}
			gap := counted(actors[k], st) - st.mark.Load()
			if gap <= allowed(actors[k]) {
				continue
			}
			if actors[k].mover {
				fail(fmt.Sprintf("%s was refused %d times in a row after %d steps", actors[k].name, gap, st.steps.Load()))
			} else {
				fail(fmt.Sprintf("%s finished no step while %d mover calls returned, after %d steps", actors[k].name, gap, st.steps.Load()))
			}
		}
	}
	quit, stop := make(chan struct{}), make(chan struct{})
	var units, sides sync.WaitGroup
	for k, a := range actors {
		st := sts[k]
		wg := &sides
		if a.n > 0 {
			wg = &units
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer st.ended.Store(true)
			for i := 0; a.n == 0 || i < a.n; i++ {
				select {
				case <-quit:
					return
				case <-stop:
					if a.n == 0 {
						return
					}
				default:
				}
				start := time.Now()
				st.since.Store(start.UnixNano())
				err := a.step(i)
				st.since.Store(0)
				for took, l := int64(time.Since(start)), st.longest.Load(); took > l; l = st.longest.Load() {
					if st.longest.CompareAndSwap(l, took) {
						break
					}
				}
				again := errors.Is(err, errPwAgain)
				if again && a.mover {
					st.count.Add(1)
				}
				if a.mover {
					moverCalls.Add(1)
				}
				if again {
					i--
				} else {
					if err != nil && a.errs && st.err.Load() == nil {
						st.err.Store(fmt.Errorf("%s step %d: %w", a.name, i, err))
					}
					now := counted(a, st)
					if gap := now - st.mark.Swap(now); gap > st.gap.Load() {
						st.gap.Store(gap)
					}
					st.steps.Add(1)
				}
				if a.mover {
					over()
				}
			}
		}()
	}
	unitsDone := make(chan struct{})
	go func() { units.Wait(); close(stop); sides.Wait(); close(unitsDone) }()
	tick := time.NewTicker(min(max(hang/10, time.Millisecond), 100*time.Millisecond))
	defer tick.Stop()
	for {
		select {
		case <-unitsDone:
		case <-woken:
		case <-tick.C:
			for k, st := range sts {
				if s := st.since.Load(); s != 0 && time.Since(time.Unix(0, s)) > hang {
					fail(fmt.Sprintf("%s: a call has not returned for %v, after %d steps", actors[k].name, hang, st.steps.Load()))
				}
			}
			if failed.Load() == nil {
				continue
			}
		}
		if msg := failed.Load(); msg != nil {
			buf := make([]byte, 8<<20)
			buf = buf[:runtime.Stack(buf, true)]
			close(quit)
			tb.Fatalf("%s\n%s", *msg, buf)
			return false
		}
		var log strings.Builder
		for k, st := range sts {
			if e := st.err.Load(); e != nil {
				tb.Error(e)
			}
			fmt.Fprintf(&log, "\n%s: %d steps, at most %d of %d counted calls between two, longest call %v", actors[k].name,
				st.steps.Load(), st.gap.Load(), allowed(actors[k]), time.Duration(st.longest.Load()).Round(time.Millisecond))
		}
		tb.Logf("margins of the counted calls and %v:%s", hang, log.String())
		return true
	}
}

// pwWorld is a tiered store on disk with a cold volume, at most maxCold cold handles and no idle tick of
// its own, with a hub and a peer on the reference shard and one event node on day 0.
type pwWorld struct {
	g         *graphpkg.Graph
	ts        *tiered.Store
	hub, peer types.NodeID
}

func pwOpen(t *testing.T, maxCold int) *pwWorld {
	t.Helper()
	dir := t.TempDir()
	if err := os.MkdirAll(dir+"/cold", 0o755); err != nil {
		t.Fatal(err)
	}
	s, err := tiered.New(tiered.Config{DataDir: dir + "/t", ColdDir: dir + "/cold", RefLabels: []string{"File", "Proc"},
		ShardWindow: 24 * time.Hour, ShardWindowLocation: time.UTC, ColdAfter: 48 * time.Hour,
		MintAtValidFrom: true, RelsByMint: true, MemTableSize: 8 << 20,
		ChangeLog: true, IdleTimeout: time.Hour, MaxOpenColdShards: maxCold, Clock: func() time.Time { return ftClock }})
	if err != nil {
		t.Fatal(err)
	}
	g, err := graphpkg.New(graphpkg.Config{SnowflakeNodeID: 1, UntimedValidStart: graphpkg.UntimedUnbounded, Store: s})
	if err != nil {
		t.Fatal(err)
	}
	w := &pwWorld{g: g, ts: s}
	err = g.Tx().RunContext(ftCtx, func(tx *graphpkg.GraphTx) error {
		h, err := tx.AddNode([]string{"File"}, map[string]any{"v": int64(0)})
		if err != nil {
			return err
		}
		p, err := tx.AddNode([]string{"Proc"}, map[string]any{"v": int64(0)})
		if err != nil {
			return err
		}
		w.hub, w.peer = h.InternalID(), p.InternalID()
		_, err = tx.AddNode([]string{"Signal"}, map[string]any{"tkg_valid_from": ftDay(0, 3), "v": int64(0)})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func (w *pwWorld) close(t *testing.T, ok bool) {
	if !ok {
		return
	}
	if err := w.g.Close(); err != nil {
		t.Error(err)
	}
}

// day is the name of the event shard of day d, made by a node on it when there is none yet.
func (w *pwWorld) day(t *testing.T, d int) string {
	t.Helper()
	name := ftBase.Add(time.Duration(d) * 24 * time.Hour).Format("2006-01-02")
	if _, ok := w.ts.EventShardsForTest()[name]; ok {
		return name
	}
	if _, err := w.g.Nodes().Add(ftCtx, []string{"Signal"}, map[string]any{"tkg_valid_from": ftDay(d, 2), "v": int64(0)}); err != nil {
		t.Fatal(err)
	}
	return w.day(t, d)
}

// gone is a node on day d that was updated and deleted again: live nowhere, its history on day d.
func (w *pwWorld) gone(t *testing.T, d int) (types.NodeID, []string) {
	t.Helper()
	n, err := w.g.Nodes().Add(ftCtx, []string{"Signal"}, map[string]any{"tkg_valid_from": ftDay(d, 5), "v": int64(1)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.g.Nodes().Update(ftCtx, n.InternalID(), map[string]any{"v": int64(2)}); err != nil {
		t.Fatal(err)
	}
	if err := w.g.Nodes().Delete(ftCtx, n.InternalID()); err != nil {
		t.Fatal(err)
	}
	h, err := w.history(n.InternalID())
	if err != nil || len(h) < 2 {
		t.Fatalf("the deleted node's history %v: %v", h, err)
	}
	return n.InternalID(), h
}

// history is the store's history of id, read by the tiered store's own door.
func (w *pwWorld) history(id types.NodeID) ([]string, error) {
	h, err := w.ts.GetNodeHistory(id)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(h))
	for _, v := range h {
		out = append(out, fmt.Sprintf("%d:%v", v.Version(), v.PropertiesMap()["v"]))
	}
	return out, nil
}

// reader reads the history of id and compares it with want.
func (w *pwWorld) reader(id types.NodeID, want []string) func(int) error {
	return func(int) error {
		h, err := w.history(id)
		if err != nil {
			return err
		}
		if !slices.Equal(h, want) {
			return fmt.Errorf("history %v, want %v", h, want)
		}
		return nil
	}
}

// mover moves the shard name to the cold volume and back, all the time; with n > 0 it is a unit stream
// of n moves, each of which must complete, a move refused for held pins tried again.
func (w *pwWorld) mover(name string, n int) pwActor {
	vols := []string{"cold", "hot"}
	return pwActor{name: "mover of " + name, n: n, errs: n > 0, mover: true, step: func(i int) error {
		err := w.ts.MoveShard(ftCtx, name, vols[i%2])
		time.Sleep(time.Millisecond)
		if n > 0 {
			return pwAgain(err)
		}
		return err
	}}
}

// pwAgain turns a move refused for held pins into a step tried again.
func pwAgain(err error) error {
	if errors.Is(err, tiered.ErrShardPinned) {
		return errPwAgain
	}
	return err
}

// errPwAgain is a step's answer that it is tried again: the step is not finished.
var errPwAgain = errors.New("tried again")

// settled moves each named shard to the cold volume once; a pin left behind refuses the move.
func (w *pwWorld) settled(tb testing.TB, names ...string) {
	tb.Helper()
	for _, name := range names {
		if err := w.ts.MoveShard(ftCtx, name, "cold"); err != nil {
			tb.Errorf("the first move of %s after the run: %v", name, err)
		}
	}
}

// nodeCount is the number of live nodes.
func (w *pwWorld) nodeCount(t *testing.T) int {
	t.Helper()
	ns, err := w.g.Nodes().All(storepkg.QueryOpts{})
	if err != nil {
		t.Fatal(err)
	}
	return len(ns)
}

// TestTieredRollbackBesideMover: a transaction creates a node or a relationship on a day whose shard moves
// to and fro, and rolls back; every unit finishes and the graph keeps none of them.
func TestTieredRollbackBesideMover(t *testing.T) {
	testtier.Slow(t)
	for _, what := range []string{"node", "relationship"} {
		t.Run(what, func(t *testing.T) {
			t.Parallel()
			w := pwOpen(t, 1)
			day0 := w.day(t, 0)
			before := w.nodeCount(t)
			errRoll := errors.New("roll back")
			unit := func(i int) error {
				at := ftDay(0, 1+i%20) + int64(i)
				err := w.g.Tx().RunContext(ftCtx, func(tx *graphpkg.GraphTx) error {
					var err error
					if what == "node" {
						_, err = tx.AddNode([]string{"Signal"}, map[string]any{"tkg_valid_from": at, "v": int64(1)})
					} else {
						_, err = tx.AddRelationshipByID("LOAD", w.hub, w.peer, map[string]any{"tkg_valid_from": at, "v": int64(1)})
					}
					if err != nil {
						return err
					}
					return errRoll
				})
				if errors.Is(err, errRoll) {
					return nil
				}
				return err
			}
			ok := pwRun(t, []pwActor{{name: "rollback of a created " + what, n: 30, step: unit, errs: true}, w.mover(day0, 0)})
			defer w.close(t, ok)
			if got := w.nodeCount(t); got != before {
				t.Errorf("%d nodes after the rollbacks, want %d", got, before)
			}
			rels, err := w.g.Rels().Outgoing(w.hub, "LOAD")
			if err != nil || len(rels) != 0 {
				t.Errorf("relationships of the hub after the rollbacks: %d (%v), want 0", len(rels), err)
			}
		})
	}
}

// TestTieredDeletedHistoryReadBesideMover: a reader of a deleted node's history beside the mover of the
// node's day, and two such readers on two days with a mover each; every read finishes with the history,
// every move completes, and once the actors stop each day moves on its first call.
func TestTieredDeletedHistoryReadBesideMover(t *testing.T) {
	testtier.Slow(t)
	t.Run("one day", func(t *testing.T) {
		t.Parallel()
		w := pwOpen(t, 1)
		id, want := w.gone(t, 0)
		day0 := w.day(t, 0)
		ok := pwRun(t, []pwActor{{name: "history reader", step: w.reader(id, want), errs: true}, w.mover(day0, 20)})
		defer w.close(t, ok)
		if ok {
			w.settled(t, day0)
			if err := w.reader(id, want)(0); err != nil {
				t.Error(err)
			}
		}
	})
	t.Run("two days", func(t *testing.T) {
		t.Parallel()
		w := pwOpen(t, 1)
		id0, want0 := w.gone(t, 0)
		id1, want1 := w.gone(t, 1)
		day0, day1 := w.day(t, 0), w.day(t, 1)
		ok := pwRun(t, []pwActor{
			{name: "history reader of day 0", step: w.reader(id0, want0), errs: true},
			{name: "history reader of day 1", step: w.reader(id1, want1), errs: true},
			w.mover(day0, 20), w.mover(day1, 20),
		})
		defer w.close(t, ok)
		if ok {
			w.settled(t, day0, day1)
			if err := errors.Join(w.reader(id0, want0)(0), w.reader(id1, want1)(0)); err != nil {
				t.Error(err)
			}
		}
	})
}

// TestTieredDeletedHistoryReadBesideWriterOnClosedDay: with no move, a reader of a deleted node's history
// and a standalone writer of new nodes on the same cold day, its handle closed between their calls.
func TestTieredDeletedHistoryReadBesideWriterOnClosedDay(t *testing.T) {
	testtier.Slow(t)
	w := pwOpen(t, 0)
	id, want := w.gone(t, 0)
	before := w.nodeCount(t)
	w.ts.SetIdleTimeoutForTest(time.Millisecond)
	var wrote atomic.Int64
	ok := pwRun(t, []pwActor{
		{name: "history reader", n: 200, step: func(i int) error {
			err := w.reader(id, want)(i)
			time.Sleep(2 * time.Millisecond)
			return err
		}, errs: true},
		{name: "writer on the day", errs: true, step: func(i int) error {
			_, err := w.g.Nodes().Add(ftCtx, []string{"Signal"}, map[string]any{"tkg_valid_from": ftDay(0, 7) + int64(i%1000), "v": int64(1)})
			if err == nil {
				wrote.Add(1)
			}
			time.Sleep(3 * time.Millisecond)
			return err
		}},
		{name: "idle close", step: func(int) error { w.ts.CloseIdleShardsForTest(); time.Sleep(time.Millisecond); return nil }},
	})
	defer w.close(t, ok)
	if got, want := w.nodeCount(t), before+int(wrote.Load()); got != want {
		t.Errorf("%d nodes after the writes, want %d", got, want)
	}
}

// TestTieredSoakBesideMovers: transactions with rollbacks, standalone writes and a follower pulling run while
// every cold day moves between the cold and the hot volume all the time; every actor keeps finishing its steps,
// and the follower, a replica from LSN 0 and the reopened store equal the primary.
func TestTieredSoakBesideMovers(t *testing.T) {
	testtier.Slow(t)
	const steps, txOps = 60, 10
	for seed := int64(1); seed <= 2; seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			t.Parallel()
			w, err := ftOpen("tiered", t.TempDir(), 1)
			if err != nil {
				t.Fatal(err)
			}
			w.ts.SetIdleTimeoutForTest(40 * time.Millisecond)
			if err := w.setup(); err != nil {
				t.Fatal(err)
			}
			r := &ftRandom{nodes: []types.NodeID{w.hub, w.peer}, rels: []types.RelID{w.relA, w.relB}}
			follower, err := ftReplica(w.g)
			if err != nil {
				t.Fatal(err)
			}
			var cursor uint64
			pull := func() error {
				recs, err := w.g.Replication().ChangeFeed(cursor, 0)
				if err == nil && len(recs) > 0 {
					_, err = follower.Replication().ApplyChanges(recs)
					cursor = recs[len(recs)-1].LSN
				}
				return err
			}
			vols := []string{"cold", "hot"}
			txRng, aloneRng := rand.New(rand.NewSource(seed)), rand.New(rand.NewSource(seed+1000))
			var rolled atomic.Int64
			// days are the shards a transaction may write: those of the setup and the days ftRandom.op writes.
			days := map[string]bool{}
			for _, name := range w.shardNames() {
				days[name] = true
			}
			for d := range ftOpDays {
				days[ftBase.AddDate(0, 0, d).Format("2006-01-02")] = true
			}
			days[ftBase.AddDate(0, 0, ftOpFarDay).Format("2006-01-02")] = true
			ok := pwRun(t, []pwActor{
				{name: "mover of every day", mover: true, step: func(i int) error {
					names := w.shardNames()
					err := w.ts.MoveShard(ftCtx, names[i%len(names)], vols[i/len(names)%2])
					time.Sleep(time.Millisecond)
					return err
				}},
				{name: "follower", errs: true, step: func(int) error { err := pull(); time.Sleep(3 * time.Millisecond); return err }},
				// A rollback waits for a move per created entity and day written since the transaction began,
				// and each operation for one more: txOps × ftOpCreates × days + txOps.
				{name: "transactions", n: steps, errs: true, moves: int64(txOps*ftOpCreates*len(days) + txOps), step: func(int) error {
					roll := txRng.Intn(7) == 0
					err := w.g.Tx().RunContext(ftCtx, func(tx *graphpkg.GraphTx) error {
						for n := 1 + txRng.Intn(txOps); n > 0; n-- {
							_ = r.op(txRng, ftTxAPI(tx), true)
						}
						if roll {
							return errFTRollBack
						}
						return nil
					})
					if errors.Is(err, errFTRollBack) {
						rolled.Add(1)
						return nil
					}
					return err
				}},
				{name: "standalone writes", n: steps * 4, step: func(int) error {
					err := r.op(aloneRng, ftAloneAPI(w.g), false)
					time.Sleep(time.Duration(aloneRng.Intn(4)) * time.Millisecond)
					return err
				}},
			})
			if !ok {
				return
			}
			defer func() { _ = w.g.Close() }()
			t.Logf("rolled back %d", rolled.Load())
			if err := w.flush(); err != nil {
				t.Fatal(err)
			}
			if err := pull(); err != nil {
				t.Fatalf("the follower's last pull: %v", err)
			}
			if err := ftSame(w.g, follower, "the follower"); err != nil {
				t.Fatal(err)
			}
			if err := ftFromZero(w); err != nil {
				t.Fatal(err)
			}
			if err := w.reopen(); err != nil {
				t.Fatal(err)
			}
			if err := ftFromZero(w); err != nil {
				t.Fatalf("reopened: %v", err)
			}
		})
	}
}

// pwTB records a watched run's failure in place of the test's.
type pwTB struct {
	testing.TB
	mu     sync.Mutex
	failed bool
	msg    string
}

func (p *pwTB) Helper()                   {}
func (p *pwTB) Logf(string, ...any)       {}
func (p *pwTB) Error(a ...any)            { p.fail(fmt.Sprint(a...)) }
func (p *pwTB) Errorf(f string, a ...any) { p.fail(fmt.Sprintf(f, a...)) }
func (p *pwTB) Fatalf(f string, a ...any) { p.fail(fmt.Sprintf(f, a...)) }
func (p *pwTB) report() (bool, string)    { p.mu.Lock(); defer p.mu.Unlock(); return p.failed, p.msg }
func (p *pwTB) fail(msg string)           { p.mu.Lock(); defer p.mu.Unlock(); p.failed, p.msg = true, p.msg+msg }

// pwWatched runs pwWatch on a recorder and returns whether the run passed and its failure's first line;
// a run that has not ended within 2 s fails the test.
func pwWatched(t *testing.T, actors []pwActor, moves int64, hang time.Duration) (bool, string) {
	t.Helper()
	rec := &pwTB{TB: t}
	ended := make(chan bool, 1)
	go func() { ended <- pwWatch(rec, actors, moves, hang) }()
	select {
	case ok := <-ended:
		failed, msg := rec.report()
		first, _, _ := strings.Cut(msg, "\n")
		return ok && !failed, first
	case <-time.After(2 * time.Second):
		t.Fatal("the watched run has not ended within 2 s")
		return false, ""
	}
}

// TestPinWaitWatchdog: the watchdog fails a run with an actor left behind by the mover's calls (the run's
// count or the actor's own), a call that never returns or a move refused in a row, each after a set number
// of calls or the hang cap, and passes a run whose slow mover lets everyone advance.
func TestPinWaitWatchdog(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	blocked := func(int) error { <-release; return nil }
	moverEvery := func(d time.Duration) pwActor {
		return pwActor{name: "mover", mover: true, step: func(int) error { time.Sleep(d); return nil }}
	}
	cases := []struct {
		name   string
		actors []pwActor
		hang   time.Duration
		want   string
	}{
		{"a reader left behind by a fast mover", []pwActor{{name: "reader", n: 1, step: blocked}, moverEvery(0)},
			time.Minute, "reader finished no step while 4 mover calls returned"},
		{"a reader left behind by a slow mover", []pwActor{{name: "reader", n: 1, step: blocked}, moverEvery(50 * time.Millisecond)},
			time.Minute, "reader finished no step while 4 mover calls returned"},
		{"a reader with its own count of 6", []pwActor{{name: "reader", n: 1, moves: 6, step: blocked}, moverEvery(0)},
			time.Minute, "reader finished no step while 7 mover calls returned"},
		{"a call that never returns", []pwActor{{name: "writer", n: 1, step: blocked}},
			50 * time.Millisecond, "writer: a call has not returned for 50ms"},
		{"a move refused for ever", []pwActor{{name: "mover", n: 1, mover: true, errs: true, step: func(int) error {
			return pwAgain(fmt.Errorf("move: %w", tiered.ErrShardPinned))
		}}}, time.Minute, "mover was refused 4 times in a row"},
		{"a slow mover beside readers that advance", []pwActor{
			{name: "mover", n: 3, mover: true, errs: true, step: func(int) error { time.Sleep(50 * time.Millisecond); return nil }},
			{name: "reader", errs: true, step: func(int) error { time.Sleep(time.Millisecond); return nil }},
		}, time.Minute, ""},
	}
	for _, c := range cases {
		ok, msg := pwWatched(t, c.actors, 3, c.hang)
		if c.want == "" && !ok {
			t.Errorf("%s: failed: %s", c.name, msg)
		}
		if c.want != "" && (ok || !strings.HasPrefix(msg, c.want)) {
			t.Errorf("%s: passed %v with %q, want a failure %q", c.name, ok, msg, c.want)
		}
	}
}

// TestPinWaitWatchdogLeakedPin: a pin held after a run refuses the first move after it.
func TestPinWaitWatchdogLeakedPin(t *testing.T) {
	testtier.Slow(t)
	w := pwOpen(t, 1)
	day0 := w.day(t, 0)
	defer w.close(t, true)
	es := w.ts.EventShardsForTest()[day0]
	if _, err := es.CheckoutStoreForTest(w.ts); err != nil {
		t.Fatal(err)
	}
	rec := &pwTB{TB: t}
	w.settled(rec, day0)
	es.CheckinStoreForTest()
	if failed, msg := rec.report(); !failed || !strings.Contains(msg, tiered.ErrShardPinned.Error()) {
		t.Errorf("the first move beside a held pin: failed %v with %q, want the refusal", failed, msg)
	}
}
