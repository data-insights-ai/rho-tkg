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

// pwStall is the least time an actor may go without finishing a step.
const pwStall = 5 * time.Second

// pwMoves is how many of the longest finished moves an actor's step may wait for: a write waits for the
// move of each day it touches, at most ten operations and a rollback over every day.
const pwMoves = 20

// pwActor is one goroutine of a run. An actor with n > 0 is a unit stream and the run ends when every
// unit stream has done its n steps; an actor with n == 0 runs beside them until then.
type pwActor struct {
	name string
	n    int
	step func(i int) error
	// errs counts a step's error as a failure; a mover's refusal is not one.
	errs bool
	// mover marks an actor whose steps are the moves the others may wait for; their longest sets the bound.
	mover bool
}

// pwRun runs the actors and fails when one finishes no step for pwMoves longest moves, at least pwStall.
// A stalled run leaves its goroutines and store behind; the caller closes the store only on true.
func pwRun(t *testing.T, actors []pwActor) bool {
	t.Helper()
	stop := make(chan struct{})
	type state struct {
		last  atomic.Int64
		steps atomic.Int64
		ended atomic.Bool
		err   atomic.Value
	}
	sts := make([]*state, len(actors))
	var longest atomic.Int64
	var units, sides sync.WaitGroup
	for k, a := range actors {
		st := &state{}
		st.last.Store(time.Now().UnixNano())
		sts[k] = st
		wg := &sides
		if a.n > 0 {
			wg = &units
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer st.ended.Store(true)
			for i := 0; a.n == 0 || i < a.n; i++ {
				if a.n == 0 {
					select {
					case <-stop:
						return
					default:
					}
				}
				start := time.Now()
				err := a.step(i)
				for took, l := int64(time.Since(start)), longest.Load(); a.mover && took > l; l = longest.Load() {
					if longest.CompareAndSwap(l, took) {
						break
					}
				}
				if errors.Is(err, errPwAgain) {
					i--
					continue
				}
				if err != nil && a.errs && st.err.Load() == nil {
					st.err.Store(fmt.Errorf("%s step %d: %w", a.name, i, err))
				}
				st.steps.Add(1)
				st.last.Store(time.Now().UnixNano())
			}
		}()
	}
	unitsDone := make(chan struct{})
	go func() { units.Wait(); close(stop); sides.Wait(); close(unitsDone) }()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-unitsDone:
			for k, st := range sts {
				if e := st.err.Load(); e != nil {
					t.Error(e)
				}
				t.Logf("%s: %d steps", actors[k].name, st.steps.Load())
			}
			return true
		case <-tick.C:
		}
		bound := max(pwStall, pwMoves*time.Duration(longest.Load()))
		for k, st := range sts {
			if st.ended.Load() || time.Since(time.Unix(0, st.last.Load())) <= bound {
				continue
			}
			buf := make([]byte, 8<<20)
			buf = buf[:runtime.Stack(buf, true)]
			t.Fatalf("%s finished no step for %v (longest move %v) after %d steps\n%s", actors[k].name, bound,
				time.Duration(longest.Load()), st.steps.Load(), buf)
		}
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
		if n > 0 && err != nil && strings.Contains(err.Error(), pwRefused) {
			return errPwAgain
		}
		return err
	}}
}

// errPwAgain is a step's answer that it is tried again: the step is not finished, its time is a move's.
var errPwAgain = errors.New("tried again")

// pwRefused is the text of a move refused because the shard's pins were held past its wait's bound.
const pwRefused = "pins were held past the wait's bound"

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
// node's day, and two such readers on two days with a mover each; every read finishes with the history and
// every move completes.
func TestTieredDeletedHistoryReadBesideMover(t *testing.T) {
	testtier.Slow(t)
	t.Run("one day", func(t *testing.T) {
		t.Parallel()
		w := pwOpen(t, 1)
		id, want := w.gone(t, 0)
		ok := pwRun(t, []pwActor{{name: "history reader", step: w.reader(id, want), errs: true}, w.mover(w.day(t, 0), 20)})
		w.close(t, ok)
	})
	t.Run("two days", func(t *testing.T) {
		t.Parallel()
		w := pwOpen(t, 1)
		id0, want0 := w.gone(t, 0)
		id1, want1 := w.gone(t, 1)
		ok := pwRun(t, []pwActor{
			{name: "history reader of day 0", step: w.reader(id0, want0), errs: true},
			{name: "history reader of day 1", step: w.reader(id1, want1), errs: true},
			w.mover(w.day(t, 0), 20), w.mover(w.day(t, 1), 20),
		})
		w.close(t, ok)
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
	const steps = 60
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
			ok := pwRun(t, []pwActor{
				{name: "mover of every day", mover: true, step: func(i int) error {
					names := w.shardNames()
					err := w.ts.MoveShard(ftCtx, names[i%len(names)], vols[i/len(names)%2])
					time.Sleep(time.Millisecond)
					return err
				}},
				{name: "follower", errs: true, step: func(int) error { err := pull(); time.Sleep(3 * time.Millisecond); return err }},
				{name: "transactions", n: steps, errs: true, step: func(int) error {
					roll := txRng.Intn(7) == 0
					err := w.g.Tx().RunContext(ftCtx, func(tx *graphpkg.GraphTx) error {
						for n := 1 + txRng.Intn(10); n > 0; n-- {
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
