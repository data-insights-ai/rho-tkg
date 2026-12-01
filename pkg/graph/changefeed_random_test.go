package graph_test

import (
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/data-insights-ai/rho-tkg/v4/internal/testtier"
	graphpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// ftRandom is the entities the random writers share.
type ftRandom struct {
	mu    sync.Mutex
	nodes []types.NodeID
	rels  []types.RelID
}

func (r *ftRandom) node(rng *rand.Rand) types.NodeID {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.nodes[rng.Intn(len(r.nodes))]
}

func (r *ftRandom) rel(rng *rand.Rand) (types.RelID, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.rels) == 0 {
		return 0, false
	}
	return r.rels[rng.Intn(len(r.rels))], true
}

func (r *ftRandom) addNode(n types.NodeID) {
	r.mu.Lock()
	r.nodes = append(r.nodes, n)
	r.mu.Unlock()
}

// ftOpDays and ftOpFarDay are the days an operation writes: one of the first ftOpDays, or ftOpFarDay.
const (
	ftOpDays   = 5
	ftOpFarDay = 60
)

// ftOpCreates is the most entities one operation creates: a node or a relationship.
const ftOpCreates = 1

// op runs one random mutation; an error (an entity another writer deleted) is the caller's to ignore.
func (r *ftRandom) op(rng *rand.Rand, a ftAPI, inTx bool) error {
	d := rng.Intn(ftOpDays)
	if rng.Intn(5) == 0 {
		d = ftOpFarDay
	}
	switch k := rng.Intn(12); {
	case k < 1:
		n, err := a.addNode([]string{[]string{"File", "Proc"}[rng.Intn(2)]}, map[string]any{"v": int64(rng.Intn(9))})
		if err == nil {
			r.addNode(n.InternalID())
		}
		return err
	case k < 2:
		n, err := a.addNode([]string{"Signal"}, map[string]any{"tkg_valid_from": ftDay(d, rng.Intn(24)), "v": int64(1)})
		if err == nil {
			r.addNode(n.InternalID())
		}
		return err
	case k < 6:
		rel, err := a.addRel(r.node(rng), r.node(rng), map[string]any{"tkg_valid_from": ftDay(d, rng.Intn(24)) + int64(rng.Intn(1000)), "v": int64(rng.Intn(9))})
		if err == nil {
			r.mu.Lock()
			r.rels = append(r.rels, rel.InternalID())
			r.mu.Unlock()
		}
		return err
	case k < 7:
		id, ok := r.rel(rng)
		if !ok {
			return nil
		}
		return a.updRel(id, map[string]any{"v": int64(rng.Intn(99))})
	case k < 8:
		id, ok := r.rel(rng)
		if !ok {
			return nil
		}
		if a.verIv != nil && rng.Intn(2) == 0 {
			return a.verIv(id)
		}
		return a.updRel(id, map[string]any{"tkg_valid_from": ftDay(d, rng.Intn(24))})
	case k < 9:
		id, ok := r.rel(rng)
		if !ok {
			return nil
		}
		return a.delRel(id)
	case k < 10:
		r.mu.Lock()
		if len(r.nodes) < 8 {
			r.mu.Unlock()
			return nil
		}
		id := r.nodes[2+rng.Intn(len(r.nodes)-2)]
		r.mu.Unlock()
		return a.delNode(id)
	case k < 11:
		return a.updNode(r.node(rng), map[string]any{"v": int64(rng.Intn(99))})
	default:
		if inTx {
			time.Sleep(time.Duration(rng.Intn(60)) * time.Millisecond) // lets a cold day's idle close fire inside the transaction
		}
		return nil
	}
}

// A writer of transactions, a writer of standalone writes and a follower that pulls all the time run together;
// at the end the follower, a replica from LSN 0 and a replica of the reopened store equal the primary.
func TestChangeFeedRandom(t *testing.T) {
	testtier.Slow(t)
	const steps, seeds = 150, 8
	for _, s := range []string{"memory", "badger", "sharded", "tiered"} {
		for seed := int64(1); seed <= seeds; seed++ {
			t.Run(fmt.Sprintf("%s/seed=%d", s, seed), func(t *testing.T) {
				t.Parallel()
				ftRandomRun(t, s, seed, steps)
			})
		}
	}
}

func ftRandomRun(t *testing.T, s string, seed int64, steps int) {
	w, err := ftOpen(s, t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.g.Close() }()
	if w.ts != nil {
		w.ts.SetIdleTimeoutForTest(40 * time.Millisecond)
	}
	if err := w.setup(); err != nil {
		t.Fatal(err)
	}
	r := &ftRandom{nodes: []types.NodeID{w.hub, w.peer}, rels: []types.RelID{w.relA, w.relB}}
	follower, err := ftReplica(w.g)
	if err != nil {
		t.Fatal(err)
	}
	var cursor uint64
	var followErr atomic.Value
	pull := func() bool {
		recs, err := w.g.Replication().ChangeFeed(cursor, 0)
		if err == nil && len(recs) > 0 {
			_, err = follower.Replication().ApplyChanges(recs)
			cursor = recs[len(recs)-1].LSN
		}
		if err != nil {
			followErr.Store(err)
			return false
		}
		return true
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if !pull() {
				return
			}
			time.Sleep(3 * time.Millisecond)
		}
	}()
	var units, alone atomic.Int64
	go func() {
		defer wg.Done()
		rng := rand.New(rand.NewSource(seed))
		for i := 0; i < steps && followErr.Load() == nil; i++ {
			roll := rng.Intn(7) == 0
			err := w.g.Tx().RunContext(ftCtx, func(tx *graphpkg.GraphTx) error {
				for n := 1 + rng.Intn(10); n > 0; n-- {
					_ = r.op(rng, ftTxAPI(tx), true)
				}
				if roll {
					return errFTRollBack
				}
				return nil
			})
			if err != nil && !errors.Is(err, errFTRollBack) {
				t.Errorf("transaction %d: %v", i, err)
			}
			units.Add(1)
		}
	}()
	go func() {
		defer wg.Done()
		rng := rand.New(rand.NewSource(seed + 1000))
		for i := 0; i < steps*4 && followErr.Load() == nil; i++ {
			_ = r.op(rng, ftAloneAPI(w.g), false)
			alone.Add(1)
			time.Sleep(time.Duration(rng.Intn(4)) * time.Millisecond)
		}
	}()
	for (units.Load() < int64(steps) || alone.Load() < int64(steps*4)) && followErr.Load() == nil {
		time.Sleep(5 * time.Millisecond)
	}
	close(stop)
	wg.Wait()
	if e := followErr.Load(); e != nil {
		t.Fatalf("the follower, pulling beside the writers: %v", e)
	}
	if err := w.flush(); err != nil {
		t.Fatal(err)
	}
	if !pull() {
		t.Fatalf("the follower's last pull: %v", followErr.Load())
	}
	if err := ftSame(w.g, follower, "the follower"); err != nil {
		t.Fatal(err)
	}
	if err := ftFromZero(w); err != nil {
		t.Fatal(err)
	}
	if s != "memory" {
		if err := w.reopen(); err != nil {
			t.Fatal(err)
		}
		if err := ftFromZero(w); err != nil {
			t.Fatalf("reopened: %v", err)
		}
	}
}
