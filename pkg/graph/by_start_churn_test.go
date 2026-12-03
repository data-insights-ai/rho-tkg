package graph_test

import (
	"context"
	"math"
	"math/rand/v2"
	"path/filepath"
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

// churnRel is the writer's record of one relationship, in the writer's sequence numbers (0: not yet).
type churnRel struct {
	id                    atomic.Int64
	created, ended        atomic.Int64 // ended: deleted
	touchStart, touchDone atomic.Int64 // the last update or delete
}

// touched reports whether a write of r may have run during a read begun at begin: one started since, or one
// that ended since, or one still running.
func (r *churnRel) touched(begin int64) bool {
	s := r.touchStart.Load()
	d := r.touchDone.Load()
	return s >= begin || d >= begin || s > d
}

// churnPad gives each relationship's row two kilobytes.
var churnPad = string(make([]byte, 2048))

// Reads of a node's relationships by valid start on a tiered store, beside a writer that creates, moves (an update
// with history) and deletes them while days go cold, close, reopen and move between volumes, return every
// relationship no write touched during the read exactly once and none deleted before the read began.
func TestByStartReadsBesideChurnOnTheTieredStore(t *testing.T) {
	testtier.Slow(t)
	dir := t.TempDir()
	var now atomic.Int64
	now.Store(byStartBase.Add(10 * 24 * time.Hour).UnixMilli())
	ts, err := tiered.New(tiered.Config{DataDir: filepath.Join(dir, "hot"), WarmDir: filepath.Join(dir, "warm"),
		RefLabels: []string{"File"}, ShardWindow: 24 * time.Hour, ShardWindowLocation: time.UTC, ColdAfter: 48 * time.Hour,
		MintAtValidFrom: true, RelsByMint: true, AdjacencyByValidStart: true, MemTableSize: 8 << 20,
		CacheBudgetBytes: 32 << 10, FlushInterval: time.Millisecond, ChangeLog: true,
		Clock: func() time.Time { return time.UnixMilli(now.Load()).UTC() }})
	if err != nil {
		t.Fatal(err)
	}
	g, err := graphpkg.New(graphpkg.Config{SnowflakeNodeID: 1, UntimedValidStart: graphpkg.UntimedUnbounded, Store: ts})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = g.Close() }()
	ctx := context.Background()
	hub, err := g.Nodes().Add(ctx, []string{"File"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	peer, err := g.Nodes().Add(ctx, []string{"File"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	const most = 100_000
	rels := make([]churnRel, most)
	var seq, made, reads, wrong atomic.Int64
	var index sync.Map // relationship ID to the writer's index
	var moves, rows atomic.Int64
	var first atomic.Pointer[error]
	failed := func(err error) { first.CompareAndSwap(nil, &err) }
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { // the writer
		defer wg.Done()
		rng := rand.New(rand.NewPCG(3, 9))
		var live []int64
		for {
			select {
			case <-stop:
				return
			default:
			}
			switch op := rng.IntN(100); {
			case op < 50 || len(live) < 20:
				i := made.Load()
				if i >= most {
					return
				}
				at := now.Load() - rng.Int64N(36*int64(time.Hour/time.Millisecond)) // on a day still hot
				r, err := g.Rels().AddByID(ctx, "LOAD", hub.ID(), peer.ID(), map[string]any{"tkg_valid_from": at, "pad": churnPad})
				if err != nil {
					failed(err)
					return
				}
				rels[i].id.Store(int64(r.ID()))
				index.Store(r.ID(), i)
				rels[i].created.Store(seq.Add(1))
				made.Store(i + 1)
				live = append(live, i)
			case op < 80:
				i := live[rng.IntN(len(live))]
				rels[i].touchStart.Store(seq.Add(1))
				if _, err := g.Rels().Update(ctx, types.RelID(rels[i].id.Load()), map[string]any{"w": rng.Int64()}); err != nil {
					failed(err)
					return
				}
				rels[i].touchDone.Store(seq.Add(1))
			default:
				k := rng.IntN(len(live))
				i := live[k]
				live = append(live[:k], live[k+1:]...)
				rels[i].touchStart.Store(seq.Add(1))
				if err := g.Rels().Delete(ctx, types.RelID(rels[i].id.Load())); err != nil {
					failed(err)
					return
				}
				e := seq.Add(1)
				rels[i].ended.Store(e)
				rels[i].touchDone.Store(e)
			}
		}
	}()
	wg.Add(1)
	go func() { // days go cold, close and move to the warm volume and back
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			case <-time.After(200 * time.Millisecond):
			}
			now.Add(int64(6 * time.Hour / time.Millisecond))
			byStartSeal(ts)
			names := ts.EventShardNamesForTest()
			if len(names) > 2 {
				name := names[rand.IntN(len(names)-2)]
				for _, vol := range []string{tiered.VolumeWarm, tiered.VolumeHot} {
					if ts.MoveShard(ctx, name, vol) == nil { // a shard pinned by a read refuses the move: tried again later
						moves.Add(1)
					}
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
				begin, n := seq.Load(), made.Load()
				if n < 100 {
					time.Sleep(time.Millisecond)
					continue
				}
				seen := map[types.RelID]int{}
				err := g.Rels().ForEachAdjacentByValidStart(ctx, hub.ID(), "LOAD", false,
					storepkg.ValidStartRange{From: math.MinInt64, To: math.MaxInt64}, false, func(r *types.Relationship) bool {
						seen[r.ID()]++
						return true
					})
				if err != nil {
					failed(err)
					return
				}
				reads.Add(1)
				rows.Add(int64(len(seen)))
				bad := false
				for id, c := range seen {
					v, ok := index.Load(id)
					if !ok {
						continue // created during the read
					}
					r := &rels[v.(int64)]
					if e := r.ended.Load(); e != 0 && e < begin || c > 1 && !r.touched(begin) {
						if wrong.Load() < 3 {
							t.Logf("rel %d: seen %d, ended %d, read begun %d", v.(int64), c, e, begin)
						}
						bad = true
					}
				}
				for i := int64(0); i < n && !bad; i++ {
					r := &rels[i]
					if c := r.created.Load(); c != 0 && c < begin && r.ended.Load() == 0 && !r.touched(begin) && seen[types.RelID(r.id.Load())] != 1 {
						if wrong.Load() < 3 {
							t.Logf("rel %d: created %d, seen %d times, read begun %d, last write %d..%d", i, c, seen[types.RelID(r.id.Load())], begin, r.touchStart.Load(), r.touchDone.Load())
						}
						bad = true
					}
				}
				if bad {
					wrong.Add(1)
				}
			}
		}()
	}
	time.Sleep(8 * time.Second)
	close(stop)
	wg.Wait()
	if e := first.Load(); e != nil {
		t.Fatal(*e)
	}
	t.Logf("%d reads of %d rows on average, %d relationships written, %d shard moves, %d cold opens, %d reads not equal to the store",
		reads.Load(), rows.Load()/max(reads.Load(), 1), made.Load(), moves.Load(), ts.ShardAccessStats().ColdOpens, wrong.Load())
	if wrong.Load() > 0 {
		t.Fatalf("%d of %d reads missed a relationship, returned one twice or returned a deleted one", wrong.Load(), reads.Load())
	}
}
