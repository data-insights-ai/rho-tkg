//go:build measure

// Wall-time relation, run by hand on a quiet host (RHO_MEASURE_DIR names where the stores lie, RHO_MEASURE_ONE
// measures one writer only):
//
//	go test -tags measure -run TestMeasureEdgeCreateWriters -v ./pkg/graph

package graph_test

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/tiered"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

const (
	wmEdges  = 200_000 // edges per run, whatever the writer count
	wmNodes  = 500     // start and end nodes per writer
	wmRounds = 3       // rounds back to back; the best rate per writer count counts
)

var wmDay = time.Date(2026, 3, 10, 0, 0, 0, 0, time.UTC)

// wmOpen opens a tiered store on disk as a consumer's writer has it: nodes on the reference shard, edges on one day.
func wmOpen(t *testing.T) *graph.Graph {
	t.Helper()
	return wmOpenCold(t, 24*time.Hour)
}

// wmOpenCold is wmOpen with the age at which a day shard turns cold.
func wmOpenCold(t *testing.T, coldAfter time.Duration) *graph.Graph {
	t.Helper()
	dir := t.TempDir()
	if d := os.Getenv("RHO_MEASURE_DIR"); d != "" {
		dir = fmt.Sprintf("%s/wm-%d", d, time.Now().UnixNano())
	}
	clock := &atomic.Int64{}
	clock.Store(wmDay.Add(12 * time.Hour).UnixMilli())
	st, err := tiered.New(tiered.Config{
		DataDir: dir, RefLabels: []string{"P", "F"}, RefTypes: []string{"STATE"},
		ShardWindow: 24 * time.Hour, ShardWindowLocation: time.UTC,
		MintAtValidFrom: true, RelsByMint: true, AdjacencyByValidStart: true,
		Clock:     func() time.Time { return time.UnixMilli(clock.Load()) },
		ColdAfter: coldAfter, IdleTimeout: 2 * time.Second, MaxOpenColdShards: 2,
		AdjacencyIndexOnDisk: true, LabelIndexOnDisk: true, PropertyIndexOnDisk: true,
		ChangeLog: true, ChangeLogInMemory: true, DisablePlannerStats: true,
		CacheBudgetBytes: 64 << 20, NoCompression: true,
		BlockCacheSizeFor: func(tiered.BlockCacheOpen) int64 { return 0 },
		MemTableSize:      32 << 20, WarmMemTableSize: 8 << 20, NumMemtables: 2, NumCompactors: 2, TableSizeMultiplier: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	g, err := graph.New(graph.Config{Store: st, UntimedValidStart: graph.UntimedUnbounded})
	if err != nil {
		t.Fatal(err)
	}
	for _, l := range []string{"P", "F"} {
		if err := g.Constraints().CreateUnique(context.Background(), l, "key"); err != nil {
			t.Fatal(err)
		}
	}
	return g
}

func wmCPU() time.Duration {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

// wmRun writes wmEdges edges with k writers, each on its own nodes on one day: plain creates, or in transactions of
// 1,000 creates. It returns edges per second and the CPU time of the write.
func wmRun(t *testing.T, k int, tx bool) (float64, time.Duration) {
	g := wmOpen(t)
	defer func() { _ = g.Close() }()
	ctx := context.Background()
	ends := make([][2][]types.NodeID, k)
	if err := g.Tx().RunContext(ctx, func(gtx *graph.GraphTx) error {
		for i := range k {
			for j := range wmNodes {
				p, _, err := gtx.GetOrCreateByKey("P", "key", fmt.Sprintf("w%d|p%d", i, j), nil)
				if err != nil {
					return err
				}
				f, _, err := gtx.GetOrCreateByKey("F", "key", fmt.Sprintf("w%d|f%d", i, j), nil)
				if err != nil {
					return err
				}
				ends[i][0], ends[i][1] = append(ends[i][0], p.ID()), append(ends[i][1], f.ID())
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	at := wmDay.Add(time.Hour).UnixMilli()
	per := wmEdges / k
	errs := make([]error, k)
	var wg sync.WaitGroup
	cpu0, t0 := wmCPU(), time.Now()
	for i := range k {
		wg.Add(1)
		go func() {
			defer wg.Done()
			one := func(gtx *graph.GraphTx, x int) error {
				p, f := ends[i][0][x%wmNodes], ends[i][1][(x*7)%wmNodes]
				props := map[string]any{"tkg_valid_from": at + int64(x*k+i), "rec": int64(x)}
				if gtx != nil {
					_, err := gtx.AddRelationshipByID("E", p, f, props)
					return err
				}
				_, err := g.Rels().AddByID(ctx, "E", p, f, props)
				return err
			}
			for j := 0; j < per && errs[i] == nil; j += 1_000 {
				if !tx {
					for x := j; x < min(j+1_000, per) && errs[i] == nil; x++ {
						errs[i] = one(nil, x)
					}
					continue
				}
				errs[i] = g.Tx().RunContext(ctx, func(gtx *graph.GraphTx) error {
					for x := j; x < min(j+1_000, per); x++ {
						if err := one(gtx, x); err != nil {
							return err
						}
					}
					return nil
				})
			}
		}()
	}
	wg.Wait()
	wall, cpu := time.Since(t0), wmCPU()-cpu0
	for _, err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if n, err := g.Rels().CountByType("E"); err != nil || n != per*k {
		t.Fatalf("E edges %d (%v), want %d", n, err, per*k)
	}
	return float64(per*k) / wall.Seconds(), cpu
}

// TestMeasureEdgeCreateWriters prints the rate of two and four writers on their own nodes on one day against one.
func TestMeasureEdgeCreateWriters(t *testing.T) {
	for _, tx := range []bool{false, true} {
		mode := map[bool]string{false: "plain", true: "transactions"}[tx]
		t.Run(mode, func(t *testing.T) {
			wmRun(t, 1, tx) // warms the process, not counted
			best := map[int]float64{}
			cpuAt := map[int]time.Duration{}
			counts := []int{1, 2, 4}
			if os.Getenv("RHO_MEASURE_ONE") != "" {
				counts = []int{1} // one writer only, to compare two builds back to back
			}
			for r := range wmRounds {
				for _, k := range counts {
					rate, cpu := wmRun(t, k, tx)
					t.Logf("%s round %d writers %d: %.0f edges/s, CPU %.2f s", mode, r, k, rate, cpu.Seconds())
					if rate > best[k] {
						best[k], cpuAt[k] = rate, cpu
					}
				}
			}
			for _, k := range counts {
				t.Logf("%s writers %d: best %.0f edges/s (CPU %.2f s), %.2f times one writer", mode, k, best[k], cpuAt[k].Seconds(), best[k]/best[1])
			}
		})
	}
}
