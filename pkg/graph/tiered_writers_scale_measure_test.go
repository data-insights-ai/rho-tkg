//go:build measure

// Wall-time relation, run by hand on a quiet host:
//
//	go test -tags measure -run TestMeasureWritersOnOwnDays -v ./pkg/graph

package graph_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	graphpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/tiered"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

const (
	wsEdges     = 160_000 // edges per run, whatever the writer count
	wsNodes     = 500     // Process and File nodes per writer
	wsRounds    = 3       // rounds back to back; the best rate per writer count counts
	wsBar8      = 1.4     // eight writers reach at least this factor of one writer's rate (a quiet host: 1.7 to 1.8, 1.0 to 1.1 before)
	wsDayMillis = int64(24 * time.Hour / time.Millisecond)
)

var wsDay0 = time.Date(2026, 3, 10, 0, 0, 0, 0, time.UTC)

// wsOpen opens a tiered store with the change log on, day shards and reference nodes, as a consumer's writer has it.
func wsOpen(t *testing.T, writers int) *graphpkg.Graph {
	t.Helper()
	now := wsDay0.Add(time.Duration(writers-1)*24*time.Hour + 12*time.Hour)
	ts, err := tiered.New(tiered.Config{
		DataDir: t.TempDir(), RefLabels: []string{"Process", "File"}, ShardWindow: 24 * time.Hour,
		ShardWindowLocation: time.UTC, MintAtValidFrom: true, RelsByMint: true, AdjacencyByValidStart: true,
		Clock: func() time.Time { return now }, ColdAfter: 30 * 24 * time.Hour,
		AdjacencyIndexOnDisk: true, LabelIndexOnDisk: true, PropertyIndexOnDisk: true, ChangeLog: true,
		DisablePlannerStats: true, CacheBudgetBytes: 64 << 20, NoCompression: true,
		MemTableSize: 32 << 20, WarmMemTableSize: 8 << 20, NumMemtables: 2, NumCompactors: 2, TableSizeMultiplier: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	g, err := graphpkg.New(graphpkg.Config{Store: ts, UntimedValidStart: graphpkg.UntimedUnbounded})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, l := range []string{"Process", "File"} {
		if err := g.Constraints().CreateUnique(ctx, l, "key"); err != nil {
			t.Fatal(err)
		}
	}
	return g
}

// wsRun writes wsEdges edges with the given writer count beside a change-log follower and returns edges per second.
// Own day: each writer links its own nodes on its own day. Lane: each writer gets or creates both ends by key, one
// end in ten new, then links them on its own day.
func wsRun(t *testing.T, writers int, lane bool) float64 {
	g := wsOpen(t, writers)
	defer func() { _ = g.Close() }()
	ctx := context.Background()
	ends := make([][2][]types.NodeID, writers)
	if !lane {
		for i := range writers {
			err := g.Tx().RunContext(ctx, func(tx *graphpkg.GraphTx) error {
				for j := range wsNodes {
					p, _, err := tx.GetOrCreateByKey("Process", "key", fmt.Sprintf("w%d|p%d", i, j), nil)
					if err != nil {
						return err
					}
					f, _, err := tx.GetOrCreateByKey("File", "key", fmt.Sprintf("w%d|f%d", i, j), nil)
					if err != nil {
						return err
					}
					ends[i][0], ends[i][1] = append(ends[i][0], p.ID()), append(ends[i][1], f.ID())
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	var stop atomic.Bool
	var after uint64
	gapless := true
	var fwg sync.WaitGroup
	pull := func() {
		err := g.Replication().ForEachChange(after, func(r store.ChangeRecord) bool {
			if after > 0 && r.LSN != after+1 {
				gapless = false
			}
			after = r.LSN
			return true
		})
		if err != nil {
			t.Error(err)
		}
	}
	fwg.Add(1)
	go func() {
		defer fwg.Done()
		for !stop.Load() {
			pull()
			time.Sleep(100 * time.Millisecond)
		}
	}()
	per := wsEdges / writers
	errs := make([]error, writers)
	start := time.Now()
	var wg sync.WaitGroup
	for i := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			at := wsDay0.Add(time.Hour).UnixMilli() + int64(i)*wsDayMillis
			for x := range per {
				props := map[string]any{"tkg_valid_from": at + int64(x), "rec": int64(x)}
				var p, f types.NodeID
				if lane {
					pk, fk := fmt.Sprintf("w%d|p%d", i, x%wsNodes), fmt.Sprintf("w%d|f%d", i, (x*7)%wsNodes)
					if x%10 == 0 {
						pk = fmt.Sprintf("w%d|n%d", i, x)
					}
					pn, _, err := g.Nodes().GetOrCreateByKey(ctx, "Process", "key", pk, nil)
					if err != nil {
						errs[i] = err
						return
					}
					fn, _, err := g.Nodes().GetOrCreateByKey(ctx, "File", "key", fk, nil)
					if err != nil {
						errs[i] = err
						return
					}
					p, f = pn.ID(), fn.ID()
				} else {
					p, f = ends[i][0][x%wsNodes], ends[i][1][(x*7)%wsNodes]
				}
				if _, err := g.Rels().AddByID(ctx, "FILE", p, f, props); err != nil {
					errs[i] = err
					return
				}
			}
		}()
	}
	wg.Wait()
	took := time.Since(start)
	stop.Store(true)
	fwg.Wait()
	pull()
	for _, err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	last, err := g.Replication().LastCommittedLSN()
	if err != nil {
		t.Fatal(err)
	}
	if n, err := g.Rels().CountByType("FILE"); err != nil || n != per*writers || !gapless || after != last {
		t.Fatalf("writers %d: FILE edges %d (want %d), err %v; follower at LSN %d of %d, gapless %v", writers, n, per*writers, err, after, last, gapless)
	}
	return float64(per*writers) / took.Seconds()
}

// TestMeasureWritersOnOwnDays: writers on their own day shards add up their rates instead of meeting on shared locks.
// A subtest filter such as -run 'TestMeasureWritersOnOwnDays/own_day/writers_1($|#)' measures one writer count alone.
func TestMeasureWritersOnOwnDays(t *testing.T) {
	for _, lane := range []bool{false, true} {
		mode := map[bool]string{false: "own day", true: "lane"}[lane]
		t.Run(mode, func(t *testing.T) {
			best := map[int]float64{}
			counts := []int{1, 4, 8, 16}
			for r := range wsRounds {
				for _, w := range counts {
					t.Run(fmt.Sprintf("writers %d", w), func(t *testing.T) {
						rate := wsRun(t, w, lane)
						t.Logf("round %d writers %2d: %.0f edges/s", r, w, rate)
						best[w] = max(best[w], rate)
					})
				}
			}
			for _, w := range counts {
				if best[w] > 0 {
					t.Logf("writers %2d: best %.0f edges/s, %.2f times one writer", w, best[w], best[w]/best[1])
				}
			}
			if !lane && best[1] > 0 && best[8] > 0 && best[8] < wsBar8*best[1] {
				t.Errorf("eight writers reach %.2f times one writer's rate, want at least %.1f", best[8]/best[1], wsBar8)
			}
		})
	}
}
