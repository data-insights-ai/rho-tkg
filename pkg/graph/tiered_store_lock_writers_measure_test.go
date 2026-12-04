//go:build measure

// Wall-time relation, run by hand on a quiet host (RHO_MEASURE_DIR names where the stores lie, such as a tmpfs):
//
//	go test -tags measure -run TestMeasureWritersOnOneStore -v ./pkg/graph

package graph_test

import (
	"context"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

const (
	slEdges     = 200_000 // edges per run, whatever the writer count
	slRounds    = 2       // rounds back to back; the best rate per writer count counts
	slBarEdge   = 3.5     // own days, edge: eight writers reach at least this factor of one writer's rate
	slBarLine   = 2.5     // own days, line: the same bar for writers that also create nodes
	slLockShare = 0.2     // at most this share of all lock wait is waited at the stores' index locks
	slDayMillis = int64(24 * time.Hour / time.Millisecond)
)

// slRun writes slEdges edges with k plain writers on their own nodes, on one day or a day each, and returns edges
// per second; mode line creates a new start node by key before every second edge.
func slRun(t *testing.T, mode string, ownDays bool, k int) float64 {
	g := wmOpenCold(t, 40*24*time.Hour)
	defer func() { _ = g.Close() }()
	ctx := context.Background()
	for _, l := range []string{"P", "F"} {
		if err := g.Index().DeleteProperty(l, "key"); err != nil {
			t.Fatal(err)
		}
	}
	ends := make([][2][]types.NodeID, k)
	for i := range k {
		for j := range wmNodes {
			p, _, err := g.Nodes().GetOrCreateByKey(ctx, "P", "key", "w"+strconv.Itoa(i)+"|p"+strconv.Itoa(j), nil)
			if err != nil {
				t.Fatal(err)
			}
			f, _, err := g.Nodes().GetOrCreateByKey(ctx, "F", "key", "w"+strconv.Itoa(i)+"|f"+strconv.Itoa(j), nil)
			if err != nil {
				t.Fatal(err)
			}
			ends[i][0], ends[i][1] = append(ends[i][0], p.ID()), append(ends[i][1], f.ID())
		}
	}
	stop := make(chan struct{})
	var fw sync.WaitGroup
	fw.Add(1)
	go func() {
		defer fw.Done()
		for {
			if lsn, err := g.Replication().LastCommittedLSN(); err == nil && lsn > 0 {
				_ = g.Replication().DropChangesThrough(ctx, lsn)
			}
			select {
			case <-stop:
				return
			case <-time.After(100 * time.Millisecond):
			}
		}
	}()
	at := wmDay.Add(time.Hour).UnixMilli()
	per := slEdges / k
	errs := make([]error, k)
	var wg sync.WaitGroup
	t0 := time.Now()
	for i := range k {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for x := range per {
				from := ends[i][0][x%wmNodes]
				if mode == "line" && x%2 == 0 {
					n, _, err := g.Nodes().GetOrCreateByKey(ctx, "P", "key", "w"+strconv.Itoa(i)+"|n"+strconv.Itoa(x), nil)
					if err != nil {
						errs[i] = err
						return
					}
					from = n.ID()
				}
				start := at + int64(x*k+i)
				if ownDays {
					start -= int64(i) * slDayMillis
				}
				props := map[string]any{"tkg_valid_from": start, "rec": "r" + strconv.Itoa(i) + "-" + strconv.Itoa(x)}
				if _, err := g.Rels().AddByID(ctx, "E", from, ends[i][1][(x*7)%wmNodes], props); err != nil {
					errs[i] = err
					return
				}
			}
		}()
	}
	wg.Wait()
	wall := time.Since(t0)
	close(stop)
	fw.Wait()
	for _, err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if n, err := g.Rels().CountByType("E"); err != nil || n != per*k {
		t.Fatalf("E edges %d (%v), want %d", n, err, per*k)
	}
	return float64(per*k) / wall.Seconds()
}

// slLockWait returns the lock wait in the mutex profile, in all and at the stores' index locks: the samples where
// a store method or the lock's own type released a read-write lock.
func slLockWait() (total, store int64) {
	recs := make([]runtime.BlockProfileRecord, 1024)
	for {
		n, ok := runtime.MutexProfile(recs)
		if ok {
			recs = recs[:n]
			break
		}
		recs = make([]runtime.BlockProfileRecord, 2*n)
	}
	for _, r := range recs {
		total += r.Cycles
		frames := runtime.CallersFrames(r.Stack())
		rw := false
		for {
			f, more := frames.Next()
			if strings.HasPrefix(f.Function, "sync.(*RWMutex).") {
				rw = true
			} else if !strings.HasPrefix(f.Function, "sync.") && !strings.HasPrefix(f.Function, "internal/sync.") {
				if strings.Contains(f.Function, "/store/badger.(*shardMu).") || (rw && strings.Contains(f.Function, "/store/badger.(*Store).")) {
					store += r.Cycles
				}
				break
			}
			if !more {
				break
			}
		}
	}
	return total, store
}

// TestMeasureWritersOnOneStore: eight plain writers on a day each reach slBarEdge and slBarLine times one writer's
// rate, and in every shape at most a fifth of their lock wait is at the stores' index locks.
func TestMeasureWritersOnOneStore(t *testing.T) {
	if runtime.GOMAXPROCS(0) < 8 {
		t.Skip("needs eight threads")
	}
	for _, ownDays := range []bool{true, false} {
		for _, mode := range []string{"edge", "line"} {
			name := map[bool]string{true: "own days", false: "one day"}[ownDays] + " " + mode
			t.Run(name, func(t *testing.T) {
				slRun(t, mode, ownDays, 1) // warms the process, not counted
				best := map[int]float64{}
				counts := []int{1, 2, 4, 8}
				for r := range slRounds {
					for _, k := range counts {
						rate := slRun(t, mode, ownDays, k)
						load, _ := os.ReadFile("/proc/loadavg")
						t.Logf("%s round %d writers %d: %.0f edges/s (load %s)", name, r, k, rate, strings.SplitN(string(load), " ", 2)[0])
						best[k] = max(best[k], rate)
					}
				}
				for _, k := range counts {
					t.Logf("%s writers %d: best %.0f edges/s, %.2f times one writer", name, k, best[k], best[k]/best[1])
				}
				total0, store0 := slLockWait()
				prev := runtime.SetMutexProfileFraction(1)
				slRun(t, mode, ownDays, 8)
				runtime.SetMutexProfileFraction(prev)
				total, store := slLockWait()
				total, store = total-total0, store-store0
				share := 0.0
				if total > 0 {
					share = float64(store) / float64(total)
				}
				t.Logf("%s writers 8: %.0f %% of all lock wait is at the stores' index locks", name, 100*share)
				bar := map[string]float64{"edge": slBarEdge, "line": slBarLine}[mode]
				if ownDays && best[8] < bar*best[1] {
					t.Errorf("%s: eight writers reach %.2f times one writer's rate, want at least %.1f", name, best[8]/best[1], bar)
				}
				if share > slLockShare {
					t.Errorf("%s: %.0f %% of all lock wait is at the stores' index locks, want at most %.0f %%", name, 100*share, 100*slLockShare)
				}
			})
		}
	}
}
