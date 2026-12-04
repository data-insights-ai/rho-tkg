//go:build measure

// Wall-time relation, run by hand on a quiet host (RHO_MEASURE_DIR names where the stores lie, a tmpfs folder
// keeps the disk out of the rate):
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
	slBar8      = 4.0     // eight writers reach at least this factor of one writer's rate
	slLockShare = 0.2     // at most this share of all lock wait is waited at the stores' index locks
)

// slRun writes slEdges edges with k writers through the plain doors, each writer on its own nodes, all on one day,
// beside a follower that drops the change log. Mode edge links existing nodes; mode line creates a new start node
// by key before every second edge. It returns edges per second.
func slRun(t *testing.T, mode string, k int) float64 {
	g := wmOpen(t)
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
				props := map[string]any{"tkg_valid_from": at + int64(x*k+i), "rec": "r" + strconv.Itoa(i) + "-" + strconv.Itoa(x)}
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

// slLockWait returns the lock wait the mutex profile holds, in all and at the badger stores' index locks: a sample
// counts for the index lock when a store method released a read-write lock that others waited for.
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
				if rw && strings.Contains(f.Function, "/store/badger.(*Store).") {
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

// TestMeasureWritersOnOneStore: eight plain writers on their own nodes on one store reach at least four times one
// writer's rate, and less than a fifth of their lock wait is waited at the stores' index locks.
func TestMeasureWritersOnOneStore(t *testing.T) {
	if runtime.GOMAXPROCS(0) < 8 {
		t.Skip("needs eight threads")
	}
	for _, mode := range []string{"edge", "line"} {
		t.Run(mode, func(t *testing.T) {
			slRun(t, mode, 1) // warms the process, not counted
			best := map[int]float64{}
			counts := []int{1, 2, 4, 8}
			for r := range slRounds {
				for _, k := range counts {
					rate := slRun(t, mode, k)
					load, _ := os.ReadFile("/proc/loadavg")
					t.Logf("%s round %d writers %d: %.0f edges/s (load %s)", mode, r, k, rate, strings.SplitN(string(load), " ", 2)[0])
					best[k] = max(best[k], rate)
				}
			}
			for _, k := range counts {
				t.Logf("%s writers %d: best %.0f edges/s, %.2f times one writer", mode, k, best[k], best[k]/best[1])
			}
			total0, store0 := slLockWait()
			prev := runtime.SetMutexProfileFraction(1)
			slRun(t, mode, 8)
			runtime.SetMutexProfileFraction(prev)
			total, store := slLockWait()
			total, store = total-total0, store-store0
			share := 0.0
			if total > 0 {
				share = float64(store) / float64(total)
			}
			t.Logf("%s writers 8: %.0f %% of all lock wait is at the stores' index locks", mode, 100*share)
			if best[8] < slBar8*best[1] {
				t.Errorf("%s: eight writers reach %.2f times one writer's rate, want at least %.1f", mode, best[8]/best[1], slBar8)
			}
			if share > slLockShare {
				t.Errorf("%s: %.0f %% of all lock wait is at the stores' index locks, want at most %.0f %%", mode, 100*share, 100*slLockShare)
			}
		})
	}
}
