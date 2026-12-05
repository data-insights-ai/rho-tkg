package index

import (
	"math"
	"math/rand/v2"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/data-insights-ai/rho-tkg/v4/internal/testtier"
)

// chunkedIDs is the set as sorted int64 chunks, the reference for heap and cost.
type chunkedIDs struct{ s sortedChunks[int64] }

func (c *chunkedIDs) has(id int64) bool { return c.s.has(id) }
func (c *chunkedIDs) add(id int64) bool { return c.s.put(id) }

// clockMinted returns n IDs as core's idMinter mints under a clock: rate a second, 48-bit microseconds, a 5-bit
// slot, a 10-bit step.
func clockMinted(n int, rate float64, rng *rand.Rand) []int64 {
	out := make([]int64, 0, n)
	t, last, step := float64(1e12), int64(-1), int64(0)
	for range n {
		t += rng.ExpFloat64() * 1e6 / rate
		now := int64(t)
		if now > last {
			step = 0
		} else {
			now, step = last, (step+1)&1023
			if step == 0 {
				now++
			}
		}
		last = now
		out = append(out, now<<15|2<<10|step)
	}
	return out
}

// validMinted returns n IDs as the tiered store mints at valid time: instants meanMs apart, up to jitterMs late,
// one inside the minted range taking the range's next counter.
func validMinted(n int, meanMs, jitterMs float64, rng *rand.Rand) []int64 {
	out := make([]int64, 0, n)
	t, used, lo, hi := float64(1e9), false, int64(0), int64(0)
	for range n {
		t += rng.ExpFloat64() * meanMs
		c := int64(t+rng.Float64()*jitterMs) * 1000 << 10
		if used && c >= lo && c <= hi {
			c = hi + 1
		}
		if !used {
			lo, hi, used = c, c, true
		}
		lo, hi = min(lo, c), max(hi, c)
		out = append(out, (c>>10)<<15|31<<10|c&1023)
	}
	return out
}

// mintedShapes are a consumer's ID streams: relationships at valid time, in order and late, and nodes at the
// clock.
var mintedShapes = []struct {
	name string
	ids  func(n int, rng *rand.Rand) []int64
}{
	{"relationships at valid time, 3 ms apart", func(n int, rng *rand.Rand) []int64 { return validMinted(n, 3, 0, rng) }},
	{"relationships at valid time, 1 ms apart, 50 ms late", func(n int, rng *rand.Rand) []int64 { return validMinted(n, 1, 50, rng) }},
	{"nodes at the clock, 100,000 a second", func(n int, rng *rand.Rand) []int64 { return clockMinted(n, 1e5, rng) }},
}

// TestIDSetHeapPerMintedID: minted IDs take at most 3.5 B of heap each (gaps 1.2 to 2.5 B, a block 32 B, a
// margin) and half the chunks', at N and 4N, and 4N at most a tenth above N; not parallel: it reads the heap.
func TestIDSetHeapPerMintedID(t *testing.T) {
	testtier.Slow(t)
	const n = 250_000
	for _, shape := range mintedShapes {
		var perID [2]float64
		for k, size := range []int{n, 4 * n} {
			ids := shape.ids(size, rand.New(rand.NewPCG(3, uint64(size)))) // #nosec G115 -- a positive size
			before := heapAfterGC()
			var s IDSet
			for _, id := range ids {
				s.Add(id)
			}
			setBytes := heapAfterGC() - before
			runtime.KeepAlive(&s)
			before = heapAfterGC()
			var c chunkedIDs
			for _, id := range ids {
				c.add(id)
			}
			chunkBytes := heapAfterGC() - before
			runtime.KeepAlive(&c)
			runtime.KeepAlive(ids)
			perID[k] = float64(setBytes) / float64(s.Len())
			chunkPerID := float64(chunkBytes) / float64(s.Len())
			t.Logf("%-52s %8d IDs: %.2f B an ID, chunks %.2f B an ID", shape.name, s.Len(), perID[k], chunkPerID)
			if perID[k] > 3.5 || perID[k] > chunkPerID/2 {
				t.Errorf("%s, %d IDs: %.2f B an ID, want at most 3.5 and at most half of the chunks' %.2f", shape.name, size, perID[k], chunkPerID)
			}
		}
		if perID[1] > 1.1*perID[0] {
			t.Errorf("%s: %.2f B an ID at 4N against %.2f at N", shape.name, perID[1], perID[0])
		}
	}
}

// TestIDSetMatchesSortedSlice: random adds, removes, probes, walks, clones and image round trips, the int64
// range's ends included, emptied and refilled, answer as a sorted slice does.
func TestIDSetMatchesSortedSlice(t *testing.T) {
	t.Parallel()
	for seed := uint64(1); seed <= 4; seed++ {
		t.Logf("seed %d", seed)
		rng := rand.New(rand.NewPCG(seed, 99))
		var s IDSet
		var ref []int64
		var clone IDSet
		var cloneRef []int64
		near := func() int64 {
			if len(ref) == 0 {
				return rng.Int64()
			}
			return ref[rng.IntN(len(ref))] + rng.Int64N(7) - 3
		}
		check := func(step int, what string) {
			t.Helper()
			if s.Len() != len(ref) {
				t.Fatalf("seed %d step %d %s: Len %d, want %d", seed, step, what, s.Len(), len(ref))
			}
			if got := collect(&s); !slices.Equal(got, ref) {
				t.Fatalf("seed %d step %d %s: Ascend gives %d IDs, want %d, or out of order", seed, step, what, len(got), len(ref))
			}
		}
		next := int64(1) << 50
		for step := range 20_000 {
			var id int64
			op := rng.IntN(20)
			switch {
			case op < 6:
				next += []int64{1, 3, 1 << 15, 3 << 18, 1 << 40}[rng.IntN(5)]
				id = next
			case op < 9:
				id = near()
			case op == 9:
				id = []int64{math.MinInt64, math.MinInt64 + 1, math.MaxInt64, math.MaxInt64 - 1, 0, -1, 1}[rng.IntN(7)]
			case op == 10:
				id = rng.Int64() - rng.Int64()
			}
			if op <= 10 {
				pos, had := slices.BinarySearch(ref, id)
				if got := s.Add(id); got == had {
					t.Fatalf("seed %d step %d: Add(%d) = %v, had %v", seed, step, id, got, had)
				}
				if !had {
					ref = slices.Insert(ref, pos, id)
				}
				continue
			}
			switch op {
			case 11, 12, 13:
				id = near()
				if rng.IntN(3) == 0 {
					id = rng.Int64() - rng.Int64()
				}
				pos, had := slices.BinarySearch(ref, id)
				if got := s.Remove(id); got != had {
					t.Fatalf("seed %d step %d: Remove(%d) = %v, had %v", seed, step, id, got, had)
				}
				if had {
					ref = slices.Delete(ref, pos, pos+1)
				}
			case 14, 15:
				for range 8 {
					id = near()
					_, had := slices.BinarySearch(ref, id)
					if s.Has(id) != had {
						t.Fatalf("seed %d step %d: Has(%d) = %v, want %v", seed, step, id, !had, had)
					}
				}
			case 16:
				stop := rng.IntN(len(ref) + 2)
				var got []int64
				for id := range s.All() {
					if len(got) == stop {
						break
					}
					got = append(got, id)
				}
				if !slices.Equal(got, ref[:min(stop, len(ref))]) {
					t.Fatalf("seed %d step %d: All stopped at %d gives %d IDs", seed, step, stop, len(got))
				}
			case 17:
				clone, cloneRef = s.Clone(), slices.Clone(ref)
			case 18:
				if rng.IntN(150) == 0 { // empty the set, then it refills
					for _, id := range slices.Clone(ref) {
						if !s.Remove(id) {
							t.Fatalf("seed %d step %d: Remove(%d) of a member = false", seed, step, id)
						}
					}
					ref = ref[:0]
				}
				check(step, "after emptying")
			case 19:
				if len(ref) > 0 && ref[0] > 0 { // the image holds positive IDs
					enc, used, err := NewIDSetEncoded(encodeIDs(ref), len(ref))
					if err != nil || used != len(encodeIDs(ref)) {
						t.Fatalf("seed %d step %d: image round trip: %v", seed, step, err)
					}
					s.Replace(&enc)
				}
				built := NewIDSetFrom(ref)
				if got := collect(&built); !slices.Equal(got, ref) {
					t.Fatalf("seed %d step %d: NewIDSetFrom gives %d IDs, want %d", seed, step, len(got), len(ref))
				}
			}
			if step%97 == 0 {
				check(step, "")
			}
		}
		check(-1, "at the end")
		if got := collect(&clone); !slices.Equal(got, cloneRef) {
			t.Fatalf("seed %d: clone gives %d IDs, want %d as when taken", seed, len(got), len(cloneRef))
		}
	}
}

// TestIDSetCostWithinFactorOfChunks: Has then Add of minted IDs, in mint and in random order, costs at most 3
// times the int64 chunks', timed back to back, the best of five rounds.
func TestIDSetCostWithinFactorOfChunks(t *testing.T) {
	testtier.Slow(t)
	if raceEnabled {
		t.Skip("timing guard: the race detector scales byte decoding and int64 searches unevenly")
	}
	const n = 500_000
	minted := validMinted(n, 1, 50, rand.New(rand.NewPCG(5, 6)))
	shuffled := slices.Clone(minted)
	rand.New(rand.NewPCG(7, 8)).Shuffle(n, func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
	for _, order := range []struct {
		name string
		ids  []int64
	}{{"mint order", minted}, {"random order", shuffled}} {
		best := [2]time.Duration{time.Hour, time.Hour}
		for range 5 {
			start := time.Now()
			var s IDSet
			for _, id := range order.ids {
				if !s.Has(id) {
					s.Add(id)
				}
			}
			best[0] = min(best[0], time.Since(start))
			start = time.Now()
			var c chunkedIDs
			for _, id := range order.ids {
				if !c.has(id) {
					c.add(id)
				}
			}
			best[1] = min(best[1], time.Since(start))
		}
		t.Logf("%s, %d IDs: set %v, chunks %v (%.2f)", order.name, n, best[0], best[1], float64(best[0])/float64(best[1]))
		if best[0] > 3*best[1] {
			t.Errorf("%s: set %v against chunks %v: more than 3 times", order.name, best[0], best[1])
		}
	}
}
