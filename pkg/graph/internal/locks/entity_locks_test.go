package locks

import (
	"math"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	snowflake "github.com/bds421/rho-snowflake-2026"
	snowflakepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/snowflake"
)

// The exact-shard tests below prove which mutexes each Lock* call holds and that
// the matching Unlock* releases them. The NoDeadlock tests fail only by hanging
// (go test -timeout), and the MutualExclusion counters reliably catch a broken
// lock only under -race.

// idAtTick returns an ID whose timestamp is tick microseconds after the epoch, node and step bits zero.
func idAtTick(tick int64) snowflake.ID {
	return snowflakepkg.Layout.MinIDForTime(snowflakepkg.Layout.Epoch().Add(time.Duration(tick) * time.Microsecond))
}

// distinctShardIDs returns n IDs on n different shards, in ascending shard order.
func distinctShardIDs(n int) []snowflake.ID {
	var ids []snowflake.ID
	used := map[uint16]bool{}
	for tick := int64(1); len(ids) < n; tick++ {
		id := idAtTick(tick)
		if used[ShardIndex(id)] {
			continue
		}
		used[ShardIndex(id)] = true
		ids = append(ids, id)
	}
	slices.SortFunc(ids, func(a, b snowflake.ID) int { return int(ShardIndex(a)) - int(ShardIndex(b)) })
	return ids
}

// sameShardID returns an ID other than id on id's shard.
func sameShardID(id snowflake.ID) snowflake.ID {
	for other := id + 1; ; other++ {
		if ShardIndex(other) == ShardIndex(id) {
			return other
		}
	}
}

// differentShardIDs returns two IDs on two shards.
func differentShardIDs() (snowflake.ID, snowflake.ID) {
	ids := distinctShardIDs(2)
	return ids[0], ids[1]
}

// threeDifferentShardIDs returns three IDs on three shards.
func threeDifferentShardIDs() (snowflake.ID, snowflake.ID, snowflake.ID) {
	ids := distinctShardIDs(3)
	return ids[0], ids[1], ids[2]
}

// heldShards returns the indices of the mutexes in mus that are locked, probing
// each with TryLock (and releasing the probe at once).
func heldShards[M sync.Mutex | sync.RWMutex](mus []M) []int {
	var held []int
	for i := range mus {
		m := any(&mus[i]).(interface {
			TryLock() bool
			Unlock()
		})
		if m.TryLock() {
			m.Unlock()
			continue
		}
		held = append(held, i)
	}
	return held
}

// ─── Exact shards held ──────────────────────────────────────────────────────

// TestManagerLocksExactShards proves each Lock* door holds exactly the
// deduplicated shards of its IDs (a duplicate shard locked twice would hang
// on the non-reentrant mutex) and its Unlock* twin releases all of them.
func TestManagerLocksExactShards(t *testing.T) {
	t.Parallel()
	a, b, c := threeDifferentShardIDs()
	aSameShard := sameShardID(a)
	sa, sb, sc := int(ShardIndex(a)), int(ShardIndex(b)), int(ShardIndex(c))

	cases := []struct {
		name   string
		lock   func(*Manager)
		unlock func(*Manager)
		want   []int
	}{
		{"LockEntity", func(m *Manager) { m.LockEntity(b) }, func(m *Manager) { m.UnlockEntity(b) }, []int{sb}},
		{"LockTwo same id", func(m *Manager) { m.LockTwo(a, a) }, func(m *Manager) { m.UnlockTwo(a, a) }, []int{sa}},
		{"LockTwo same shard", func(m *Manager) { m.LockTwo(a, aSameShard) }, func(m *Manager) { m.UnlockTwo(a, aSameShard) }, []int{sa}},
		{"LockTwo descending", func(m *Manager) { m.LockTwo(c, a) }, func(m *Manager) { m.UnlockTwo(c, a) }, []int{sa, sc}},
		{"LockThree same id", func(m *Manager) { m.LockThree(a, a, a) }, func(m *Manager) { m.UnlockThree(a, a, a) }, []int{sa}},
		{"LockThree two shards", func(m *Manager) { m.LockThree(c, a, aSameShard) }, func(m *Manager) { m.UnlockThree(c, a, aSameShard) }, []int{sa, sc}},
		{"LockThree three shards", func(m *Manager) { m.LockThree(c, a, b) }, func(m *Manager) { m.UnlockThree(c, a, b) }, []int{sa, sb, sc}},
		{"LockMany empty", func(m *Manager) { m.LockMany(nil) }, func(m *Manager) { m.UnlockMany(nil) }, nil},
		{"LockMany same shard", func(m *Manager) { m.LockMany([]snowflake.ID{a, aSameShard, a}) }, func(m *Manager) { m.UnlockMany([]snowflake.ID{a, aSameShard, a}) }, []int{sa}},
		{"LockMany three shards", func(m *Manager) { m.LockMany([]snowflake.ID{c, a, b, a}) }, func(m *Manager) { m.UnlockMany([]snowflake.ID{c, a, b, a}) }, []int{sa, sb, sc}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			lm := NewManager()
			tc.lock(lm)
			if got := heldShards(lm.shards[:]); !slices.Equal(got, tc.want) {
				t.Fatalf("held after lock = %v, want %v", got, tc.want)
			}
			tc.unlock(lm)
			if got := heldShards(lm.shards[:]); len(got) != 0 {
				t.Fatalf("held after unlock = %v, want none", got)
			}
		})
	}
}

// ─── Shard index ────────────────────────────────────────────────────────────

// TestShardIndexSpreadsIDs: 1,024 IDs minted in one microsecond, one microsecond or one millisecond apart, and 1,024
// small caller-given IDs each reach at least 95 % of the stripes 1,024 random picks reach on average.
func TestShardIndexSpreadsIDs(t *testing.T) {
	t.Parallel()
	const n = 1024
	at := snowflakepkg.Layout.Epoch().Add(1000 * time.Hour)
	sets := map[string]func(i int) snowflake.ID{
		"one microsecond": func(i int) snowflake.ID { return snowflakepkg.Layout.MinIDForTime(at) + snowflake.ID(i) },
		"microseconds": func(i int) snowflake.ID {
			return snowflakepkg.Layout.MinIDForTime(at.Add(time.Duration(i) * time.Microsecond))
		},
		"milliseconds": func(i int) snowflake.ID {
			return snowflakepkg.Layout.MinIDForTime(at.Add(time.Duration(i) * time.Millisecond))
		},
		"caller-given": func(i int) snowflake.ID { return snowflake.ID(i + 1) },
	}
	want := int(0.95 * ShardCount * (1 - math.Pow(1-1.0/ShardCount, n)))
	for name, id := range sets {
		used := map[uint16]bool{}
		for i := range n {
			used[ShardIndex(id(i))] = true
		}
		if len(used) < want {
			t.Errorf("%s: %d IDs reach %d stripes, want at least %d", name, n, len(used), want)
		}
	}
}

// ─── Deadlock prevention ────────────────────────────────────────────────────

func TestEntityLockManagerNoDeadlock(t *testing.T) {
	t.Parallel()
	lm := NewManager()
	a, b := differentShardIDs()

	const iterations = 1000
	var wg sync.WaitGroup
	wg.Add(2)

	// Goroutine 1: locks (a, b)
	go func() {
		defer wg.Done()
		for range iterations {
			lm.LockTwo(a, b)
			lm.UnlockTwo(a, b)
		}
	}()

	// Goroutine 2: locks (b, a) — same shards, reversed.
	// If LockTwo doesn't normalize order, this deadlocks.
	go func() {
		defer wg.Done()
		for range iterations {
			lm.LockTwo(b, a)
			lm.UnlockTwo(b, a)
		}
	}()

	wg.Wait()
}

func TestEntityLockManagerLockThreeNoDeadlock(t *testing.T) {
	t.Parallel()
	lm := NewManager()
	a, b, c := threeDifferentShardIDs()

	const iterations = 1000
	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		for range iterations {
			lm.LockThree(a, b, c)
			lm.UnlockThree(a, b, c)
		}
	}()

	go func() {
		defer wg.Done()
		for range iterations {
			lm.LockThree(c, b, a)
			lm.UnlockThree(c, b, a)
		}
	}()

	wg.Wait()
}

// ─── Concurrent stress ─────────────────────────────────────────────────────

func TestEntityLockManagerConcurrentStress(t *testing.T) {
	t.Parallel()
	lm := NewManager()

	// Pre-build IDs for all goroutines, one tick apart so they cycle all shards.
	const goroutines = 50
	const opsPerGoroutine = 500
	allIDs := make([]snowflake.ID, goroutines*opsPerGoroutine*2)
	for i := range allIDs {
		allIDs[i] = idAtTick(int64(i))
	}

	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := range goroutines {
		go func(gid int) {
			defer wg.Done()
			base := gid * opsPerGoroutine * 2
			for i := range opsPerGoroutine {
				a := allIDs[base+i*2]
				b := allIDs[base+i*2+1]

				if i%2 == 0 {
					lm.LockEntity(a)
					lm.UnlockEntity(a)
				} else {
					lm.LockTwo(a, b)
					lm.UnlockTwo(a, b)
				}
			}
		}(g)
	}
	wg.Wait()
}

// ─── LockMany / UnlockMany ──────────────────────────────────────────────────

func TestLockMany_DeadlockFree(t *testing.T) {
	t.Parallel()
	lm := NewManager()

	// Four IDs on four shards for two overlapping sets.
	ids := []snowflake.ID{idAtTick(10), idAtTick(20), idAtTick(30), idAtTick(40)}
	setA := []snowflake.ID{ids[0], ids[1], ids[2]}
	setB := []snowflake.ID{ids[2], ids[1], ids[3]}

	const iterations = 1000
	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		for range iterations {
			lm.LockMany(setA)
			lm.UnlockMany(setA)
		}
	}()

	go func() {
		defer wg.Done()
		for range iterations {
			lm.LockMany(setB)
			lm.UnlockMany(setB)
		}
	}()

	wg.Wait()
}

func TestLockMany_MutualExclusion(t *testing.T) {
	t.Parallel()
	lm := NewManager()
	a, b := differentShardIDs()
	ids := []snowflake.ID{a, b}

	counter := 0
	const total = 10000

	var wg sync.WaitGroup
	wg.Add(2)
	for range 2 {
		go func() {
			defer wg.Done()
			for range total / 2 {
				lm.LockMany(ids)
				counter++
				lm.UnlockMany(ids)
			}
		}()
	}
	wg.Wait()

	if counter != total {
		t.Fatalf("expected %d, got %d — mutual exclusion violated", total, counter)
	}
}

// ─── Mutual exclusion correctness ───────────────────────────────────────────

func TestEntityLockManagerMutualExclusion(t *testing.T) {
	t.Parallel()
	lm := NewManager()

	id := snowflake.ID(42)
	counter := 0
	const total = 10000

	var wg sync.WaitGroup
	wg.Add(2)
	for range 2 {
		go func() {
			defer wg.Done()
			for range total / 2 {
				lm.LockEntity(id)
				counter++
				lm.UnlockEntity(id)
			}
		}()
	}
	wg.Wait()

	if counter != total {
		t.Fatalf("expected %d, got %d — mutual exclusion violated", total, counter)
	}
}

// TestManagerPairsInOppositeOrders: goroutines lock random pairs, self pairs, same-stripe pairs, triples and sets of
// IDs in both orders; each entity's counter is only touched under its lock, and the run ends within its timeout.
func TestManagerPairsInOppositeOrders(t *testing.T) {
	t.Parallel()
	lm := NewManager()
	ids := distinctShardIDs(12)
	for i := range 4 {
		ids = append(ids, sameShardID(ids[i]))
	}
	counts := make([]int, len(ids))
	const goroutines, rounds = 16, 2000
	var wg sync.WaitGroup
	for g := range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewPCG(uint64(g), 7))
			for range rounds {
				i, j, k := r.IntN(len(ids)), r.IntN(len(ids)), r.IntN(len(ids))
				switch r.IntN(4) {
				case 0:
					lm.LockTwo(ids[i], ids[j])
					counts[i]++
					if j != i {
						counts[j]++
					}
					lm.UnlockTwo(ids[j], ids[i])
				case 1:
					lm.LockTwo(ids[i], ids[i])
					counts[i]++
					lm.UnlockTwo(ids[i], ids[i])
				case 2:
					lm.LockThree(ids[k], ids[j], ids[i])
					for _, x := range uniqueInts(i, j, k) {
						counts[x]++
					}
					lm.UnlockThree(ids[i], ids[j], ids[k])
				default:
					lm.LockMany([]snowflake.ID{ids[k], ids[i], ids[j], ids[i]})
					for _, x := range uniqueInts(i, j, k) {
						counts[x]++
					}
					lm.UnlockMany([]snowflake.ID{ids[j], ids[k], ids[i]})
				}
			}
		}()
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("pairs locked in opposite orders did not finish: deadlock")
	}
	if got := heldShards(lm.shards[:]); len(got) != 0 {
		t.Fatalf("held after the run = %v, want none", got)
	}
}

func uniqueInts(xs ...int) []int {
	slices.Sort(xs)
	return slices.Compact(xs)
}
