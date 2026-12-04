package locks

import (
	"slices"
	"sync"

	snowflake "github.com/bds421/rho-snowflake-2026"
)

// shardBits is the number of ID hash bits that pick a stripe.
const shardBits = 16

// ShardCount is the number of mutex stripes held by Manager, 1.5 MB of read-write mutexes.
const ShardCount = 1 << shardBits

// Manager serializes the writes of one entity on a mutex stripe picked by a hash of its node or relationship ID.
type Manager struct {
	shards [ShardCount]sync.RWMutex
}

// RLockTwo takes two entities' stripes shared, in ascending order: a write
// that must keep them alive but changes neither.
func (lm *Manager) RLockTwo(a, b snowflake.ID) {
	sa, sb := ShardIndex(a), ShardIndex(b)
	if sa == sb {
		lm.shards[sa].RLock()
		return
	}
	if sa > sb {
		sa, sb = sb, sa
	}
	lm.shards[sa].RLock()
	lm.shards[sb].RLock()
}

// RUnlockTwo releases what RLockTwo took.
func (lm *Manager) RUnlockTwo(a, b snowflake.ID) {
	sa, sb := ShardIndex(a), ShardIndex(b)
	if sa == sb {
		lm.shards[sa].RUnlock()
		return
	}
	lm.shards[sa].RUnlock()
	lm.shards[sb].RUnlock()
}

// NewManager creates a new entity lock manager.
func NewManager() *Manager {
	return &Manager{}
}

// ShardIndex is the top bits of a 64-bit finalizer mix of the ID, in which every ID bit moves every output bit.
func ShardIndex(id snowflake.ID) uint16 {
	h := uint64(id)
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	h *= 0xc4ceb9fe1a85ec53
	h ^= h >> 33
	return uint16(h >> (64 - shardBits)) // #nosec G115 -- shardBits is at most 16
}

// LockEntity acquires the lock for a single entity.
func (lm *Manager) LockEntity(id snowflake.ID) {
	lm.shards[ShardIndex(id)].Lock()
}

// UnlockEntity releases the lock for a single entity.
func (lm *Manager) UnlockEntity(id snowflake.ID) {
	lm.shards[ShardIndex(id)].Unlock()
}

// LockTwo acquires locks for two entities in ascending shard order (deadlock-free).
// If both IDs hash to the same shard, only one lock is acquired.
func (lm *Manager) LockTwo(a, b snowflake.ID) {
	sa, sb := ShardIndex(a), ShardIndex(b)
	if sa == sb {
		lm.shards[sa].Lock()
		return
	}
	if sa > sb {
		sa, sb = sb, sa
	}
	lm.shards[sa].Lock()
	lm.shards[sb].Lock()
}

// UnlockTwo releases locks for two entities.
// If both IDs hash to the same shard, only one lock is released.
func (lm *Manager) UnlockTwo(a, b snowflake.ID) {
	sa, sb := ShardIndex(a), ShardIndex(b)
	if sa == sb {
		lm.shards[sa].Unlock()
		return
	}
	// Unlock order doesn't matter for correctness, but unlock in reverse
	// acquisition order by convention.
	if sa > sb {
		sa, sb = sb, sa
	}
	lm.shards[sb].Unlock()
	lm.shards[sa].Unlock()
}

// LockThree acquires locks for three entities in ascending shard order
// (deadlock-free). Duplicate shard indices are locked only once.
func (lm *Manager) LockThree(a, b, c snowflake.ID) {
	shards, n := uniqueSortedThreeShards(a, b, c)
	for i := 0; i < n; i++ {
		lm.shards[shards[i]].Lock()
	}
}

// UnlockThree releases locks for three entities in reverse shard order.
func (lm *Manager) UnlockThree(a, b, c snowflake.ID) {
	shards, n := uniqueSortedThreeShards(a, b, c)
	for i := n - 1; i >= 0; i-- {
		lm.shards[shards[i]].Unlock()
	}
}

func uniqueSortedThreeShards(a, b, c snowflake.ID) ([3]uint16, int) {
	shards := [3]uint16{ShardIndex(a)}
	n := 1
	insertUniqueShard := func(s uint16) {
		for i := 0; i < n; i++ {
			if shards[i] == s {
				return
			}
		}
		j := n
		for j > 0 && shards[j-1] > s {
			shards[j] = shards[j-1]
			j--
		}
		shards[j] = s
		n++
	}
	insertUniqueShard(ShardIndex(b))
	insertUniqueShard(ShardIndex(c))
	return shards, n
}

// LockMany acquires locks for multiple entities in ascending shard order (deadlock-free).
// Deduplicates shard indices so each shard is locked at most once.
func (lm *Manager) LockMany(ids []snowflake.ID) {
	shards := lm.uniqueSortedShards(ids)
	for _, s := range shards {
		lm.shards[s].Lock()
	}
}

// UnlockMany releases locks for multiple entities in reverse shard order.
func (lm *Manager) UnlockMany(ids []snowflake.ID) {
	shards := lm.uniqueSortedShards(ids)
	for i := len(shards) - 1; i >= 0; i-- {
		lm.shards[shards[i]].Unlock()
	}
}

// uniqueSortedShards returns the deduplicated, ascending-sorted shard indices for ids.
func (lm *Manager) uniqueSortedShards(ids []snowflake.ID) []uint16 {
	shards := make([]uint16, len(ids))
	for i, id := range ids {
		shards[i] = ShardIndex(id)
	}
	slices.Sort(shards)
	return slices.Compact(shards)
}
