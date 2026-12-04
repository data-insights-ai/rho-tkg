package badger

import (
	"sync"
	"sync/atomic"
)

// shardMu is the shard's index lock; a test may observe each take through its hook.
type shardMu struct {
	sync.RWMutex
	hook atomic.Pointer[func(write bool)]
}

// Lock takes the shard's index lock alone.
func (m *shardMu) Lock() {
	m.RWMutex.Lock()
	if h := m.hook.Load(); h != nil {
		(*h)(true)
	}
}

// RLock takes the shard's index lock shared.
func (m *shardMu) RLock() {
	m.RWMutex.RLock()
	if h := m.hook.Load(); h != nil {
		(*h)(false)
	}
}

// SetShardLockHookForTest makes every take of the store's index lock call fn,
// write true for a take alone, and returns a restore func. Not for production use.
func (bs *Store) SetShardLockHookForTest(fn func(write bool)) (restore func()) {
	if fn == nil {
		prev := bs.idxMu.hook.Swap(nil)
		return func() { bs.idxMu.hook.Store(prev) }
	}
	prev := bs.idxMu.hook.Swap(&fn)
	return func() { bs.idxMu.hook.Store(prev) }
}
