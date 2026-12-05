package badger

import (
	"sync"
	"sync/atomic"
)

// shardMu is the shard's index lock; a test may observe each take through its
// hook, and each release of a take alone through released.
type shardMu struct {
	sync.RWMutex
	hook     atomic.Pointer[func(write bool)]
	released func() bool
}

// Unlock releases the lock taken alone; it panics after the release when
// released reports a broken state.
func (m *shardMu) Unlock() {
	ok := m.released == nil || m.released()
	m.RWMutex.Unlock()
	if !ok {
		panic("graph: the published index options are not the declared indexes'")
	}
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

// indexOptionsCheck, set by this package's tests before any store opens, makes
// every store panic when it gives up its index lock with published index
// options that are not those of its declared indexes.
var indexOptionsCheck bool

// checkIndexOptionsAtUnlock installs indexOptionsCheck on a new store.
func (bs *Store) checkIndexOptionsAtUnlock() {
	if indexOptionsCheck {
		bs.idxMu.released = bs.indexOptionsPublishedLocked
	}
}
