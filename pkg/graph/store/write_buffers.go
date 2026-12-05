package store

import (
	"errors"
	"fmt"
	"sync/atomic"
)

// ErrWriteBufferAllowance refuses, before it opens, a writable shard whose
// memtables do not fit the allowance left.
var ErrWriteBufferAllowance = errors.New("graph: write buffer allowance exceeded")

// WriteBuffers is one allowance for the memtables of the writable shards of a
// process: every writable open takes the most its memtables can hold before
// it allocates the first, and gives it back at its close. The caller makes one
// and hands it to every store it opens; the streams of one store share it.
type WriteBuffers struct {
	limit int64
	held  atomic.Int64
	peak  atomic.Int64
}

// NewWriteBuffers is an allowance of limit bytes.
func NewWriteBuffers(limit int64) *WriteBuffers { return &WriteBuffers{limit: limit} }

// Take takes n bytes for what, or refuses with ErrWriteBufferAllowance and
// takes nothing. A nil allowance refuses nothing.
func (w *WriteBuffers) Take(n int64, what string) error {
	if w == nil {
		return nil
	}
	for {
		held := w.held.Load()
		if held+n > w.limit {
			return fmt.Errorf("%w: %s needs %d bytes, %d of %d are free", ErrWriteBufferAllowance, what, n, w.limit-held, w.limit)
		}
		if w.held.CompareAndSwap(held, held+n) {
			for p := w.peak.Load(); held+n > p && !w.peak.CompareAndSwap(p, held+n); p = w.peak.Load() {
			}
			return nil
		}
	}
}

// Give gives back n bytes a Take took.
func (w *WriteBuffers) Give(n int64) {
	if w != nil {
		w.held.Add(-n)
	}
}

// Limit is the allowance in bytes.
func (w *WriteBuffers) Limit() int64 { return w.limit }

// Held is the bytes taken now.
func (w *WriteBuffers) Held() int64 { return w.held.Load() }

// Peak is the most bytes taken at once.
func (w *WriteBuffers) Peak() int64 { return w.peak.Load() }
