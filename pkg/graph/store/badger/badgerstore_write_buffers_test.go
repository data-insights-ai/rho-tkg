package badger

import (
	"errors"
	"testing"

	"github.com/dgraph-io/badger/v4/skl"

	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
)

// WriteBufferBytes counts the arena badger allocates for a memtable (its
// size, one largest batch and that batch's skiplist nodes, from the opened
// database's own limits), once for the memtable written and once for each
// kept while it is flushed.
func TestWriteBufferBytesIsTheArenaBadgerAllocates(t *testing.T) {
	for _, cfg := range []Config{
		{InMemory: true, MemTableSize: 8 << 20, NumMemtables: 1},
		{InMemory: true, MemTableSize: 2 << 20, ValueThreshold: 256 << 10, NumMemtables: 2},
	} {
		bs, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		arena := bs.db.Opts().MemTableSize + bs.db.MaxBatchSize() + bs.db.MaxBatchCount()*int64(skl.MaxNodeSize)
		if err := bs.Close(); err != nil {
			t.Fatal(err)
		}
		if got, want := WriteBufferBytes(cfg), arena*int64(cfg.NumMemtables+1); got != want {
			t.Errorf("WriteBufferBytes with a memtable of %d and %d kept = %d, badger's arenas are %d", cfg.MemTableSize, cfg.NumMemtables, got, want)
		}
	}
	if ro := WriteBufferBytes(Config{InMemory: true, MemTableSize: 64 << 20, ReadOnly: true}); ro != 0 {
		t.Errorf("a read-only open counts %d bytes, want none", ro)
	}
}

// A writable open takes its memtables from the allowance before badger
// allocates them: an open that does not fit is refused by name and takes
// nothing, and a close gives back what its open took.
func TestWriteBuffersAreTakenBeforeTheOpenAndGivenBackAtClose(t *testing.T) {
	cfg := Config{InMemory: true, MemTableSize: 8 << 20, NumMemtables: 1}
	need := WriteBufferBytes(cfg)
	cfg.WriteBuffers = storecontract.NewWriteBuffers(need + need/2)
	first, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if held := cfg.WriteBuffers.Held(); held != need {
		t.Fatalf("one open holds %d bytes, want %d", held, need)
	}
	if _, err := New(cfg); !errors.Is(err, storecontract.ErrWriteBufferAllowance) {
		t.Fatalf("a second open beyond the allowance: %v, want ErrWriteBufferAllowance", err)
	}
	if held := cfg.WriteBuffers.Held(); held != need {
		t.Fatalf("after the refusal %d bytes are held, want %d", held, need)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if held, peak := cfg.WriteBuffers.Held(), cfg.WriteBuffers.Peak(); held != 0 || peak != need {
		t.Fatalf("after the close %d bytes are held and the peak was %d, want 0 and %d", held, peak, need)
	}
	// An open that fails after the take gives it back.
	bad := cfg
	bad.GCDiscardRatio = 2
	if _, err := New(bad); err == nil {
		t.Fatal("an open with a bad config succeeded")
	}
	if held := cfg.WriteBuffers.Held(); held != 0 {
		t.Fatalf("a failed open left %d bytes held", held)
	}
}
