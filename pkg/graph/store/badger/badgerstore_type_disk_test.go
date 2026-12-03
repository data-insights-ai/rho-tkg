package badger

import (
	"runtime"
	"slices"
	"testing"

	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// putTypeRels writes n relationships of type tok from a to b, IDs first..first+n-1.
func putTypeRels(t *testing.T, bs *Store, tok uint16, a, b types.NodeID, first, n int) {
	t.Helper()
	for i := range n {
		if err := bs.PutRelationship(types.NewRelationship(types.RelID(first+i), tok, a, b)); err != nil {
			t.Fatalf("put rel %d: %v", first+i, err)
		}
	}
}

// TestTypeIndexOnDiskHoldsNoEntryPerRel: a store with its indexes on disk
// holds for 4n relationships of a type at most 1.2 times the type-index
// entries it holds for n, after the writes are flushed and the type scanned.
func TestTypeIndexOnDiskHoldsNoEntryPerRel(t *testing.T) {
	const n = 2000
	entries := func(rels int) int {
		bs, err := New(Config{InMemory: true, AdjacencyIndexOnDisk: true})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer bs.Close()
		for _, id := range []types.NodeID{1, 2} {
			if err := bs.PutNode(types.NewNode(id, 1, nil)); err != nil {
				t.Fatalf("put node: %v", err)
			}
		}
		var m0, m1 runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&m0)
		putTypeRels(t, bs, 1, 1, 2, 1000, rels)
		if err := bs.Flush(); err != nil {
			t.Fatalf("flush: %v", err)
		}
		if err := bs.ForEachRelByType(1, QueryOpts{Limit: 1}, func(*types.Relationship) bool { return true }); err != nil {
			t.Fatalf("scan: %v", err)
		}
		runtime.GC()
		runtime.ReadMemStats(&m1)
		e := bs.TypeIndexEntriesForTest()
		t.Logf("%d rels: %d type-index entries; evidence: ID sets %d B, heap growth %d B", rels, e, bs.MemoryAccount().IDSets, int64(m1.HeapAlloc)-int64(m0.HeapAlloc))
		return e
	}
	small, large := entries(n), entries(4*n)
	if 10*large > 12*small {
		t.Fatalf("type-index entries grow with the relationships: %d for %d rels, %d for %d", small, n, large, 4*n)
	}
}

// TestTypeIndexOnDiskAnswersAsRAM: the type reads of a store with its indexes
// on disk equal those of the RAM index after writes, deletes, a flush, writes
// still buffered, and a reopen.
func TestTypeIndexOnDiskAnswersAsRAM(t *testing.T) {
	ramDir, diskDir := t.TempDir(), t.TempDir()
	open := func(dir string, onDisk bool) *Store {
		bs, err := New(Config{Dir: dir, AdjacencyIndexOnDisk: onDisk})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		return bs
	}
	ram, disk := open(ramDir, false), open(diskDir, true)
	for _, bs := range []*Store{ram, disk} {
		for _, id := range []types.NodeID{1, 2} {
			if err := bs.PutNode(types.NewNode(id, 1, nil)); err != nil {
				t.Fatalf("put node: %v", err)
			}
		}
		putTypeRels(t, bs, 1, 1, 2, 1000, 700)
		putTypeRels(t, bs, 2, 2, 1, 5000, 300)
		for id := 1000; id < 1700; id += 3 {
			if err := bs.DeleteRelationship(types.RelID(id)); err != nil {
				t.Fatalf("delete %d: %v", id, err)
			}
		}
		if err := bs.Flush(); err != nil {
			t.Fatalf("flush: %v", err)
		}
		putTypeRels(t, bs, 1, 1, 2, 3000, 200) // buffered
		for id := 1001; id < 1300; id += 3 {
			if err := bs.DeleteRelationship(types.RelID(id)); err != nil { // committed rows deleted in the buffer
				t.Fatalf("delete %d: %v", id, err)
			}
		}
	}
	compare := func(step string) {
		t.Helper()
		for _, tok := range []uint16{1, 2, 3} {
			want, got := typeAnswers(t, ram, tok), typeAnswers(t, disk, tok)
			if !slices.Equal(want, got) {
				t.Fatalf("%s, type %d: disk answers %v, RAM %v", step, tok, got, want)
			}
		}
		if e := disk.TypeIndexEntriesForTest(); e != 0 {
			t.Fatalf("%s: the disk store holds %d type-index entries", step, e)
		}
	}
	compare("buffered")
	if err := ram.Close(); err != nil {
		t.Fatal(err)
	}
	if err := disk.Close(); err != nil {
		t.Fatal(err)
	}
	ram, disk = open(ramDir, false), open(diskDir, true)
	defer ram.Close()
	defer disk.Close()
	compare("reopened")
}

// typeAnswers is every type read of bs for tok, flattened: the count, the
// members, the rows by type, and the streaming scan whole, after an ID and up
// to a limit.
func typeAnswers(t *testing.T, bs *Store, tok uint16) []int64 {
	t.Helper()
	n, err := bs.RelCountByType(tok)
	if err != nil {
		t.Fatal(err)
	}
	out := []int64{int64(n), -1}
	ids, err := bs.RelIDsByType(tok)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		out = append(out, int64(id))
	}
	out = append(out, -1)
	rels, err := bs.RelationshipsByType(tok, QueryOpts{})
	if err != nil {
		t.Fatal(err)
	}
	out = append(out, relIDsOf(rels)...)
	for _, opts := range []QueryOpts{{}, {After: types.EntityID(1500)}, {Limit: 300}, {After: types.EntityID(1100), Limit: 260}} {
		out = append(out, -1)
		if err := bs.ForEachRelByType(tok, opts, func(r *types.Relationship) bool {
			out = append(out, int64(r.ID()))
			return true
		}); err != nil {
			t.Fatal(err)
		}
	}
	return out
}
