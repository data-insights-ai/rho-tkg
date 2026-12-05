package badger

import (
	"sync"
	"testing"

	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// TestSharedCreates_WritersBesideReadersAndFlushes: with every index on disk, eight writers create nodes and edges
// on one store holding its index lock shared, beside readers and flushes; every row reads back, the counts match,
// and no create took the lock alone.
func TestSharedCreates_WritersBesideReadersAndFlushes(t *testing.T) {
	bs, err := New(Config{InMemory: true, MaxPendingWrites: 500, LabelIndexOnDisk: true, AdjacencyIndexOnDisk: true,
		PropertyIndexOnDisk: true, DisablePlannerStats: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bs.Close() })
	const writers, per = 8, 400
	var wg sync.WaitGroup
	errs := make(chan error, writers+2)
	stop := make(chan struct{})
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range per {
				id := int64(w*per + i + 1)
				if err := bs.PutNode(types.NewNode(types.NodeID(id), 1, nil)); err != nil {
					errs <- err
					return
				}
				if i == 0 {
					continue
				}
				r := types.NewRelationship(types.RelID(id), 2, types.NodeID(id-1), types.NodeID(id))
				if err := bs.PutRelationship(r); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	var side sync.WaitGroup
	side.Add(2)
	go func() { // a reader over the live IDs and the hashes of the nodes it finds
		defer side.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			_ = bs.ForEachNodeID(func(id types.NodeID) bool {
				if _, err := bs.NodeIntegrityHash(id); err != nil {
					errs <- err
					return false
				}
				return true
			})
		}
	}()
	go func() { // the owner's flushes
		defer side.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if err := bs.Flush(); err != nil {
				errs <- err
				return
			}
		}
	}()
	wg.Wait()
	close(stop)
	side.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if err := bs.Flush(); err != nil {
		t.Fatal(err)
	}
	for id := int64(1); id <= writers*per; id++ {
		if n, err := bs.GetNode(types.NodeID(id)); err != nil || n == nil {
			t.Fatalf("node %d: %v", id, err)
		}
		if id%per == 1 {
			continue
		}
		if r, err := bs.GetRelationship(types.RelID(id)); err != nil || r == nil {
			t.Fatalf("edge %d: %v", id, err)
		}
	}
	if n, _ := bs.NodeCount(); n != writers*per {
		t.Fatalf("node count %d, want %d", n, writers*per)
	}
	if shared, alone := bs.CreatesByLock(); alone != 0 || shared == 0 {
		t.Fatalf("creates: %d shared, %d alone; want all shared", shared, alone)
	}
}
