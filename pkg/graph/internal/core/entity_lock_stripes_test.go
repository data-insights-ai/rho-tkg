package core

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/memory"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/tiered"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// TestEdgeCreatesRacingEndDeletesLeaveNoOrphan: writers create edges on shared nodes, on their own nodes and from a
// node to itself while deleters remove ends; afterwards no live edge has a deleted end and every edge a writer got
// back is either live or gone with one of its ends.
func TestEdgeCreatesRacingEndDeletesLeaveNoOrphan(t *testing.T) {
	t.Parallel()
	stores := map[string]func(t *testing.T) storepkg.MandatoryStore{
		"memory": func(*testing.T) storepkg.MandatoryStore { return memory.New() },
		"tiered": func(t *testing.T) storepkg.MandatoryStore {
			ts, err := tiered.New(tiered.Config{InMemory: true, RefLabels: []string{"Ref"}, ShardWindow: 7 * 24 * time.Hour})
			if err != nil {
				t.Fatal(err)
			}
			return ts
		},
	}
	for name, open := range stores {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			for seed := range uint64(12) {
				edgeDeleteRound(t, open(t), seed)
			}
		})
	}
}

func edgeDeleteRound(t *testing.T, st storepkg.MandatoryStore, seed uint64) {
	t.Helper()
	const writers, shared, own, perWriter = 4, 6, 3, 40
	g, err := New(Config{Store: st, AllowReset: true})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	ctx := context.Background()
	add := func(label string) types.NodeID {
		n, err := g.Nodes.Add(ctx, []string{label}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return n.ID()
	}
	var sharedIDs []types.NodeID
	for range shared {
		sharedIDs = append(sharedIDs, add("Ref"))
	}
	ownIDs := make([][]types.NodeID, writers)
	for w := range writers {
		for range own {
			ownIDs[w] = append(ownIDs[w], add("Event"))
		}
	}
	// Deleters remove half the shared nodes and one own node of each writer, in an order set by the seed.
	r := rand.New(rand.NewPCG(seed, 1))
	var doomed []types.NodeID
	for i, id := range sharedIDs {
		if i%2 == 0 {
			doomed = append(doomed, id)
		}
	}
	for w := range writers {
		doomed = append(doomed, ownIDs[w][0])
	}
	r.Shuffle(len(doomed), func(i, j int) { doomed[i], doomed[j] = doomed[j], doomed[i] })

	type made struct {
		id         types.RelID
		start, end types.NodeID
	}
	var mu sync.Mutex
	var got []made
	var wg sync.WaitGroup
	for w := range writers {
		wr := rand.New(rand.NewPCG(seed, uint64(w)+2))
		wg.Add(1)
		go func() {
			defer wg.Done()
			pick := func() types.NodeID {
				if wr.IntN(2) == 0 {
					return sharedIDs[wr.IntN(shared)]
				}
				return ownIDs[w][wr.IntN(own)]
			}
			for i := range perWriter {
				a, b := pick(), pick()
				if i%5 == 0 {
					b = a
				}
				rel, err := g.Rels.AddByID(ctx, "LINK", a, b, nil)
				if err == nil {
					mu.Lock()
					got = append(got, made{rel.ID(), a, b})
					mu.Unlock()
				}
			}
		}()
	}
	for d := range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := d; i < len(doomed); i += 2 {
				if err := g.Nodes.Delete(ctx, doomed[i]); err != nil {
					t.Errorf("seed %d: delete %v: %v", seed, doomed[i], err)
				}
			}
		}()
	}
	wg.Wait()

	gone := map[types.NodeID]bool{}
	for _, id := range doomed {
		gone[id] = true
	}
	err = g.Rels.ForEach(storepkg.QueryOpts{}, func(rel *types.Relationship) bool {
		if gone[rel.StartNodeID()] || gone[rel.EndNodeID()] {
			t.Errorf("seed %d: live edge %v from %v to %v has a deleted end", seed, rel.ID(), rel.StartNodeID(), rel.EndNodeID())
		}
		return true
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range got {
		_, err := g.Rels.Get(ctx, m.id)
		switch {
		case err == nil && (gone[m.start] || gone[m.end]):
			t.Errorf("seed %d: edge %v survived the delete of an end", seed, m.id)
		case errors.Is(err, storepkg.ErrRelNotFound) && !gone[m.start] && !gone[m.end]:
			t.Errorf("seed %d: edge %v between live nodes is gone", seed, m.id)
		case err != nil && !errors.Is(err, storepkg.ErrRelNotFound):
			t.Fatalf("seed %d: get edge %v: %v", seed, m.id, err)
		}
	}
}

// TestRelTypeCacheUnderConcurrentCreatesAndRollback: edges of known types keep their type while new types are
// interned and a transaction that interned a type rolls back; a create of a known type waits for no exclusive lock.
func TestRelTypeCacheUnderConcurrentCreatesAndRollback(t *testing.T) {
	t.Parallel()
	g := newTestGraph(t)
	ctx := context.Background()
	a, err := g.Nodes.Add(ctx, []string{"N"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	b, err := g.Nodes.Add(ctx, []string{"N"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	known := []string{"K0", "K1", "K2", "K3"}
	for _, typ := range known {
		if _, err := g.Rels.AddByID(ctx, typ, a.ID(), b.ID(), nil); err != nil {
			t.Fatal(err)
		}
	}

	// A reader holding the cache shared does not stop a create of a known type.
	g.relTypeCacheMu.RLock()
	done := make(chan error, 1)
	go func() {
		_, err := g.Rels.AddByID(ctx, "K0", a.ID(), b.ID(), nil)
		done <- err
	}()
	select {
	case err := <-done:
		g.relTypeCacheMu.RUnlock()
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		g.relTypeCacheMu.RUnlock()
		<-done
		t.Fatal("a create of a known type waited for the type cache's exclusive lock")
	}

	// A type rolled back and a new type interned after it: the rolled-back name still resolves to itself.
	rollType := func(name string) {
		tx, err := g.BeginTx()
		if err != nil {
			t.Error(err)
			return
		}
		if _, err := tx.AddRelationshipByID(name, a.ID(), b.ID(), nil); err != nil {
			t.Error(err)
		}
		if err := tx.Rollback(); err != nil {
			t.Error(err)
		}
	}
	type made struct {
		id  types.RelID
		typ string
	}
	var mu sync.Mutex
	var got []made
	record := func(typ string) {
		rel, err := g.Rels.AddByID(ctx, typ, a.ID(), b.ID(), nil)
		if err != nil {
			t.Error(err)
			return
		}
		mu.Lock()
		got = append(got, made{rel.ID(), typ})
		mu.Unlock()
	}
	rollType("R0")
	record("NEW0")
	record("R0")

	var wg sync.WaitGroup
	for w := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 200 {
				record(known[(w+i)%len(known)])
			}
		}()
	}
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 1; i <= 20; i++ {
			record(fmt.Sprintf("NEW%d", i))
		}
	}()
	go func() {
		defer wg.Done()
		for i := 1; i <= 20; i++ {
			name := fmt.Sprintf("R%d", i)
			rollType(name)
			record(name)
		}
	}()
	wg.Wait()

	for _, m := range got {
		rel, err := g.Rels.Get(ctx, m.id)
		if err != nil {
			t.Fatalf("get edge %v: %v", m.id, err)
		}
		if typ := g.Rels.Type(rel); typ != m.typ {
			t.Errorf("edge %v has type %q, want %q", m.id, typ, m.typ)
		}
	}
}
