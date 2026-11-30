package memory

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// adjHas reports whether id has an entry in s.
func adjHas(s *adjOrder, id types.RelID) bool {
	return slices.Contains(slices.Collect(s.all()), id)
}

// adjOrderCheck fails t unless s holds exactly want (sorted), in chunks that
// are in order, not empty and not over the maximum.
func adjOrderCheck(t *testing.T, s *adjOrder, want []adjEntry) {
	t.Helper()
	var got []adjEntry
	for _, c := range s.chunks {
		if len(c) == 0 || len(c) > adjChunkMax {
			t.Fatalf("a chunk of %d entries, want 1 to %d", len(c), adjChunkMax)
		}
		got = append(got, c...)
	}
	if !slices.Equal(got, want) || s.len() != len(want) {
		t.Fatalf("the adjacency holds %d entries (len %d), want %d, or in another order", len(got), s.len(), len(want))
	}
}

// An adjOrder equals a sorted slice under every mix of adds and removes: in
// time order, in reverse, at random and by type; count, ids and scan read what
// the slice gives.
func TestAdjOrder_EqualsSortedSlice(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 9))
	s := &adjOrder{}
	var model []adjEntry
	put := func(e adjEntry) {
		s.add(e)
		if at, found := slices.BinarySearchFunc(model, e, adjEntry.compare); !found {
			model = slices.Insert(model, at, e)
		}
	}
	drop := func(e adjEntry) {
		at, found := slices.BinarySearchFunc(model, e, adjEntry.compare)
		if got := s.remove(e); got != found {
			t.Fatalf("remove reports %v, want %v", got, found)
		}
		if found {
			model = slices.Delete(model, at, at+1)
		}
	}
	id := types.RelID(0)
	next := func(typ uint16, start int64) adjEntry {
		id++
		return adjEntry{typ: typ, start: types.Instant(start), id: id}
	}
	for i := range 2000 { // two types written in time order, side by side
		put(next(3, int64(i)))
		put(next(5, int64(i)))
	}
	adjOrderCheck(t, s, model)
	if full := len(model) / adjChunkMax; len(s.chunks) > full+3 {
		t.Errorf("writes in time order fill %d chunks for %d entries, want at most %d", len(s.chunks), len(model), full+3)
	}
	for i := range 1500 { // in reverse, then at random with equal starts and repeats
		put(next(4, int64(5000-i)))
	}
	for range 3000 {
		e := next(uint16(1+rng.IntN(6)), int64(rng.IntN(300)))
		put(e)
		put(e)
	}
	adjOrderCheck(t, s, model)
	for range 4000 { // removes, some of them of entries that are not there
		if rng.IntN(5) == 0 {
			drop(adjEntry{typ: 2, start: 77, id: types.RelID(1 << 40)})
			continue
		}
		drop(model[rng.IntN(len(model))])
	}
	adjOrderCheck(t, s, model)
	if victim := model[len(model)/2]; !s.removeID(victim.id) || s.removeID(victim.id) {
		t.Errorf("removeID: want the entry removed once")
	} else {
		model = slices.DeleteFunc(model, func(e adjEntry) bool { return e == victim })
	}
	adjOrderCheck(t, s, model)

	for typ := uint16(0); typ <= 7; typ++ {
		var want []types.RelID
		for _, e := range model {
			if typ == 0 || e.typ == typ {
				want = append(want, e.id)
			}
		}
		if got := slices.Collect(s.ids(typ)); !slices.Equal(got, want) {
			t.Errorf("ids(%d): %d entries, want %d", typ, len(got), len(want))
		}
		if got := s.count(typ); got != len(want) {
			t.Errorf("count(%d) = %d, want %d", typ, got, len(want))
		}
	}
	for range 400 {
		typ := uint16(1 + rng.IntN(7))
		starts := storecontract.ValidStartRange{From: types.Instant(rng.IntN(5200) - 100), To: math.MaxInt64}
		if rng.IntN(2) == 0 {
			starts.To = starts.From + types.Instant(rng.IntN(400))
		}
		if rng.IntN(8) == 0 {
			starts.From = math.MinInt64
		}
		descending := rng.IntN(2) == 0
		var want []adjEntry
		for _, e := range model {
			if e.typ == typ && starts.Contains(e.start) {
				want = append(want, e)
			}
		}
		if descending {
			slices.Reverse(want)
		}
		// Read in pages, each beginning past the last entry of the one before.
		var got []adjEntry
		var after *adjEntry
		for page := 1 + rng.IntN(40); ; {
			part := s.scan(typ, starts, descending, after, page, nil)
			got = append(got, part...)
			if len(part) < page {
				break
			}
			last := part[len(part)-1]
			after = &last
		}
		if !slices.Equal(got, want) {
			t.Fatalf("scan(type %d, starts [%d, %d], descending %v): %d entries, want %d", typ, starts.From, starts.To, descending, len(got), len(want))
		}
	}
	for len(model) > 0 { // down to nothing
		drop(model[rng.IntN(len(model))])
	}
	adjOrderCheck(t, s, nil)
	if s.chunks != nil {
		t.Errorf("an emptied adjacency keeps %d chunks", len(s.chunks))
	}
}
