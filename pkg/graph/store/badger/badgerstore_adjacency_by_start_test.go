package badger

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"
	"unsafe"

	snowflake "github.com/bds421/rho-snowflake-2026"
	badgerv4 "github.com/dgraph-io/badger/v4"

	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/storeutil"
	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// The purge of a relationship's index keys without its row (an orphan)
// deletes its by-start entries, committed and buffered.
func TestAdjacencyByValidStart_OrphanPurgeDeletesTheEntries(t *testing.T) {
	bs, err := New(Config{InMemory: true, AdjacencyByValidStart: true, FlushInterval: 1<<63 - 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bs.Close() })
	orphan := snowflake.ID(999)
	committed := storepkg.AdjByStartKey(false, 10, 7, 1000, orphan)
	buffered := storepkg.AdjByStartKey(true, 20, 7, 1000, orphan)
	bs.appendOps(writeOp{opType: writeOpSet, key: committed})
	if err := bs.Flush(); err != nil {
		t.Fatal(err)
	}
	bs.appendOps(writeOp{opType: writeOpSet, key: buffered})
	if err := bs.PurgeOrphanRelationshipIndexes(types.RelID(orphan)); err != nil {
		t.Fatal(err)
	}
	if err := bs.Flush(); err != nil {
		t.Fatal(err)
	}
	for _, key := range [][]byte{committed, buffered} {
		if err := bs.db.View(func(txn *badgerv4.Txn) error { _, err := txn.Get(key); return err }); !errors.Is(err, badgerv4.ErrKeyNotFound) {
			t.Errorf("entry %x after the purge: %v, want none", key, err)
		}
	}
}

// byStartRel is relationship id of type 7 from node 1 to node 2 starting at start.
func byStartRel(id int64, start types.Instant) *types.Relationship {
	r := types.NewRelationship(types.RelID(id), 7, types.NodeID(1), types.NodeID(2))
	r.SetTemporal(&types.TemporalMetadata{TxFrom: 10, ValidFrom: start})
	return r
}

// byStartRead is the door's answer at node 1 from from on, ended after limit
// rows (0: none), as "start/id", and the candidates it counted.
func byStartRead(t *testing.T, bs *Store, from types.Instant, descending bool, limit int) ([]string, uint64) {
	t.Helper()
	ctx, meter := storecontract.WithReadBudget(context.Background(), storecontract.ReadBudget{})
	var got []string
	err := bs.ForEachAdjacentRelByValidStart(1, 7, false, storecontract.ValidStartRange{From: from, To: math.MaxInt64}, descending, storecontract.ReadMeterFrom(ctx).Tally("test"), func(r *types.Relationship) bool {
		got = append(got, fmt.Sprintf("%d/%d", r.EffectiveValidFrom(), r.ID()))
		return limit == 0 || len(got) < limit
	})
	if err != nil {
		t.Fatal(err)
	}
	return got, meter.Work().Candidates
}

// A read merges the committed entries, the flush in flight and the newer
// buffer: each entry once, a newer buffer's op over an older one, a buffered
// delete hiding its entry without ending a gather; its iterator carries the
// (tag, node, type) prefix.
func TestAdjacencyByValidStart_ReadMergesTheBuffers(t *testing.T) {
	bs := newFlushParkStore(t, func(c *Config) { c.AdjacencyByValidStart = true })
	putTestNode(t, bs, 1, 10, nil)
	putTestNode(t, bs, 2, 10, nil)
	for id, start := range map[int64]types.Instant{100: 100, 101: 200, 102: 300} {
		if err := bs.PutRelationship(byStartRel(id, start)); err != nil {
			t.Fatal(err)
		}
	}
	if err := bs.Flush(); err != nil {
		t.Fatal(err)
	}
	// The flush in flight deletes 101 and writes 104; the newer buffer writes
	// 103, deletes 104 and moves 100 to 400.
	if err := bs.DeleteRelationship(101); err != nil {
		t.Fatal(err)
	}
	if err := bs.PutRelationship(byStartRel(104, 260)); err != nil {
		t.Fatal(err)
	}
	parkPendingIntoFlushing(t, bs)
	if err := bs.PutRelationship(byStartRel(103, 250)); err != nil {
		t.Fatal(err)
	}
	if err := bs.DeleteRelationship(104); err != nil {
		t.Fatal(err)
	}
	if err := bs.ReplaceRelationship(byStartRel(100, 400)); err != nil {
		t.Fatal(err)
	}
	var prefixes [][]byte
	adjByStartIterOptsTestHook = func(o badgerv4.IteratorOptions) { prefixes = append(prefixes, o.Prefix) }
	t.Cleanup(func() { adjByStartIterOptsTestHook = nil })

	want := []string{"250/103", "300/102", "400/100"}
	for _, c := range []struct {
		from       types.Instant
		descending bool
		limit      int
		want       []string
		candidates uint64
	}{
		{math.MinInt64, false, 0, want, 6}, // the entries at 100, 200, 250, 260, 300 and 400
		{math.MinInt64, true, 0, []string{want[2], want[1], want[0]}, 6},
		{150, false, 1, want[:1], 2},  // 200 deleted by the flush in flight, then 250
		{255, false, 1, want[1:2], 2}, // 260 written in flight and deleted after, then 300
	} {
		got, cand := byStartRead(t, bs, c.from, c.descending, c.limit)
		if !slices.Equal(got, c.want) || cand != c.candidates {
			t.Errorf("from %d descending=%v limit %d: %v with %d candidates, want %v with %d", c.from, c.descending, c.limit, got, cand, c.want, c.candidates)
		}
	}
	for _, p := range prefixes {
		if !bytes.Equal(p, storepkg.AdjByStartPrefix(false, 1, 7)) {
			t.Fatalf("iterator prefix %x, want the node's type run %x", p, storepkg.AdjByStartPrefix(false, 1, 7))
		}
	}
}

// The gather tests no node: it reads the entries of a node the store does not
// hold (a relationship placed on this store between nodes that live
// elsewhere), where the door answers that the node is not found.
func TestAdjacencyByValidStart_GatherTestsNoNode(t *testing.T) {
	bs := newFlushParkStore(t, func(c *Config) { c.AdjacencyByValidStart = true })
	if err := bs.PutRelationshipCoLocated(byStartRel(100, 100)); err != nil {
		t.Fatal(err)
	}
	all := storecontract.ValidStartRange{From: math.MinInt64, To: math.MaxInt64}
	rows, next, err := bs.GatherAdjacentByValidStart(1, 7, false, all, false, nil, 2, nil, nil)
	if err != nil || len(rows) != 1 || rows[0].Rel.ID() != 100 || rows[0].Start != 100 || next != nil {
		t.Errorf("gather: %v rows, next %v, %v; want relationship 100 at 100 and no more", rows, next, err)
	}
	if err := bs.ForEachAdjacentRelByValidStart(1, 7, false, all, false, nil, func(*types.Relationship) bool { return true }); !errors.Is(err, ErrNodeNotFound) {
		t.Errorf("the door at a node the store does not hold: %v, want ErrNodeNotFound", err)
	}
}

// The open holds one RelDeleteInfo per relationship on every store: it is no
// larger than the fields every store needs, so a store without the by-start
// entries pays nothing for them.
func TestRelDeleteInfoHoldsNoStart(t *testing.T) {
	var info RelDeleteInfo
	base := unsafe.Sizeof(struct {
		ID, StartID, EndID snowflake.ID
		RelType            uint16
		Rev                uint64
		row                *types.Relationship
	}{})
	if size := unsafe.Sizeof(info); size > base {
		t.Errorf("RelDeleteInfo is %d B, the fields every store needs %d B", size, base)
	}
}

// A read under a candidate limit over buffered deletes is refused after the
// same buffer walk whether 8 or 512 deletes lie before its first row: each
// buffered delete is counted as it is walked.
func TestAdjacencyByValidStart_BufferedDeletesCountedAsWalked(t *testing.T) {
	var walked [2]int64
	for i, n := range []int64{8, 512} {
		bs := newFlushParkStore(t, func(c *Config) { c.AdjacencyByValidStart = true })
		putTestNode(t, bs, 1, 10, nil)
		putTestNode(t, bs, 2, 10, nil)
		for id := range n + 1 {
			if err := bs.PutRelationship(byStartRel(100+id, types.Instant(100+id))); err != nil {
				t.Fatal(err)
			}
		}
		if err := bs.Flush(); err != nil {
			t.Fatal(err)
		}
		for id := range n {
			if err := bs.DeleteRelationship(types.RelID(100 + id)); err != nil {
				t.Fatal(err)
			}
		}
		ctx, _ := storecontract.WithReadBudget(context.Background(), storecontract.ReadBudget{Candidates: 4})
		visited, stop := CountPendingKeysVisitedForTest()
		err := bs.ForEachAdjacentRelByValidStart(1, 7, false, storecontract.ValidStartRange{From: math.MinInt64, To: math.MaxInt64}, false, storecontract.ReadMeterFrom(ctx).Tally("test"), func(*types.Relationship) bool { return true })
		walked[i] = visited()
		stop()
		if !errors.Is(err, storecontract.ErrReadBudget) {
			t.Fatalf("%d deletes before the first row under a limit of 4 candidates: %v, want ErrReadBudget", n, err)
		}
	}
	if float64(walked[1]) > 1.2*float64(walked[0]) {
		t.Errorf("buffered entries walked before the refusal: %d with 512 deletes, %d with 8; want at most 1.2 times", walked[1], walked[0])
	}
}
