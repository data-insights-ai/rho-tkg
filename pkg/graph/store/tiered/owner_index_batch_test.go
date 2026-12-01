package tiered

import (
	"fmt"
	"math"
	"path/filepath"
	"testing"
	"time"

	snowflake "github.com/bds421/rho-snowflake-2026"

	"github.com/data-insights-ai/rho-tkg/v4/internal/testtier"
	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// ownerBatchStore opens a disk store on dir that keeps the day entries, with
// relationships placed by mint and an owner index on Case's "key".
func ownerBatchStore(t *testing.T, dir string) (*Store, uint16) {
	t.Helper()
	ts, err := New(Config{DataDir: dir, RefLabels: []string{"User", "Case"}, ShardWindow: 24 * time.Hour,
		ShardWindowLocation: time.UTC, RelsByMint: true, AdjacencyByValidStart: true, FlushInterval: 1<<63 - 1,
		ValueLogFileSize: 1 << 20})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	caseTok, _, _ := installDefaultTestLabelRegistry(t, ts)
	if !ts.UniqueOwnerIndexDeclared(caseTok, "key") {
		if err := ts.DeclareUniqueOwnerIndex(caseTok, "key"); err != nil {
			t.Fatal(err)
		}
	}
	return ts, caseTok
}

// ownerStep is one step's writes: two Case nodes, each claiming its value,
// and a relationship between them on the hot day, which lists one day entry
// for each endpoint: four new index entries.
type ownerStep struct {
	nodes [2]*types.Node
	rel   *types.Relationship
}

const ownerStepEntries = 4

func writeOwnerStep(t *testing.T, ts *Store, caseTok uint16, ng, rg *snowflake.Node, i int) ownerStep {
	t.Helper()
	var s ownerStep
	for j := range s.nodes {
		n := types.NewNode(types.NodeID(ng.Generate()), caseTok, nil)
		v := fmt.Sprintf("v%d-%d", i, j)
		if err := n.SetProperty("key", v); err != nil {
			t.Fatal(err)
		}
		if err := ts.PutUniqueOwner(caseTok, "key", "s:"+v, n.ID()); err != nil {
			t.Fatal(err)
		}
		if err := ts.PutNode(n); err != nil {
			t.Fatal(err)
		}
		s.nodes[j] = n
	}
	s.rel = types.NewRelationship(types.RelID(rg.Generate()), 1, s.nodes[0].ID(), s.nodes[1].ID())
	if err := ts.PutRelationship(s.rel); err != nil {
		t.Fatal(err)
	}
	return s
}

// TestOwnerIndex_BatchesFollowFlushes: the global index's write batches
// follow the flushes, not the entries: at 50 and at 500 steps (4 new entries
// each, a flush every 10 steps) the batches are at most 1.2 times the
// flushes.
func TestOwnerIndex_BatchesFollowFlushes(t *testing.T) {
	testtier.Slow(t)
	t.Parallel()
	for _, steps := range []int{50, 500} {
		ts, caseTok := ownerBatchStore(t, t.TempDir())
		ng, rg := tieredNodeGen(t), tieredRelGen(t)
		before := ts.ShardAccessStats().OwnerIndexBatches
		flushes := 0
		for i := range steps {
			writeOwnerStep(t, ts, caseTok, ng, rg, i)
			if (i+1)%10 == 0 {
				if err := ts.Flush(); err != nil {
					t.Fatal(err)
				}
				flushes++
			}
		}
		batches := ts.ShardAccessStats().OwnerIndexBatches - before
		t.Logf("steps %d: entries %d, flushes %d, index batches %d", steps, steps*ownerStepEntries, flushes, batches)
		if float64(batches) > 1.2*float64(flushes) {
			t.Errorf("steps %d: %d index batches for %d entries and %d flushes, want at most 1.2 times the flushes", steps, batches, steps*ownerStepEntries, flushes)
		}
		if err := ts.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// TestOwnerIndex_CrashKeepsNoRowWithoutItsEntries: a crash with entries
// pending loses them with their rows, which are still in RAM; a crash after
// the flush keeps the rows and every claim and day entry they need.
func TestOwnerIndex_CrashKeepsNoRowWithoutItsEntries(t *testing.T) {
	testtier.Slow(t)
	t.Parallel()
	dir := t.TempDir()
	ts, caseTok := ownerBatchStore(t, dir)
	if err := ts.Flush(); err != nil {
		t.Fatal(err)
	}
	s := writeOwnerStep(t, ts, caseTok, tieredNodeGen(t), tieredRelGen(t), 0)
	crash := func(name string) string {
		d := filepath.Join(t.TempDir(), name)
		copyTree(t, dir, d) // a crash-consistent copy of the running store
		return d
	}
	pending := crash("pending")
	if err := ts.Flush(); err != nil {
		t.Fatal(err)
	}
	flushed := crash("flushed")
	if err := ts.Close(); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		dir      string
		wantRows bool
	}{{pending, false}, {flushed, true}} {
		ts, _ := ownerBatchStore(t, c.dir)
		for j, n := range s.nodes {
			_, err := ts.GetNode(n.ID())
			row := err == nil
			id, ok, err := ts.UniqueOwner(caseTok, "key", fmt.Sprintf("s:v0-%d", j))
			if err != nil {
				t.Fatal(err)
			}
			if row != c.wantRows {
				t.Errorf("%s: node %d row kept %v, want %v", filepath.Base(c.dir), j, row, c.wantRows)
			}
			if row && (!ok || id != n.ID()) {
				t.Errorf("%s: node %d is durable without its claim (owner %d, %v)", filepath.Base(c.dir), j, id, ok)
			}
		}
		_, err := ts.GetRelationship(s.rel.ID())
		row := err == nil
		if row != c.wantRows {
			t.Errorf("%s: relationship row kept %v, want %v", filepath.Base(c.dir), row, c.wantRows)
		}
		for _, leg := range []struct {
			node     types.NodeID
			incoming bool
		}{{s.nodes[0].ID(), false}, {s.nodes[1].ID(), true}} {
			found := false
			err := ts.ForEachAdjacentRelByValidStart(leg.node, 1, leg.incoming, storecontract.ValidStartRange{From: math.MinInt64, To: math.MaxInt64}, false, nil, func(r *types.Relationship) bool {
				found = found || r.ID() == s.rel.ID()
				return true
			})
			if err != nil && row {
				t.Fatal(err)
			}
			if row && !found {
				t.Errorf("%s: the relationship is durable without its day entry for incoming=%v", filepath.Base(c.dir), leg.incoming)
			}
		}
		if err := ts.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
