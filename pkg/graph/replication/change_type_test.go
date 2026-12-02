package replication_test

import (
	"context"
	"errors"
	"testing"
	"time"

	snowflake "github.com/bds421/rho-snowflake-2026"
	"github.com/data-insights-ai/rho-tkg/v4/internal/testtier"
	graphpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
	storeutil "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/storeutil"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/replication"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/badger"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/memory"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/sharded"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/tiered"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// logGraph opens a memory graph with the change log on, closed at the test's end.
func logGraph(t *testing.T) *graphpkg.Graph {
	t.Helper()
	g, err := graphpkg.New(graphpkg.Config{Store: memory.New(memory.WithChangeLog())})
	if err != nil {
		t.Fatalf("graph.New: %v", err)
	}
	t.Cleanup(func() { _ = g.Close() })
	return g
}

// typeStore is a graph over one store kind; flush makes its buffered writes
// visible to the feed, and onRef reports whether a relationship's row lives on
// the reference shard (tiered only).
type typeStore struct {
	g     *graphpkg.Graph
	flush func()
	onRef func(types.RelID) bool
}

var typeStores = []struct {
	name string
	open func(t *testing.T) typeStore
}{
	{"memory", func(t *testing.T) typeStore { return typeStore{g: logGraph(t), flush: func() {}} }},
	{"badger buffered", func(t *testing.T) typeStore {
		bs, err := badger.New(badger.Config{InMemory: true, ChangeLog: true, FlushInterval: 1<<63 - 1})
		if err != nil {
			t.Fatalf("badger.New: %v", err)
		}
		g, err := graphpkg.New(graphpkg.Config{Store: bs})
		if err != nil {
			t.Fatalf("graph.New: %v", err)
		}
		t.Cleanup(func() { _ = g.Close() })
		return typeStore{g: g, flush: func() {
			if err := bs.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}
		}}
	}},
	{"tiered", func(t *testing.T) typeStore {
		ts, err := tiered.New(tiered.Config{InMemory: true, RefLabels: []string{"Host"}, ShardWindow: 24 * time.Hour, ChangeLog: true})
		if err != nil {
			t.Fatalf("tiered.New: %v", err)
		}
		g, err := graphpkg.New(graphpkg.Config{Store: ts})
		if err != nil {
			t.Fatalf("graph.New: %v", err)
		}
		t.Cleanup(func() { _ = g.Close() })
		return typeStore{g: g, flush: func() {
			if err := ts.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}
		}, onRef: func(id types.RelID) bool {
			r, err := ts.RefShardForTest().GetRelationship(id)
			return err == nil && r != nil
		}}
	}},
}

// typeWorld is two hosts (reference nodes on tiered) and two events, with an
// edge between the hosts, two between the events and one from an event to a host.
type typeWorld struct {
	runs, connects, connects2, touches types.RelID
}

func writeTypeWorld(t *testing.T, g *graphpkg.Graph) typeWorld {
	t.Helper()
	ctx := context.Background()
	node := func(label string) types.NodeID {
		n, err := g.Nodes().Add(ctx, []string{label}, nil)
		if err != nil {
			t.Fatalf("add %s: %v", label, err)
		}
		return n.ID()
	}
	rel := func(typ string, from, to types.NodeID) types.RelID {
		r, err := g.Rels().AddByID(ctx, typ, from, to, map[string]any{"w": int64(1)})
		if err != nil {
			t.Fatalf("add %s: %v", typ, err)
		}
		return r.ID()
	}
	h1, h2, e1, e2 := node("Host"), node("Host"), node("Event"), node("Event")
	return typeWorld{
		runs:      rel("RUNS", h1, h2),
		connects:  rel("CONNECTS", e1, e2),
		connects2: rel("CONNECTS", e2, e1),
		touches:   rel("TOUCHES", e1, h1),
	}
}

// identities decodes every record of g's feed after lsn.
type identity struct {
	tag  store.ChangeTag
	kind replication.EntityKind
	id   types.RelID
	typ  string
}

func identities(t *testing.T, g *graphpkg.Graph, lsn uint64) []identity {
	t.Helper()
	var out []identity
	var failed error
	if err := g.Replication().ForEachChange(lsn, func(rec store.ChangeRecord) bool {
		kind, id, typ, err := g.Replication().ChangeIdentity(rec)
		if errors.Is(err, replication.ErrNoEntityIdentity) {
			return true
		}
		if err != nil {
			failed = err
			return false
		}
		out = append(out, identity{tag: rec.Tag, kind: kind, id: types.RelID(id), typ: typ})
		return true
	}); err != nil {
		t.Fatalf("ForEachChange: %v", err)
	}
	if failed != nil {
		t.Fatalf("ChangeIdentity: %v", failed)
	}
	return out
}

// Every relationship record of the feed gives the relationship's type, the
// name Rels().Type gives for the fetched relationship, on every store kind; a
// node record gives no type.
func TestChangeIdentity_GivesTheRelationshipsType(t *testing.T) {
	for _, s := range typeStores {
		t.Run(s.name, func(t *testing.T) {
			st := s.open(t)
			w := writeTypeWorld(t, st.g)
			st.flush()
			if st.onRef != nil && (!st.onRef(w.runs) || st.onRef(w.connects) || st.onRef(w.touches)) {
				t.Fatalf("setup: the host edge must be on the reference shard, the event edges on a day shard")
			}
			seen := map[types.RelID]string{}
			nodes := 0
			for _, rec := range identities(t, st.g, 0) {
				switch rec.kind {
				case replication.EntityKindNode:
					nodes++
					if rec.typ != "" {
						t.Fatalf("node record %s gives type %q, want none", rec.tag, rec.typ)
					}
				case replication.EntityKindRelationship:
					r, err := st.g.Rels().Get(context.Background(), rec.id)
					if err != nil {
						t.Fatalf("Get(%d): %v", rec.id, err)
					}
					if want := st.g.Rels().Type(r); rec.typ != want {
						t.Fatalf("record %s of %d gives type %q, Rels().Type gives %q", rec.tag, rec.id, rec.typ, want)
					}
					seen[rec.id] = rec.typ
				}
			}
			want := map[types.RelID]string{w.runs: "RUNS", w.connects: "CONNECTS", w.connects2: "CONNECTS", w.touches: "TOUCHES"}
			if nodes != 4 || len(seen) != len(want) {
				t.Fatalf("feed named %d nodes and relationships %v; want 4 nodes and %v", nodes, seen, want)
			}
			for id, typ := range want {
				if seen[id] != typ {
					t.Fatalf("relationship %d: feed gives %q, want %q", id, seen[id], typ)
				}
			}
		})
	}
}

// An in-place update of a relationship logs a record that gives its type; its
// delete logs a record that carries the deleted version and gives the type,
// while a delete record that carries only the ID gives no type.
func TestChangeIdentity_UpdateAndDeleteOfARelationship(t *testing.T) {
	ctx := context.Background()
	for _, s := range typeStores {
		t.Run(s.name, func(t *testing.T) {
			st := s.open(t)
			w := writeTypeWorld(t, st.g)
			st.flush()
			lsn, err := st.g.Replication().LastCommittedLSN()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := st.g.Rels().UpdateInPlace(ctx, w.connects, map[string]any{"w": int64(2)}); err != nil {
				t.Fatalf("UpdateInPlace: %v", err)
			}
			st.flush()
			got := identities(t, st.g, lsn)
			if len(got) != 1 || got[0] != (identity{store.ChangeRelPut, replication.EntityKindRelationship, w.connects, "CONNECTS"}) {
				t.Fatalf("in-place update logged %+v; want one RelPut of %d with type CONNECTS", got, w.connects)
			}
			if lsn, err = st.g.Replication().LastCommittedLSN(); err != nil {
				t.Fatal(err)
			}
			if err := st.g.Rels().Delete(ctx, w.touches); err != nil {
				t.Fatalf("Delete: %v", err)
			}
			st.flush()
			got = identities(t, st.g, lsn)
			if len(got) != 1 || got[0] != (identity{store.ChangeRelDelete, replication.EntityKindRelationship, w.touches, "TOUCHES"}) {
				t.Fatalf("delete logged %+v; want one RelDelete of %d with type TOUCHES", got, w.touches)
			}
			payload, err := storeutil.MarshalChangeBody(storeutil.RelDeleteBody{ID: int64(w.connects2.SnowflakeID())})
			if err != nil {
				t.Fatal(err)
			}
			kind, id, typ, err := st.g.Replication().ChangeIdentity(store.ChangeRecord{LSN: lsn + 99, Tag: store.ChangeRelDelete, Payload: payload})
			if err != nil || kind != replication.EntityKindRelationship || types.RelID(id) != w.connects2 || typ != "" {
				t.Fatalf("a delete without history = (%s, %d, %q, %v); want (Relationship, %d, no type)", kind, id, typ, err, w.connects2)
			}
		})
	}
}

// ChangeIdentity allocates per relationship record at most 1.2 times what
// DecodeChangeIdentity allocates.
func TestChangeIdentity_TypeCostsNoMoreThanTheDecode(t *testing.T) {
	g := logGraph(t)
	ctx := context.Background()
	a, err := g.Nodes().Add(ctx, []string{"Host"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	b, err := g.Nodes().Add(ctx, []string{"Host"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 512 {
		typ := [...]string{"RUNS", "CONNECTS", "TOUCHES"}[i%3]
		if _, err := g.Rels().AddByID(ctx, typ, a.ID(), b.ID(), map[string]any{"w": int64(i), "s": "value"}); err != nil {
			t.Fatal(err)
		}
	}
	var recs []store.ChangeRecord
	if err := g.Replication().ForEachChange(0, func(rec store.ChangeRecord) bool {
		if rec.Tag == store.ChangeRelPut {
			recs = append(recs, rec)
		}
		return true
	}); err != nil {
		t.Fatal(err)
	}
	if len(recs) != 512 {
		t.Fatalf("feed holds %d relationship puts, want 512", len(recs))
	}
	repl := g.Replication()
	withType := testing.AllocsPerRun(5, func() {
		for _, rec := range recs {
			if _, _, typ, err := repl.ChangeIdentity(rec); err != nil || typ == "" {
				t.Fatalf("ChangeIdentity = %q, %v", typ, err)
			}
		}
	})
	row := testing.AllocsPerRun(5, func() {
		for _, rec := range recs {
			if _, _, err := replication.DecodeChangeIdentity(rec); err != nil {
				t.Fatal(err)
			}
		}
	})
	if withType > 1.2*row {
		t.Fatalf("allocations per record: %.1f with the type, %.1f without; want at most 1.2 times", withType/512, row/512)
	}
}

// On the sharded store, an incoming half-edge record gives the relationship's
// type and its delete gives none.
func TestChangeIdentity_ForeignIncomingRecords(t *testing.T) {
	testtier.Slow(t)
	ctx := context.Background()
	st, err := sharded.New(sharded.Config{InMemory: true, BaseSlot: 0, SlotCount: 2, ChangeLog: true})
	if err != nil {
		t.Fatalf("sharded.New: %v", err)
	}
	g, err := graphpkg.New(graphpkg.Config{SnowflakeNodeID: 0, Store: st})
	if err != nil {
		t.Fatalf("graph.New: %v", err)
	}
	t.Cleanup(func() { _ = g.Close() })
	end, err := g.Nodes().Add(ctx, []string{"Host"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	edge := store.ForeignIncomingEdge{RelID: types.RelID(snowflake.ID(700003)), TypeName: "CONNECTS",
		StartID: types.NodeID(snowflake.ID(700001)), EndID: end.ID(), FromHash: "aa11", ToHash: "bb22", TxFrom: 1234, AttestTx: 1}
	if err := g.Rels().RecordForeignIncoming(ctx, edge); err != nil {
		t.Fatalf("RecordForeignIncoming: %v", err)
	}
	if err := g.Nodes().Delete(ctx, end.ID()); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	want := map[store.ChangeTag]string{store.ChangeForeignIncoming: "CONNECTS", store.ChangeForeignIncomingDelete: ""}
	seen := 0
	for _, rec := range identities(t, g, 0) {
		typ, ok := want[rec.tag]
		if !ok {
			continue
		}
		seen++
		if rec.kind != replication.EntityKindRelationship || rec.id != edge.RelID || rec.typ != typ {
			t.Fatalf("%s gives %+v; want relationship %d with type %q", rec.tag, rec, edge.RelID, typ)
		}
	}
	if seen != 2 {
		t.Fatalf("feed held %d foreign-incoming records, want 2", seen)
	}
}
