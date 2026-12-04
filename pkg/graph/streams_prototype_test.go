package graph_test

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	graphpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/tiered"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// A graph written through two streams reads as one: a node keyed in both
// streams exists once, a relationship written in the stream that does not own
// its end is read by ID and from the end's adjacency, and a label read folds
// both streams.
func TestStreams_OneGraphReadsAcrossStreams(t *testing.T) {
	ts, err := tiered.New(tiered.Config{DataDir: t.TempDir(), RefLabels: []string{"File", "Proc"},
		ShardWindow: 24 * time.Hour, ShardWindowLocation: time.UTC, ColdAfter: 48 * time.Hour,
		MintAtValidFrom: true, RelsByMint: true, AdjacencyByValidStart: true, MemTableSize: 8 << 20,
		Clock: func() time.Time { return byStartClock }, Streams: 2})
	if err != nil {
		t.Fatal(err)
	}
	g, err := graphpkg.New(graphpkg.Config{SnowflakeNodeID: 1, UntimedValidStart: graphpkg.UntimedUnbounded, Store: ts})
	if err != nil {
		t.Fatal(errors.Join(err, ts.Close()))
	}
	t.Cleanup(func() { _ = g.Close() })
	s0 := storepkg.WithStream(context.Background(), 0)
	s1 := storepkg.WithStream(context.Background(), 1)
	if err := g.Constraints().CreateUnique(s0, "Proc", "key"); err != nil {
		t.Fatal(err)
	}
	hub, _, err := g.Nodes().GetOrCreateByKey(s0, "Proc", "key", "hub", nil)
	if err != nil {
		t.Fatal(err)
	}
	again, created, err := g.Nodes().GetOrCreateByKey(s1, "Proc", "key", "hub", nil)
	if err != nil || created || again.ID() != hub.ID() {
		t.Fatalf("hub keyed again in stream 1: created %v, id %d, want %d (%v)", created, again.ID(), hub.ID(), err)
	}
	peer, _, err := g.Nodes().GetOrCreateByKey(s1, "Proc", "key", "peer", nil)
	if err != nil {
		t.Fatal(err)
	}
	var want []types.RelID
	for i, ctx := range []context.Context{s0, s1} {
		r, err := g.Rels().AddByID(ctx, "CHILD", peer.ID(), hub.ID(), map[string]any{"tkg_valid_from": int64(byStartDay(1, 3+i))})
		if err != nil {
			t.Fatal(err)
		}
		want = append(want, r.ID())
		if got, err := g.Rels().Get(context.Background(), r.ID()); err != nil || got.EndNodeID() != hub.ID() {
			t.Fatalf("relationship %d by ID: %v", r.ID(), err)
		}
	}
	for _, n := range []types.NodeID{hub.ID(), peer.ID()} {
		var got []types.RelID
		if err := g.Rels().ForEachAdjacentByValidStart(context.Background(), n, "CHILD", n == hub.ID(), storepkg.ValidStartRange{From: math.MinInt64, To: math.MaxInt64}, false, func(r *types.Relationship) bool {
			got = append(got, r.ID())
			return true
		}); err != nil {
			t.Fatal(err)
		}
		if len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
			t.Fatalf("node %d adjacency %v, want %v", n, got, want)
		}
	}
	procs, err := g.Nodes().ByLabel("Proc", storepkg.QueryOpts{})
	if err != nil || len(procs) != 2 {
		t.Fatalf("Proc nodes %d, want 2 (%v)", len(procs), err)
	}
}
