package graph_test

import (
	"testing"

	"github.com/data-insights-ai/rho-tkg/v4/internal/testtier"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
)

// A committed transaction with a create, an update, a delete and a new label ships its records,
// contiguous without a concurrent writer, and a replica tailing them converges.
func TestReplicaConvergence_CommittedTx(t *testing.T) {
	testtier.Slow(t)
	t.Parallel()
	primary, replica, lsn0 := newReplicaPair(t, "")
	// In-process refetch source so a tx-allocated NEW label token resolves.
	replica.SetReplicationSource(primary.Replication())
	seeds, err := primary.Nodes().All(graph.QueryOpts{})
	if err != nil || len(seeds) == 0 {
		t.Fatalf("seed nodes: %d, %v", len(seeds), err)
	}
	a := seeds[0] // a seed node that came to the replica through the snapshot

	// A multi-op tx that COMMITS: create a node with a brand-new label, update an
	// existing node, then delete the new node.
	tx, err := primary.Tx().Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	newNode, err := tx.AddNode([]string{"Fresh"}, map[string]any{"n": "c"})
	if err != nil {
		t.Fatalf("tx AddNode: %v", err)
	}
	if _, err := tx.UpdateNode(a.ID(), map[string]any{"n": "a2"}); err != nil {
		t.Fatalf("tx UpdateNode: %v", err)
	}
	if err := tx.DeleteNode(newNode.ID()); err != nil {
		t.Fatalf("tx DeleteNode: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	// The records are contiguous: no other writer ran.
	recs := changesSince(t, primary, lsn0)
	if len(recs) == 0 {
		t.Fatal("committed tx shipped no records")
	}
	for i := 1; i < len(recs); i++ {
		if recs[i].LSN != recs[i-1].LSN+1 {
			t.Fatalf("committed tx LSNs not contiguous: %d after %d", recs[i].LSN, recs[i-1].LSN)
		}
	}

	if _, err := replica.Replication().ApplyChanges(recs); err != nil {
		t.Fatalf("ApplyChanges: %v", err)
	}
	assertConverged(t, "after committed tx", primary, replica)
}
