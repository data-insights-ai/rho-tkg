package graph_test

import (
	"fmt"
	"testing"

	graphpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/storeutil"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
)

// A tiered store with a unique key gives a feed a replica applies, before and after one more transaction.
func TestChangeFeedUniqueKeyReplica(t *testing.T) {
	w, err := ftOpen("tiered", t.TempDir(), 2)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.g.Close() }()
	if err := w.g.Constraints().CreateUnique(ftCtx, "File", "key"); err != nil {
		t.Fatal(err)
	}
	if err := w.setup(); err != nil {
		t.Fatal(err)
	}
	add := func(keys ...string) {
		t.Helper()
		if err := w.g.Tx().RunContext(ftCtx, func(tx *graphpkg.GraphTx) error {
			for _, k := range keys {
				if _, err := tx.AddNode([]string{"File"}, map[string]any{"key": k}); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	add("k0", "k1", "k2")
	if err := ftFromZero(w); err != nil {
		t.Fatalf("tiered with a unique key: %v", err)
	}
	add("later")
	if err := ftFromZero(w); err != nil {
		t.Fatalf("tiered with a unique key, after one more transaction: %v", err)
	}
}

// A log that holds the owner-index marker's record, as an earlier version wrote it, applies to a replica.
func TestChangeFeedAppliesOldOwnerIndexRecord(t *testing.T) {
	src, err := ftOpen("memory", t.TempDir(), 2)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = src.g.Close() }()
	if err := src.setup(); err != nil {
		t.Fatal(err)
	}
	recs, err := src.g.Replication().ChangeFeed(0, 0)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := storeutil.MarshalChangeBody(storeutil.MetaBody{Key: "unique_owner_index", Value: []byte{1}})
	if err != nil {
		t.Fatal(err)
	}
	// The old record lies between the rows' records, as a unique key declared after the first writes put it.
	old := make([]storepkg.ChangeRecord, 0, len(recs)+1)
	old = append(old, storepkg.ChangeRecord{LSN: 1, Tag: storepkg.ChangeMeta, Payload: payload})
	for _, r := range recs {
		r.LSN++
		old = append(old, r)
	}
	rep, err := ftReplica(src.g)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rep.Replication().ApplyChanges(old); err != nil {
		t.Fatalf("a log with the old owner-index record (%d records): %v", len(old), err)
	}
	if err := ftSame(src.g, rep, fmt.Sprintf("replica of a log with the old record (%d records)", len(old))); err != nil {
		t.Fatal(err)
	}
}
