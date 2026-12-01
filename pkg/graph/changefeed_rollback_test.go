package graph_test

import (
	"errors"
	"testing"

	graphpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
)

// A rolled-back transaction's new label and type keep their tokens, so a later label is not given a used token.
func TestChangeFeedRollbackNewLabelKeepsToken(t *testing.T) {
	for _, s := range []string{"memory", "badger", "sharded", "tiered"} {
		t.Run(s, func(t *testing.T) {
			w, err := ftOpen(s, t.TempDir(), 2)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = w.g.Close() }()
			if err := w.setup(); err != nil {
				t.Fatal(err)
			}
			err = w.g.Tx().RunContext(ftCtx, func(tx *graphpkg.GraphTx) error {
				n, err := tx.AddNode([]string{"Fresh"}, map[string]any{"v": int64(1)})
				if err != nil {
					return err
				}
				if _, err := tx.AddRelationshipByID("NEWTYPE", n.InternalID(), w.hub, map[string]any{"tkg_valid_from": ftDay(0, 3)}); err != nil {
					return err
				}
				return errFTRollBack
			})
			if !errors.Is(err, errFTRollBack) {
				t.Fatal(err)
			}
			n, err := w.g.Nodes().Add(ftCtx, []string{"Other"}, map[string]any{"v": int64(2)})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := w.g.Rels().AddByID(ftCtx, "OTHERTYPE", n.InternalID(), w.hub, map[string]any{"tkg_valid_from": ftDay(0, 4)}); err != nil {
				t.Fatal(err)
			}
			if err := ftFromZero(w); err != nil {
				t.Fatal(err)
			}
			rep, err := ftReplica(w.g)
			if err != nil {
				t.Fatal(err)
			}
			recs, err := w.g.Replication().ChangeFeed(0, 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := rep.Replication().ApplyChanges(recs); err != nil {
				t.Fatal(err)
			}
			got, err := rep.Nodes().Get(ftCtx, n.InternalID())
			if err != nil {
				t.Fatalf("the replica has no such node: %v", err)
			}
			if l := rep.Nodes().Labels(got); len(l) != 1 || l[0] != "Other" {
				t.Errorf("the replica's node has labels %v, the primary's %v", l, w.g.Nodes().Labels(n))
			}
		})
	}
}
