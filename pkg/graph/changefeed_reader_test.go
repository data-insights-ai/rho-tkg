package graph_test

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	"github.com/data-insights-ai/rho-tkg/v4/internal/testtier"
	graphpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
	graphio "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/io"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/memory"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// A reader reads straight through an open transaction: after every mutation, and after the commit or the
// rollback, a replica of what the feed holds equals the primary as its store stands then.
func TestChangeFeedReaderInsideOpenTransaction(t *testing.T) {
	testtier.Slow(t)
	for _, s := range []string{"memory", "badger", "sharded", "tiered"} {
		for _, end := range []string{"commit", "rollback"} {
			t.Run(s+"/"+end, func(t *testing.T) {
				t.Parallel()
				w, err := ftOpen(s, t.TempDir(), 2)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = w.g.Close() }()
				if err := w.setup(); err != nil {
					t.Fatal(err)
				}
				rep, err := ftReplica(w.g)
				if err != nil {
					t.Fatal(err)
				}
				var cursor uint64
				step := func(when string) error {
					if err := w.flush(); err != nil {
						return err
					}
					recs, err := w.g.Replication().ChangeFeed(cursor, 0)
					if err != nil {
						return fmt.Errorf("%s: feed: %v", when, err)
					}
					if len(recs) > 0 {
						if _, err := rep.Replication().ApplyChanges(recs); err != nil {
							return fmt.Errorf("%s: apply (%d records): %v", when, len(recs), err)
						}
						cursor = recs[len(recs)-1].LSN
					}
					return ftSame(w.g, rep, when)
				}
				if err := step("before the transaction"); err != nil {
					t.Fatal(err)
				}
				err = w.g.Tx().RunContext(ftCtx, func(tx *graphpkg.GraphTx) error {
					a := ftTxAPI(tx)
					n := 0
					after := func(err error) error {
						if err != nil {
							return err
						}
						n++
						return step(fmt.Sprintf("inside the open transaction, after mutation %d", n))
					}
					b := ftAPI{
						addNode: func(l []string, p map[string]any) (*types.Node, error) {
							x, err := a.addNode(l, p)
							return x, after(err)
						},
						addRel: func(x, y types.NodeID, p map[string]any) (*types.Relationship, error) {
							r, err := a.addRel(x, y, p)
							return r, after(err)
						},
						updRel:  func(id types.RelID, p map[string]any) error { return after(a.updRel(id, p)) },
						updNode: func(id types.NodeID, p map[string]any) error { return after(a.updNode(id, p)) },
						delRel:  func(id types.RelID) error { return after(a.delRel(id)) },
						delNode: func(id types.NodeID) error { return after(a.delNode(id)) },
					}
					if err := w.body(b, func() error { return nil }); err != nil {
						return err
					}
					if end == "rollback" {
						return errFTRollBack
					}
					return nil
				})
				if err != nil && !errors.Is(err, errFTRollBack) {
					t.Fatal(err)
				}
				if err := step("after the " + end); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

// A delta export of the log, merged into an empty graph, equals the primary after a committed unit, a rolled-back
// one, a rollback that overwrote a standalone write, and a cut inside an open transaction continued after it.
func TestChangeFeedDeltaExport(t *testing.T) {
	testtier.Slow(t)
	for _, s := range []string{"memory", "badger", "tiered"} {
		for _, kind := range []string{"transaction", "rollback", "standalone-in-rollback", "cut-inside"} {
			t.Run(s+"/"+kind, func(t *testing.T) {
				t.Parallel()
				w, err := ftOpen(s, t.TempDir(), 2)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = w.g.Close() }()
				if err := w.setup(); err != nil {
					t.Fatal(err)
				}
				dst, err := graphpkg.New(graphpkg.Config{SnowflakeNodeID: 2, UntimedValidStart: graphpkg.UntimedUnbounded, Store: memory.New()})
				if err != nil {
					t.Fatal(err)
				}
				var cur graphio.Cursor
				merge := func(when string) error {
					var buf bytes.Buffer
					next, err := w.g.IO().Watermark()
					if err != nil {
						return fmt.Errorf("%s: watermark: %v", when, err)
					}
					if err := w.g.IO().ExportSince(&buf, cur); err != nil {
						return fmt.Errorf("%s: export since: %v", when, err)
					}
					if err := dst.IO().ImportMerge(&buf, graphio.MergeOptions{}); err != nil {
						return fmt.Errorf("%s: import merge: %v", when, err)
					}
					cur = next
					return nil
				}
				if kind == "cut-inside" {
					err = w.unit("transaction", func() error { return merge("inside the open transaction") })
				} else {
					err = w.unit(kind, func() error { return nil })
				}
				if err != nil {
					t.Fatal(err)
				}
				if err := merge("after the unit"); err != nil {
					t.Fatal(err)
				}
				if err := ftSame(w.g, dst, "the merged deltas"); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}
