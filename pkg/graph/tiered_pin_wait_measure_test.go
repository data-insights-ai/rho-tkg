//go:build measure

package graph_test

import (
	"testing"
	"time"

	graphpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
)

// TestMeasureCommitsBesideMover prints the time of 300 committed transactions that each create a node
// on day 0, alone and beside a mover of day 0 (go test -tags measure -run TestMeasureCommitsBesideMover).
func TestMeasureCommitsBesideMover(t *testing.T) {
	for _, mover := range []bool{false, true} {
		w := pwOpen(t, 1)
		day0 := w.day(t, 0)
		var took time.Duration
		unit := func(i int) error {
			start := time.Now()
			err := w.g.Tx().RunContext(ftCtx, func(tx *graphpkg.GraphTx) error {
				_, err := tx.AddNode([]string{"Signal"}, map[string]any{"tkg_valid_from": ftDay(0, 1+i%20) + int64(i), "v": int64(1)})
				return err
			})
			took += time.Since(start)
			return err
		}
		actors := []pwActor{{name: "commit", n: 300, step: unit, errs: true}}
		if mover {
			actors = append(actors, w.mover(day0, 0))
		}
		ok := pwRun(t, actors)
		t.Logf("mover %v: 300 commits took %v", mover, took.Round(time.Millisecond))
		w.close(t, ok)
	}
}
