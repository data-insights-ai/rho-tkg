package graph_test

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"testing"
	"time"

	"github.com/data-insights-ai/rho-tkg/v4/internal/testtier"
	graphpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/tiered"
)

// feedLSNs is the change feed of ts after cursor as its LSNs, and the shards it opened.
func feedLSNs(t *testing.T, ts *tiered.Store, cursor uint64) ([]uint64, uint64) {
	t.Helper()
	before := ts.ShardAccessStats().ColdOpens
	var got []uint64
	if err := ts.ForEachChange(cursor, func(r storepkg.ChangeRecord) bool {
		got = append(got, r.LSN)
		return true
	}); err != nil {
		t.Fatal(err)
	}
	return got, ts.ShardAccessStats().ColdOpens - before
}

// A pull of the change feed with 2, 8 and 32 closed days behind its cursor
// opens at the last at most 1.2 times the shards it opens at the first, and
// every pull delivers what the pull from the start delivers after its cursor.
func TestChangeFeed_PullLeavesClosedShardsBehindTheCursor(t *testing.T) {
	testtier.Slow(t)
	var opens [4]uint64
	open := func(dir string) *tiered.Store {
		ts, err := tiered.New(tiered.Config{DataDir: dir, RefLabels: []string{"File", "Proc"},
			ShardWindow: 24 * time.Hour, ShardWindowLocation: time.UTC, ColdAfter: 48 * time.Hour,
			MintAtValidFrom: true, RelsByMint: true, AdjacencyByValidStart: true, MemTableSize: 8 << 20,
			ChangeLog: true, Clock: func() time.Time { return byStartClock }})
		if err != nil {
			t.Fatal(err)
		}
		return ts
	}
	for i, days := range []int{2, 8, 32} {
		dir := t.TempDir()
		ts := open(dir)
		g, err := graphpkg.New(graphpkg.Config{SnowflakeNodeID: 1, UntimedValidStart: graphpkg.UntimedUnbounded, AllowReset: true, Store: ts})
		if err != nil {
			t.Fatal(err)
		}
		w := byStartOn(t, g, nil, nil)
		w.tx(t, func(tx *graphpkg.GraphTx) error {
			for d := range days {
				for h := range 2 {
					if _, err := tx.AddRelationshipByID("LOAD", w.peer, w.hub, map[string]any{"tkg_valid_from": int64(byStartDay(d, 6+h))}); err != nil {
						return err
					}
				}
			}
			return nil
		})
		middle, err := ts.LastCommittedLSN()
		if err != nil {
			t.Fatal(err)
		}
		w.tx(t, func(tx *graphpkg.GraphTx) error {
			_, err := tx.AddRelationshipByID("LOAD", w.hub, w.peer, map[string]any{"tkg_valid_from": int64(byStartDay(days-1, 20))})
			return err
		})
		byStartSeal(ts)
		cursor, err := ts.LastCommittedLSN()
		if err != nil {
			t.Fatal(err)
		}
		if err := g.Tx().RunContext(context.Background(), func(tx *graphpkg.GraphTx) error {
			_, err := tx.AddNode([]string{"File"}, nil)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		all, _ := feedLSNs(t, ts, 0)
		for j, lsn := range all {
			if lsn != uint64(j+1) {
				t.Fatalf("%d days: the feed from the start is %v, want 1..%d without a gap", days, all, len(all))
			}
		}
		for _, from := range []uint64{middle, cursor} {
			byStartSeal(ts)
			got, n := feedLSNs(t, ts, from)
			if want := all[from:]; !slices.Equal(got, want) {
				t.Fatalf("%d days, after %d: %v, want %v", days, from, got, want)
			}
			if from == cursor {
				opens[i] = n
			}
		}
		if err := g.Close(); err != nil {
			t.Fatal(err)
		}
		if days == 32 {
			ts := open(dir) // the seals come back from the catalog
			got, n := feedLSNs(t, ts, cursor)
			if want := all[cursor:]; !slices.Equal(got, want) {
				t.Fatalf("reopened, after %d: %v, want %v", cursor, got, want)
			}
			opens[3] = n
			if err := ts.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
	t.Logf("shard opens of one pull with 2 / 8 / 32 closed days behind the cursor: %d / %d / %d; 32 after a reopen: %d", opens[0], opens[1], opens[2], opens[3])
	for _, n := range opens[2:] {
		if float64(n) > 1.2*float64(opens[0]) {
			t.Errorf("32 closed days behind the cursor open %d shards, 2 open %d: want at most 1.2 times", n, opens[0])
		}
	}
}

// A store whose catalog records no shard's highest LSN, as a version before
// the record wrote it: the first pull at the head opens the closed days once,
// read-only, and records it, so the next pulls, and those after a reopen,
// open none, with the same records.
func TestChangeFeed_CatalogWithoutLogLSNLearnsIt(t *testing.T) {
	testtier.Slow(t)
	dir := t.TempDir()
	open := func() *tiered.Store {
		ts, err := tiered.New(tiered.Config{DataDir: dir, RefLabels: []string{"File", "Proc"},
			ShardWindow: 24 * time.Hour, ShardWindowLocation: time.UTC, ColdAfter: 48 * time.Hour,
			MintAtValidFrom: true, RelsByMint: true, MemTableSize: 8 << 20,
			ChangeLog: true, Clock: func() time.Time { return byStartClock }})
		if err != nil {
			t.Fatal(err)
		}
		return ts
	}
	ts := open()
	g, err := graphpkg.New(graphpkg.Config{SnowflakeNodeID: 1, UntimedValidStart: graphpkg.UntimedUnbounded, Store: ts})
	if err != nil {
		t.Fatal(err)
	}
	w := byStartOn(t, g, nil, nil)
	w.tx(t, func(tx *graphpkg.GraphTx) error {
		for d := range 8 {
			if _, err := tx.AddRelationshipByID("LOAD", w.peer, w.hub, map[string]any{"tkg_valid_from": int64(byStartDay(d, 6))}); err != nil {
				return err
			}
		}
		return nil
	})
	byStartSeal(ts)
	cursor, err := ts.LastCommittedLSN()
	if err != nil {
		t.Fatal(err)
	}
	w.tx(t, func(tx *graphpkg.GraphTx) error {
		_, err := tx.AddNode([]string{"File"}, nil)
		return err
	})
	all, _ := feedLSNs(t, ts, 0)
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
	cat := filepath.Join(dir, "meta", "shard_catalog.json")
	data, err := os.ReadFile(cat)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cat, regexp.MustCompile(`(?m)^\s*"log_lsn": \d+,?\n`).ReplaceAll(data, nil), 0o600); err != nil {
		t.Fatal(err)
	}
	var opens []uint64
	for range 2 {
		ts = open()
		for range 3 {
			got, n := feedLSNs(t, ts, cursor)
			if want := all[cursor:]; !slices.Equal(got, want) {
				t.Fatalf("after %d: %v, want %v", cursor, got, want)
			}
			opens = append(opens, n)
		}
		if err := ts.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if opens[0] == 0 || slices.ContainsFunc(opens[1:], func(n uint64) bool { return n != 0 }) {
		t.Errorf("shard opens of three pulls at the head, then three after a reopen: %v, want the first only", opens)
	}
}
