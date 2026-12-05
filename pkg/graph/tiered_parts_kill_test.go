package graph_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/data-insights-ai/rho-tkg/v4/internal/testtier"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// A process killed while sixteen writers write four parts of a day leaves no row whose key-index entries are
// missing after the reopen: every edge a type scan finds is found by valid start from each of its ends whose node
// row is kept (the day entries; the reference shard's rows are written after the parts' rows), and every keyed node
// is found by its key (the claim). The reference shard's buffer is small, so its rows follow the parts' closely.
// Four kills at a random moment, each round writing on what the kills before left.
func TestParts_AKillLeavesNoRowWithoutItsKeyEntries(t *testing.T) {
	testtier.Slow(t)
	if dir := os.Getenv("TKG_PARTS_KILL_DIR"); dir != "" {
		ptKillChild(t, dir, os.Getenv("TKG_PARTS_KILL_ROUND"))
		return
	}
	dir := t.TempDir()
	rnd := rand.New(rand.NewSource(time.Now().UnixNano()))
	for round := range 4 {
		cmd := exec.Command(os.Args[0], "-test.run=^TestParts_AKillLeavesNoRowWithoutItsKeyEntries$")
		cmd.Env = append(os.Environ(), "TKG_PARTS_KILL_DIR="+dir, "TKG_PARTS_KILL_ROUND="+strconv.Itoa(round))
		out, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		writing := make(chan bool, 1)
		go func() {
			sc := bufio.NewScanner(out)
			for sc.Scan() {
				if sc.Text() == "writing" {
					writing <- true
				}
			}
			close(writing)
		}()
		if !<-writing {
			_ = cmd.Wait()
			t.Fatalf("round %d: the writing child ended before it wrote", round)
		}
		time.Sleep(time.Duration(20+rnd.Intn(230)) * time.Millisecond)
		if err := cmd.Process.Kill(); err != nil {
			t.Fatal(err)
		}
		_ = cmd.Wait()
		edges := ptKillCheck(t, dir, round)
		t.Logf("round %d: %d edges after the kill, every one found from both ends", round, edges)
	}
}

// ptKillChild writes until the process is killed: sixteen named writers, keyed nodes of their own and shared hubs,
// edges on two days.
func ptKillChild(t *testing.T, dir, round string) {
	g, _ := ptOpenSized(t, dir, 4, 8<<20)
	const k = 16
	var once sync.Once
	var wg sync.WaitGroup
	for i := range k {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx := storepkg.WithWriter(context.Background(), i)
			node := func(label, key string) types.NodeID {
				n, _, err := g.Nodes().GetOrCreateByKey(ctx, label, "key", key, nil)
				if err != nil {
					panic(err)
				}
				return n.ID()
			}
			for x := 0; ; x++ {
				at := ptDay.Add(time.Duration(x%2)*24*time.Hour).UnixMilli() + int64(x*k+i)
				from := node("P", fmt.Sprintf("r%s|w%d|p%d", round, i, x))
				to := node("H", "hub"+strconv.Itoa((x*13+i)%ptHubs))
				typ := "E"
				if x%4 == 1 {
					typ = "T"
				}
				props := map[string]any{"tkg_valid_from": at, "rec": fmt.Sprintf("r%s-%d-%d", round, i, x)}
				if _, err := g.Rels().AddByID(ctx, typ, from, to, props); err != nil {
					panic(err)
				}
				if x == 300 {
					once.Do(func() { fmt.Println("writing") })
				}
			}
		}()
	}
	wg.Wait()
}

// ptKillCheck reopens dir and checks every edge from both its ends and every keyed node by its key; it returns the
// edges.
func ptKillCheck(t *testing.T, dir string, round int) int {
	t.Helper()
	g, _ := ptOpenSized(t, dir, 4, 8<<20)
	defer func() { _ = g.Close() }()
	ctx := context.Background()
	all := storepkg.ValidStartRange{From: math.MinInt64, To: math.MaxInt64}
	edges := 0
	for _, typ := range []string{"E", "T"} {
		var rels []*types.Relationship
		if err := g.Rels().ForEachByType(typ, storepkg.QueryOpts{}, func(r *types.Relationship) bool {
			rels = append(rels, r)
			return true
		}); err != nil {
			t.Fatal(err)
		}
		found, lost := map[types.RelID]int{}, map[types.NodeID]bool{}
		for _, side := range []bool{false, true} {
			ends := map[types.NodeID]bool{}
			for _, r := range rels {
				end := r.StartNodeID()
				if side {
					end = r.EndNodeID()
				}
				if ends[end] {
					continue
				}
				ends[end] = true
				err := g.Rels().ForEachAdjacentByValidStart(ctx, end, typ, side, all, false, func(a *types.Relationship) bool {
					found[a.ID()]++
					return true
				})
				if errors.Is(err, storepkg.ErrNodeNotFound) {
					lost[end] = true
				} else if err != nil {
					t.Fatal(err)
				}
			}
		}
		for _, r := range rels {
			want := 2
			if lost[r.StartNodeID()] {
				want--
			}
			if lost[r.EndNodeID()] {
				want--
			}
			if found[r.ID()] != want {
				rec, _ := r.GetProperty("rec")
				t.Fatalf("round %d: edge %s %v found %d times from its kept ends by valid start, want %d: a row without its day entry", round, typ, rec, found[r.ID()], want)
			}
		}
		edges += len(rels)
	}
	for _, label := range []string{"P", "H"} {
		nodes, err := g.Nodes().ByLabel(label, storepkg.QueryOpts{})
		if err != nil {
			t.Fatal(err)
		}
		for _, n := range nodes {
			key, _ := n.GetProperty("key")
			got, made, err := g.Nodes().GetOrCreateByKey(ctx, label, "key", key, nil)
			if err != nil || made || got.ID() != n.ID() {
				t.Fatalf("round %d: node %s %v by its key: made %v, %v: a row without its claim", round, label, key, made, err)
			}
		}
	}
	return edges
}
