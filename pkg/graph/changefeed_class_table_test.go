package graph_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/data-insights-ai/rho-tkg/v4/internal/testtier"
	graphpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph"
	graphio "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/io"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/badger"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/memory"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/sharded"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/tiered"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// The class table of the change feed: for each store, kind of write (row) and event meanwhile (column),
// a follower that applies the feed in steps and a replica built from LSN 0 both equal the primary.

var ftBase = time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)

// ftClock is the tiered store's clock: sixty days after the first event day.
var ftClock = ftBase.Add(60 * 24 * time.Hour)

func ftDay(d, h int) int64 {
	return ftBase.Add(time.Duration(d)*24*time.Hour + time.Duration(h)*time.Hour).UnixMilli()
}

var ftCtx = context.Background()

// ftWorld is one primary graph with the entities every unit works on.
type ftWorld struct {
	kind      string
	dir       string
	cap       int
	g         *graphpkg.Graph
	ts        *tiered.Store
	st        storepkg.MandatoryStore
	hub, peer types.NodeID
	relA      types.RelID // on day 0
	relB      types.RelID // on day 1
}

func ftOpen(kind, dir string, maxCold int) (*ftWorld, error) {
	w := &ftWorld{kind: kind, dir: dir, cap: maxCold}
	switch kind {
	case "memory":
		w.st = memory.New(memory.WithChangeLog())
	case "badger":
		s, err := badger.New(badger.Config{Dir: dir + "/b", ChangeLog: true})
		if err != nil {
			return nil, err
		}
		w.st = s
	case "sharded":
		s, err := sharded.New(sharded.Config{Dir: dir + "/s", BaseSlot: 0, SlotCount: 8, ChangeLog: true})
		if err != nil {
			return nil, err
		}
		w.st = s
	case "tiered":
		if err := os.MkdirAll(dir+"/cold", 0o755); err != nil {
			return nil, err
		}
		idle := time.Hour
		if maxCold == 1 {
			idle = 2 * time.Second // the idle tick runs every second and with it the cap pass
		}
		s, err := tiered.New(tiered.Config{DataDir: dir + "/t", ColdDir: dir + "/cold", RefLabels: []string{"File", "Proc"},
			ShardWindow: 24 * time.Hour, ShardWindowLocation: time.UTC, ColdAfter: 48 * time.Hour,
			MintAtValidFrom: true, RelsByMint: true, MemTableSize: 8 << 20,
			ChangeLog: true, IdleTimeout: idle, MaxOpenColdShards: maxCold, Clock: func() time.Time { return ftClock }})
		if err != nil {
			return nil, err
		}
		w.st, w.ts = s, s
	default:
		return nil, fmt.Errorf("unknown store %s", kind)
	}
	node := int64(1)
	if kind == "sharded" {
		node = 0
	}
	g, err := graphpkg.New(graphpkg.Config{SnowflakeNodeID: node, UntimedValidStart: graphpkg.UntimedUnbounded, Store: w.st})
	if err != nil {
		return nil, err
	}
	w.g = g
	return w, nil
}

func (w *ftWorld) setup() error {
	return w.g.Tx().RunContext(ftCtx, func(tx *graphpkg.GraphTx) error {
		h, err := tx.AddNode([]string{"File"}, map[string]any{"v": int64(0)})
		if err != nil {
			return err
		}
		p, err := tx.AddNode([]string{"Proc"}, map[string]any{"v": int64(0)})
		if err != nil {
			return err
		}
		w.hub, w.peer = h.InternalID(), p.InternalID()
		a, err := tx.AddRelationshipByID("LOAD", w.hub, w.peer, map[string]any{"tkg_valid_from": ftDay(0, 6), "v": int64(0)})
		if err != nil {
			return err
		}
		b, err := tx.AddRelationshipByID("LOAD", w.peer, w.hub, map[string]any{"tkg_valid_from": ftDay(1, 6), "v": int64(0)})
		if err != nil {
			return err
		}
		w.relA, w.relB = a.InternalID(), b.InternalID()
		_, err = tx.AddNode([]string{"Signal"}, map[string]any{"tkg_valid_from": ftDay(2, 3), "v": int64(0)})
		return err
	})
}

func (w *ftWorld) reopen() error {
	if err := w.g.Close(); err != nil {
		return err
	}
	n, err := ftOpen(w.kind, w.dir, w.cap)
	if err != nil {
		return err
	}
	w.g, w.ts, w.st = n.g, n.ts, n.st
	return nil
}

func (w *ftWorld) flush() error {
	if f, ok := w.st.(interface{ Flush() error }); ok {
		return f.Flush()
	}
	return nil
}

func (w *ftWorld) shardNames() []string {
	names := make([]string, 0)
	for name := range w.ts.EventShardsForTest() {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// ftAPI is the write surface a unit uses: a transaction's or the standalone doors.
type ftAPI struct {
	addNode func(labels []string, props map[string]any) (*types.Node, error)
	addRel  func(a, b types.NodeID, props map[string]any) (*types.Relationship, error)
	updRel  func(id types.RelID, props map[string]any) error
	updNode func(id types.NodeID, props map[string]any) error
	delRel  func(id types.RelID) error
	delNode func(id types.NodeID) error
	verIv   func(id types.RelID) error // nil: only a transaction has the door
}

func ftTxAPI(tx *graphpkg.GraphTx) ftAPI {
	return ftAPI{
		addNode: tx.AddNode,
		addRel: func(a, b types.NodeID, p map[string]any) (*types.Relationship, error) {
			return tx.AddRelationshipByID("LOAD", a, b, p)
		},
		updRel:  func(id types.RelID, p map[string]any) error { _, err := tx.UpdateRelationship(id, p); return err },
		updNode: func(id types.NodeID, p map[string]any) error { _, err := tx.UpdateNode(id, p); return err },
		delRel:  tx.DeleteRelationship,
		delNode: tx.DeleteNode,
		verIv: func(id types.RelID) error {
			cur, err := tx.GetRelationship(id)
			if err != nil {
				return err
			}
			vf, _, _ := cur.ValidRange()
			_, err = tx.SetRelVersionInterval(id, vf-types.Instant(3600_000), vf, map[string]any{"v": int64(77)})
			return err
		},
	}
}

func ftAloneAPI(g *graphpkg.Graph) ftAPI {
	return ftAPI{
		addNode: func(l []string, p map[string]any) (*types.Node, error) { return g.Nodes().Add(ftCtx, l, p) },
		addRel: func(a, b types.NodeID, p map[string]any) (*types.Relationship, error) {
			return g.Rels().AddByID(ftCtx, "LOAD", a, b, p)
		},
		updRel:  func(id types.RelID, p map[string]any) error { _, err := g.Rels().Update(ftCtx, id, p); return err },
		updNode: func(id types.NodeID, p map[string]any) error { _, err := g.Nodes().Update(ftCtx, id, p); return err },
		delRel:  func(id types.RelID) error { return g.Rels().Delete(ftCtx, id) },
		delNode: func(id types.NodeID) error { return g.Nodes().Delete(ftCtx, id) },
	}
}

// body runs the mutations of a unit over the reference shard and three days, with mid between them.
func (w *ftWorld) body(a ftAPI, mid func() error) error {
	n, err := a.addNode([]string{"File"}, map[string]any{"v": int64(1)})
	if err != nil {
		return fmt.Errorf("add node: %w", err)
	}
	r1, err := a.addRel(n.InternalID(), w.hub, map[string]any{"tkg_valid_from": ftDay(0, 9), "v": int64(1)})
	if err != nil {
		return fmt.Errorf("add rel day0: %w", err)
	}
	if err := a.updRel(w.relA, map[string]any{"v": int64(5)}); err != nil {
		return fmt.Errorf("update relA: %w", err)
	}
	if err := mid(); err != nil {
		return err
	}
	if err := a.updRel(r1.InternalID(), map[string]any{"v": int64(2)}); err != nil {
		return fmt.Errorf("update r1: %w", err)
	}
	if _, err := a.addRel(w.hub, n.InternalID(), map[string]any{"tkg_valid_from": ftDay(1, 9), "v": int64(1)}); err != nil {
		return fmt.Errorf("add rel day1: %w", err)
	}
	if err := a.delRel(w.relB); err != nil {
		return fmt.Errorf("delete relB: %w", err)
	}
	if err := a.updNode(w.peer, map[string]any{"v": int64(9)}); err != nil {
		return fmt.Errorf("update peer: %w", err)
	}
	if _, err := a.addNode([]string{"Signal"}, map[string]any{"tkg_valid_from": ftDay(2, 5), "v": int64(1)}); err != nil {
		return fmt.Errorf("add day node: %w", err)
	}
	if err := a.delNode(n.InternalID()); err != nil {
		return fmt.Errorf("cascade delete: %w", err)
	}
	m, err := a.addNode([]string{"Proc"}, map[string]any{"v": int64(3)})
	if err != nil {
		return fmt.Errorf("add node 2: %w", err)
	}
	if _, err := a.addRel(m.InternalID(), w.peer, map[string]any{"tkg_valid_from": ftDay(60, 1), "v": int64(1)}); err != nil {
		return fmt.Errorf("add rel hot: %w", err)
	}
	return nil
}

var errFTRollBack = errors.New("roll back")

// unit runs one kind of write; mid runs inside it where the kind allows, else just before it.
func (w *ftWorld) unit(kind string, mid func() error) error {
	switch kind {
	case "standalone":
		return w.body(ftAloneAPI(w.g), mid)
	case "transaction":
		return w.g.Tx().RunContext(ftCtx, func(tx *graphpkg.GraphTx) error { return w.body(ftTxAPI(tx), mid) })
	case "rollback":
		err := w.g.Tx().RunContext(ftCtx, func(tx *graphpkg.GraphTx) error {
			if err := w.body(ftTxAPI(tx), mid); err != nil {
				return err
			}
			return errFTRollBack
		})
		if errors.Is(err, errFTRollBack) {
			return nil
		}
		return fmt.Errorf("rollback: %v", err)
	case "batch":
		if err := mid(); err != nil {
			return err
		}
		return w.batch()
	case "import":
		if err := mid(); err != nil {
			return err
		}
		return w.importOne()
	case "standalone-in-tx", "standalone-in-rollback":
		err := w.g.Tx().RunContext(ftCtx, func(tx *graphpkg.GraphTx) error {
			if _, err := tx.UpdateNode(w.hub, map[string]any{"v": int64(1)}); err != nil {
				return err
			}
			if _, err := tx.AddRelationshipByID("LOAD", w.hub, w.peer, map[string]any{"tkg_valid_from": ftDay(0, 15), "v": int64(1)}); err != nil {
				return err
			}
			done := make(chan error, 1)
			go func() {
				if _, err := w.g.Nodes().Update(ftCtx, w.hub, map[string]any{"v": int64(2)}); err != nil {
					done <- err
					return
				}
				_, err := w.g.Rels().AddByID(ftCtx, "LOAD", w.peer, w.hub, map[string]any{"tkg_valid_from": ftDay(0, 16), "v": int64(2)})
				done <- err
			}()
			select {
			case err := <-done:
				if err != nil {
					return fmt.Errorf("standalone write in the open transaction: %w", err)
				}
			case <-time.After(3 * time.Second):
				return errors.New("standalone write waits for the transaction")
			}
			if err := mid(); err != nil {
				return err
			}
			if _, err := tx.UpdateRelationship(w.relA, map[string]any{"v": int64(7)}); err != nil {
				return err
			}
			if kind == "standalone-in-rollback" {
				return errFTRollBack
			}
			return nil
		})
		if kind == "standalone-in-rollback" && errors.Is(err, errFTRollBack) {
			return nil
		}
		return err
	}
	return fmt.Errorf("unknown kind %s", kind)
}

func (w *ftWorld) batch() error {
	res, err := w.g.Batch().Run(func(b *graphpkg.BatchBuilder) error {
		n1, err := b.AddNode([]string{"File"}, map[string]any{"v": int64(1)})
		if err != nil {
			return err
		}
		n2, err := b.AddNode([]string{"Proc"}, map[string]any{"v": int64(1)})
		if err != nil {
			return err
		}
		if _, err := b.AddRelationship("LOAD", n1, n2, map[string]any{"tkg_valid_from": ftDay(0, 11), "v": int64(1)}); err != nil {
			return err
		}
		if _, err := b.AddRelationship("LOAD", n2, n1, map[string]any{"tkg_valid_from": ftDay(1, 11), "v": int64(1)}); err != nil {
			return err
		}
		if err := b.UpdateRelationship(w.relA, map[string]any{"v": int64(5)}); err != nil {
			return err
		}
		if err := b.DeleteRelationship(w.relB); err != nil {
			return err
		}
		return b.UpdateNode(w.peer, map[string]any{"v": int64(9)})
	})
	if err != nil {
		return fmt.Errorf("batch: %w", err)
	}
	if res != nil && res.Failed != 0 {
		return fmt.Errorf("batch: %d failed: %v", res.Failed, res.Errors)
	}
	return nil
}

func (w *ftWorld) importOne() error {
	src, err := graphpkg.New(graphpkg.Config{SnowflakeNodeID: 3, UntimedValidStart: graphpkg.UntimedUnbounded, Store: memory.New()})
	if err != nil {
		return err
	}
	a, err := src.Nodes().Add(ftCtx, []string{"File"}, map[string]any{"v": int64(1)})
	if err != nil {
		return err
	}
	b, err := src.Nodes().Add(ftCtx, []string{"Proc"}, map[string]any{"v": int64(1)})
	if err != nil {
		return err
	}
	// The labels go in the order of the primary's registry, which an import requires.
	if _, err := src.Nodes().Add(ftCtx, []string{"Signal"}, map[string]any{"tkg_valid_from": ftDay(1, 13), "v": int64(1)}); err != nil {
		return err
	}
	if _, err := src.Rels().AddByID(ftCtx, "LOAD", a.InternalID(), b.InternalID(), map[string]any{"tkg_valid_from": ftDay(0, 13), "v": int64(1)}); err != nil {
		return err
	}
	if _, err := src.Nodes().Update(ftCtx, a.InternalID(), map[string]any{"v": int64(2)}); err != nil {
		return err
	}
	var buf bytes.Buffer
	if err := src.IO().Export(&buf); err != nil {
		return err
	}
	if err := w.g.IO().Import(&buf, graphio.ImportOptions{}); err != nil {
		return fmt.Errorf("import: %w", err)
	}
	return nil
}

// mid answers the column's event: what happens inside the unit.
func (w *ftWorld) mid(col string) func() error {
	switch col {
	case "nothing", "reopen", "crash-in", "crash-end":
		return func() error { return nil }
	case "idle-close":
		return func() error {
			w.ts.SetIdleTimeoutForTest(time.Nanosecond)
			time.Sleep(3 * time.Millisecond)
			w.ts.CloseIdleShardsForTest()
			w.ts.SetIdleTimeoutForTest(time.Hour)
			if h := w.ts.ShardAccessStats().ColdHandles; h.Writable+h.ReadOnly != 0 {
				return fmt.Errorf("the column did not happen: %d cold handles open after the idle close", h.Writable+h.ReadOnly)
			}
			return nil
		}
	case "cap-close":
		// Reads keep day 1 the newest, so the tick's cap pass (one cold handle may stay) closes day 0.
		return func() error {
			day0 := w.ts.EventShardsForTest()[w.shardNames()[0]]
			// The handle is read under the shard's lock: the tick closes it meanwhile.
			open := func() bool {
				day0.LockShardMuForTest()
				defer day0.UnlockShardMuForTest()
				return day0.Store() != nil
			}
			start := time.Now()
			for open() {
				if time.Since(start) > 1900*time.Millisecond {
					return errors.New("the column did not happen: the cap pass did not close day 0 before it was idle")
				}
				if _, err := w.g.Rels().Get(ftCtx, w.relB); err != nil {
					return err
				}
				time.Sleep(20 * time.Millisecond)
			}
			return nil
		}
	case "move":
		return func() error {
			name := w.shardNames()[0]
			if err := w.ts.MoveShard(ftCtx, name, "cold"); err != nil {
				return fmt.Errorf("the column did not happen: move %s: %v", name, err)
			}
			return nil
		}
	}
	return func() error { return fmt.Errorf("unknown column %s", col) }
}

func ftNodeHash(n *types.Node) string {
	if ig := n.Integrity(); ig != nil {
		return ig.Hash
	}
	return "?"
}

func ftRelHash(r *types.Relationship) string {
	if ig := r.Integrity(); ig != nil {
		return ig.Hash
	}
	return "?"
}

// ftPicture is the whole graph as sorted lines: nodes, relationships, their histories and both adjacency reads.
func ftPicture(g *graphpkg.Graph) (string, error) {
	ns, err := g.Nodes().All(storepkg.QueryOpts{})
	if err != nil {
		return "", err
	}
	rs, err := g.Rels().All(storepkg.QueryOpts{})
	if err != nil {
		return "", err
	}
	var lines []string
	for _, n := range ns {
		h, err := g.Nodes().History(n.InternalID())
		if err != nil {
			return "", err
		}
		var hh []string
		for _, v := range h {
			hh = append(hh, fmt.Sprintf("%d:%s", v.Version(), ftNodeHash(v)))
		}
		lines = append(lines, fmt.Sprintf("N %d v%d %v %s hist %v", n.InternalID().SnowflakeID(), n.Version(), n.PropertiesMap()["v"], ftNodeHash(n), hh))
		for _, in := range []bool{false, true} {
			read := g.Rels().Outgoing
			if in {
				read = g.Rels().Incoming
			}
			adj, err := read(n.InternalID(), "LOAD")
			if err != nil {
				return "", err
			}
			var ids []int64
			for _, r := range adj {
				ids = append(ids, int64(r.InternalID().SnowflakeID()))
			}
			slices.Sort(ids)
			lines = append(lines, fmt.Sprintf("A %d in=%v %v", n.InternalID().SnowflakeID(), in, ids))
		}
	}
	for _, r := range rs {
		h, err := g.Rels().History(r.InternalID())
		if err != nil {
			return "", err
		}
		var hh []string
		for _, v := range h {
			hh = append(hh, fmt.Sprintf("%d:%s", v.Version(), ftRelHash(v)))
		}
		lines = append(lines, fmt.Sprintf("R %d v%d %v %s hist %v", r.InternalID().SnowflakeID(), r.Version(), r.PropertiesMap()["v"], ftRelHash(r), hh))
	}
	slices.Sort(lines)
	return strings.Join(lines, "\n") + "\n", nil
}

func ftDiff(a, b string) string {
	al, bl := strings.Split(a, "\n"), strings.Split(b, "\n")
	var out []string
	for _, x := range al {
		if !slices.Contains(bl, x) {
			out = append(out, "only primary: "+x)
		}
	}
	for _, y := range bl {
		if !slices.Contains(al, y) {
			out = append(out, "only replica: "+y)
		}
	}
	if len(out) > 4 {
		out = append(out[:4], fmt.Sprintf("... %d more", len(out)-4))
	}
	return strings.Join(out, "; ")
}

func ftReplica(src *graphpkg.Graph) (*graphpkg.Graph, error) {
	g, err := graphpkg.New(graphpkg.Config{SnowflakeNodeID: 2, UntimedValidStart: graphpkg.UntimedUnbounded, Store: memory.New()})
	if err != nil {
		return nil, err
	}
	g.SetReplicationSource(src.Replication())
	return g, nil
}

func ftSame(g, rep *graphpkg.Graph, what string) error {
	p, err := ftPicture(g)
	if err != nil {
		return err
	}
	r, err := ftPicture(rep)
	if err != nil {
		return err
	}
	if p != r {
		return fmt.Errorf("%s differs: %s", what, ftDiff(p, r))
	}
	return nil
}

// ftFromZero builds a replica from the whole feed and compares it with the primary.
func ftFromZero(w *ftWorld) error {
	if err := w.flush(); err != nil {
		return fmt.Errorf("flush: %v", err)
	}
	recs, err := w.g.Replication().ChangeFeed(0, 0)
	if err != nil {
		return fmt.Errorf("feed: %v", err)
	}
	rep, err := ftReplica(w.g)
	if err != nil {
		return err
	}
	what := fmt.Sprintf("replica from 0 (%d records)", len(recs))
	if _, err := rep.Replication().ApplyChanges(recs); err != nil {
		return fmt.Errorf("%s: %v", what, err)
	}
	return ftSame(w.g, rep, what)
}

// ftCell runs one cell in dir and answers nil when the follower and the replica equal the primary.
func ftCell(store, kind, col, dir string) error {
	if strings.HasPrefix(col, "crash") {
		return ftCrashCell(store, kind, col, dir)
	}
	maxCold := 2
	if col == "cap-close" {
		maxCold = 1
	}
	w, err := ftOpen(store, dir, maxCold)
	if err != nil {
		return err
	}
	defer func() { _ = w.g.Close() }()
	if err := w.setup(); err != nil {
		return fmt.Errorf("setup: %v", err)
	}
	follower, err := ftReplica(w.g)
	if err != nil {
		return err
	}
	var cursor uint64
	follow := func(when string) error {
		if err := w.flush(); err != nil {
			return fmt.Errorf("%s: flush: %v", when, err)
		}
		recs, err := w.g.Replication().ChangeFeed(cursor, 0)
		if err != nil {
			return fmt.Errorf("%s: feed: %v", when, err)
		}
		if len(recs) > 0 {
			if _, err := follower.Replication().ApplyChanges(recs); err != nil {
				return fmt.Errorf("%s: follower (%d records): %v", when, len(recs), err)
			}
			cursor = recs[len(recs)-1].LSN
		}
		return ftSame(w.g, follower, when+": follower")
	}
	if err := follow("after setup"); err != nil {
		return err
	}
	if err := w.unit(kind, w.mid(col)); err != nil {
		return err
	}
	if err := follow("after the unit"); err != nil {
		return err
	}
	if err := ftFromZero(w); err != nil {
		return err
	}
	if col != "reopen" {
		return nil
	}
	if err := w.reopen(); err != nil {
		return fmt.Errorf("reopen: %v", err)
	}
	follower.SetReplicationSource(w.g.Replication())
	if err := ftFromZero(w); err != nil {
		return fmt.Errorf("after reopen: %v", err)
	}
	if err := w.g.Tx().RunContext(ftCtx, func(tx *graphpkg.GraphTx) error {
		_, err := tx.UpdateRelationship(w.relA, map[string]any{"v": int64(11)})
		return err
	}); err != nil {
		return fmt.Errorf("after reopen: %v", err)
	}
	return follow("after reopen and one more transaction")
}

const ftEnvChild = "RHO_FEED_TABLE_CHILD"

// ftCrashCell runs the unit in a child process that ends without Close, inside the unit after a flush
// (crash-in) or right after it (crash-end), then reopens the store and builds a replica from its feed.
func ftCrashCell(store, kind, col, dir string) error {
	cmd := exec.Command(os.Args[0], "-test.run=^TestChangeFeedClassTableChild$", "-test.count=1")
	cmd.Env = append(os.Environ(), ftEnvChild+"="+store+","+kind+","+col+","+dir)
	out, err := cmd.CombinedOutput()
	var ee *exec.ExitError
	if !errors.As(err, &ee) || ee.ExitCode() != 7 {
		return fmt.Errorf("the column did not happen: child: %v: %s", err, out)
	}
	w, err := ftOpen(store, dir, 2)
	if err != nil {
		return fmt.Errorf("reopen after the crash: %v", err)
	}
	defer func() { _ = w.g.Close() }()
	return ftFromZero(w)
}

// TestChangeFeedClassTableChild is the body of a crash cell; it runs only when a cell starts it.
func TestChangeFeedClassTableChild(t *testing.T) {
	spec := os.Getenv(ftEnvChild)
	if spec == "" {
		t.Skip("the child of a crash cell")
	}
	p := strings.Split(spec, ",")
	store, kind, col, dir := p[0], p[1], p[2], p[3]
	w, err := ftOpen(store, dir, 2)
	if err != nil {
		fmt.Println("child open:", err)
		os.Exit(1)
	}
	if err := w.setup(); err != nil {
		fmt.Println("child setup:", err)
		os.Exit(1)
	}
	mid := func() error {
		if col != "crash-in" {
			return nil
		}
		if err := w.flush(); err != nil {
			return err
		}
		os.Exit(7)
		return nil
	}
	if err := w.unit(kind, mid); err != nil {
		fmt.Println("child unit:", err)
		os.Exit(1)
	}
	if col == "crash-in" {
		fmt.Println("child: the unit has no inside")
		os.Exit(2)
	}
	if err := w.flush(); err != nil {
		fmt.Println("child flush:", err)
		os.Exit(1)
	}
	os.Exit(7)
}

// ftApplies answers why a cell does not apply, or "" when it does.
func ftApplies(store, kind, col string) string {
	switch col {
	case "idle-close", "cap-close", "move":
		if store != "tiered" {
			return "the store has no shard that closes or moves"
		}
	case "reopen", "crash-in", "crash-end":
		if store == "memory" {
			return "the memory store keeps nothing on disk"
		}
	}
	if col == "crash-in" && (kind == "batch" || kind == "import") {
		return "the unit is one call under the graph's write lock; a process cannot be stopped inside it"
	}
	return ""
}

// TestChangeFeedClassTable checks every cell: store, kind of write, event meanwhile.
func TestChangeFeedClassTable(t *testing.T) {
	testtier.Slow(t)
	for _, s := range []string{"memory", "badger", "sharded", "tiered"} {
		for _, k := range []string{"standalone", "transaction", "batch", "rollback", "import", "standalone-in-tx", "standalone-in-rollback"} {
			for _, c := range []string{"nothing", "idle-close", "cap-close", "move", "reopen", "crash-in", "crash-end"} {
				if ftApplies(s, k, c) != "" {
					continue
				}
				t.Run(s+"/"+k+"/"+c, func(t *testing.T) {
					if c != "cap-close" {
						t.Parallel() // the cap pass waits on the idle tick, so its cells run alone
					}
					if err := ftCell(s, k, c, t.TempDir()); err != nil {
						t.Error(err)
					}
				})
			}
		}
	}
}
