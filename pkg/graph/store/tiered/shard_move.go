package tiered

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// The mover (ADR-0012, SHARD step 4): a closed event shard is copied file by
// file into <volume>/events/<name>.moving-<nonce>, renamed to
// <volume>/events/<name>, the catalog saved with the new volume (the commit
// point), then the source removed; files and directories are fsynced before
// each next step. A crash before the catalog save leaves the shard where it
// was, one from it on leaves it on the new volume; the copy the catalog does
// not name is removed at the next open (removeMoveOrphans).

// moveGateWait bounds a move's wait for the shard's pins; the idle sweep
// tries a refused move again on a later tick.
const moveGateWait = 2 * time.Second

// moveChunk is the copy buffer; an all-zero chunk is skipped, so a sparse
// file stays sparse on the new volume.
const moveChunk = 1 << 20

// MoveShard moves the event shard name to volume (hot, warm or cold). Its gate
// closes once no pin is held on the shard; while pins are held it waits with
// the gate open, at most moveGateWait, and then refuses. While it moves, the
// shard's writers wait and its readers read the source (DurableFlush and the
// listing do not wait); an open shard closes (its close flushes and syncs it),
// moves, and a warm one reopens from the new volume. A shard already on volume
// is left alone. ctx, or Close, cancels a move before its catalog save and
// leaves the shard where it was.
func (ts *Store) MoveShard(ctx context.Context, name, volume string) error {
	if err := ts.checkWritable(); err != nil {
		return err
	}
	vol, ok := parseVolume(volume)
	if !ok {
		return fmt.Errorf("graph: MoveShard: %q is not a volume (hot, warm or cold)", volume)
	}
	if ts.inMemory {
		return fmt.Errorf("graph: MoveShard: an in-memory store has no volumes")
	}
	dstRoot, ok := ts.volumeDir(vol)
	if !ok {
		return fmt.Errorf("graph: MoveShard: volume %s, which the config does not map (Config.WarmDir, Config.ColdDir)", volumeName(vol))
	}
	release, err := ts.beginSequentialStoreWideOperation()
	if err != nil {
		return err
	}
	defer release()

	return ts.moveShard(ctx, name, vol, dstRoot, moveGateWait)
}

// moveShard is the shared move path for MoveShard and a calendar promotion.
// The caller owns the sequential lifecycle operation, but no ts.mu lock:
// pinned readers must be able to finish while the move waits for them. bound
// limits that wait (0: none, for a promotion, which a create door runs).
func (ts *Store) moveShard(ctx context.Context, name, vol, dstRoot string, bound time.Duration) error {
	ts.mu.RLock()
	es := ts.eventShards[name]
	hot := es != nil && es == ts.hotShard
	ts.mu.RUnlock()
	if es == nil {
		return fmt.Errorf("graph: MoveShard: no event shard %q", name)
	}
	if hot {
		return fmt.Errorf("graph: MoveShard: %q is the hot shard, which stays on the hot volume", name)
	}

	gate := newGateWait(0, true, true)
	deadline := time.Now().Add(bound)
	if bound == 0 {
		deadline = time.Time{}
	}
	if err := es.awaitGate(gate, ts.gateStop(ctx, deadline)); err != nil {
		return fmt.Errorf("graph: MoveShard: %s: %w", name, err)
	}
	done := gate.done
	defer func() {
		es.shardMu.Lock()
		ts.endHandleGateLocked(es, done) // the reopened handle takes a registry set during the move
		es.shardMu.Unlock()
	}()

	entry, ok := ts.catalog.GetShard(name)
	if !ok {
		return fmt.Errorf("graph: MoveShard: no event shard %q", name)
	}
	if entry.Volume == vol {
		return nil
	}
	if err := ts.moveFaultAt("gated"); err != nil {
		return err
	}
	if err := ts.closeForMove(ctx, es); err != nil {
		ts.endMoveRead(es)
		return err
	}
	ts.openMoveRead(es)
	err := ts.moveClosedShard(ctx, es.name, es.path, vol, dstRoot, func() { ts.endMoveRead(es) })
	ts.endMoveRead(es) // a move that stopped before its source removal
	if es.currentTier() != TierCold {
		if !ts.closing.Load() {
			return errors.Join(err, ts.reopenMovedShard(es))
		}
		// Not reopened: cold in memory (the catalog keeps warm), so until
		// Close marks the store closed an access takes the locked path,
		// which opens the shard, not the warm fast path with no store.
		es.shardMu.Lock()
		es.setTier(TierCold)
		es.shardMu.Unlock()
	}
	return err
}

// closeForMove closes es's store. Its gate closed with no pin held, so the
// only pins it waits for are those of checkoutOpenStoreForRead, which never
// wait for a gate. A cold shard's counts are sealed first, as on its idle close.
func (ts *Store) closeForMove(ctx context.Context, es *EventShard) error {
	for {
		es.shardMu.Lock()
		if es.activeReqs.Load() == 0 {
			break
		}
		es.shardMu.Unlock()
		if err := ts.moveCancelled(ctx); err != nil {
			return err
		}
		time.Sleep(time.Millisecond)
	}
	defer es.shardMu.Unlock()
	if es.store == nil {
		return nil
	}
	sealed := es.currentTier() == TierCold && es.snapshotCountsLocked(ts)
	err := es.closeStoreLocked(ts, "MoveShard: close shard")
	if err != nil {
		// Detached and fenced, nothing moves: a warm shard is cold in memory
		// so its next access opens it (MoveShard's own pattern).
		es.coldInMemoryLocked()
	}
	if sealed {
		ts.saveCatalogBestEffort("seal shard counts on a move")
	}
	return err
}

// openMoveRead opens a read-only handle on the closed source of a moving
// shard for its readers (MOVEREAD): they pin it during the copy instead of
// waiting for the move, and writers still wait. A handle that does not open
// leaves readers waiting, as before.
func (ts *Store) openMoveRead(es *EventShard) {
	store, err := ts.newShardStore(ts.shardCfg(es.path, true, es.currentTier() == TierCold))
	es.shardMu.Lock()
	defer es.shardMu.Unlock()
	if err != nil {
		slog.Warn("tiered: no read-only handle on a moving shard; its reads wait for the move", "shard", es.name, "err", err)
	} else {
		es.moveRead = store
	}
	if es.moveReadReady != nil {
		close(es.moveReadReady)
		if es.moveRead == nil {
			es.moveReadReady = nil // the woken readers wait for the move's end
		}
	}
}

// endMoveRead stops reads from the source of a moving shard: readers keep its
// read-only handle until none holds it, since a holder may ask for it again;
// then it is withdrawn, new readers wait for the move, and it closes, so the
// source can be removed or reopened writable. Idempotent.
func (ts *Store) endMoveRead(es *EventShard) {
	var ro *BadgerStore
	for {
		es.shardMu.Lock()
		if es.moveRead == nil {
			es.moveReadReady = nil
			es.shardMu.Unlock()
			return
		}
		if es.activeReqs.Load() == 0 {
			ro = es.moveRead
			es.moveRead, es.moveReadReady = nil, nil
			es.shardMu.Unlock()
			break
		}
		es.shardMu.Unlock()
		time.Sleep(gatePoll)
	}
	if err := ro.Close(); err != nil {
		slog.Warn("tiered: close a moving shard's read-only handle", "shard", es.name, "err", err)
	}
}

// waitMoveForReadLocked is waitMoveLocked for a reader: while a move copies
// the shard it pins the read-only handle on the source instead (ok true, with
// its release); otherwise it returns once no move runs. Caller holds
// es.shardMu, which it holds again on return.
func (es *EventShard) waitMoveForReadLocked() (*BadgerStore, func(), bool) {
	for es.moveDone != nil {
		if es.moveRead != nil {
			es.pin()
			es.lastAccess.Store(time.Now().UnixMilli())
			return es.moveRead, es.unpin, true
		}
		done, ready := es.moveDone, es.moveReadReady
		es.shardMu.Unlock()
		select {
		case <-done:
		case <-ready: // nil outside the copy: wait for the move's end
		}
		es.shardMu.Lock()
	}
	return nil, nil, false
}

// reopenMovedShard reopens a warm shard after its move from the volume the
// catalog names. Its indexes reopen with it (they are persisted in the
// shard); an index fan-out that ran during the move waited on the gate and
// applies itself to the reopened store (applying the tracked temporal
// indexes here would deadlock with it on tempIdxMu). A shard that does not
// reopen is demoted to cold, so its reads open it and report why.
func (ts *Store) reopenMovedShard(es *EventShard) error {
	store, err := ts.openBadgerStoreWithRecovery(es.path)
	es.shardMu.Lock()
	defer es.shardMu.Unlock()
	if err != nil {
		es.setTier(TierCold)
		ts.catalog.UpdateShardTier(es.name, TierCold)
		ts.saveCatalogBestEffort("demote a moved shard that did not reopen")
		slog.Error("tiered: moved shard did not reopen; demoted to cold", "shard", es.name, "err", err)
		return fmt.Errorf("graph: MoveShard: reopen shard %s: %w", es.name, err)
	}
	es.setStoreLocked(ts, store)
	return nil
}

// waitMoveLocked returns once no move of es is running. Caller holds
// es.shardMu, which it holds again on return; every open of a closed shard
// calls it first.
func (es *EventShard) waitMoveLocked() {
	for es.moveDone != nil {
		done := es.moveDone
		es.shardMu.Unlock()
		<-done
		es.shardMu.Lock()
	}
}

// moveClosedShard runs the move of the closed shard name, at rel under its
// volume root; the caller holds its move gate (an event shard) or its
// directory lock (MoveShardOffline). beforeRemove, when set, runs after the
// catalog save and before the source is removed (the end of reads from it).
func (ts *Store) moveClosedShard(ctx context.Context, name, rel, vol, dstRoot string, beforeRemove func()) error {
	if _, err := os.Stat(dstRoot); err != nil {
		return fmt.Errorf("graph: MoveShard: volume directory %s: %w", dstRoot, err)
	}
	src := ts.shardDir(rel)
	dst := filepath.Join(dstRoot, rel)
	if err := os.MkdirAll(filepath.Dir(dst), 0o750); err != nil {
		return fmt.Errorf("graph: MoveShard: %w", err)
	}
	if err := syncDir(dstRoot); err != nil {
		return err
	}
	// A copy already there is not the shard's (the catalog names another
	// volume): one left by a move that crashed before its catalog save.
	if err := os.RemoveAll(dst); err != nil {
		return fmt.Errorf("graph: MoveShard: remove stale copy: %w", err)
	}
	nonce := make([]byte, 8)
	if _, err := rand.Read(nonce); err != nil {
		return fmt.Errorf("graph: MoveShard: %w", err)
	}
	tmp := dst + ".moving-" + hex.EncodeToString(nonce)
	if err := ts.copyShardDir(ctx, src, tmp); err != nil {
		return errors.Join(err, os.RemoveAll(tmp))
	}
	if err := ts.moveFaultAt("copied"); err != nil {
		return err
	}
	if err := os.Rename(tmp, dst); err != nil {
		return errors.Join(fmt.Errorf("graph: MoveShard: %w", err), os.RemoveAll(tmp))
	}
	if err := syncDir(filepath.Dir(dst)); err != nil {
		return errors.Join(err, os.RemoveAll(dst))
	}
	if err := ts.moveFaultAt("renamed"); err != nil {
		return err
	}
	snapshot := ts.catalog.snapshotShards()
	if !ts.catalog.UpdateShardVolume(name, vol) {
		return errors.Join(fmt.Errorf("graph: MoveShard: shard %q left the catalog during the move", name), os.RemoveAll(dst))
	}
	if err := ts.catalog.Save(); err != nil {
		ts.catalog.restoreShards(snapshot)
		return errors.Join(fmt.Errorf("graph: MoveShard: save catalog: %w", err), os.RemoveAll(dst))
	}
	if err := ts.moveFaultAt("saved"); err != nil {
		return err
	}
	// Committed: the source is now an orphan; one left here goes at the next open.
	if beforeRemove != nil {
		beforeRemove()
	}
	if err := os.RemoveAll(src); err != nil {
		slog.Warn("tiered: moved shard's old copy not removed", "shard", name, "dir", src, "err", err)
	} else if err := syncDir(filepath.Dir(src)); err != nil {
		slog.Warn("tiered: moved shard's old directory removal not synced", "shard", name, "err", err)
	}
	return ts.moveFaultAt("removed")
}

// moveCancelled is ctx's error, or ErrStoreClosed once Close has begun.
func (ts *Store) moveCancelled(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if ts.closing.Load() {
		return ErrStoreClosed
	}
	return nil
}

// setMoveFault sets the move fault hook (nil clears it); moveFaultAt reads it
// once per step, so a test may set it while the idle loop moves a shard.
func (ts *Store) setMoveFault(fault func(step string) error) {
	if fault == nil {
		ts.moveFault.Store(nil)
		return
	}
	ts.moveFault.Store(&fault)
}

func (ts *Store) moveFaultAt(step string) error {
	if f := ts.moveFault.Load(); f != nil {
		return (*f)(step)
	}
	return nil
}

// copyShardDir copies src's tree to dst (which must not exist), byte for
// byte, and fsyncs every file and directory it makes.
func (ts *Store) copyShardDir(ctx context.Context, src, dst string) error {
	var dirs []string
	err := filepath.WalkDir(src, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, p)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		switch {
		case d.IsDir():
			if err := os.Mkdir(target, 0o750); err != nil {
				return err
			}
			dirs = append(dirs, target)
			return nil
		case d.Type().IsRegular():
			return ts.copyShardFile(ctx, p, target)
		}
		return fmt.Errorf("%s is not a regular file or directory", p)
	})
	if err != nil {
		return fmt.Errorf("graph: MoveShard: copy: %w", err)
	}
	for i := len(dirs) - 1; i >= 0; i-- {
		if err := syncDir(dirs[i]); err != nil {
			return err
		}
	}
	return nil
}

func (ts *Store) copyShardFile(ctx context.Context, src, dst string) (err error) {
	in, err := os.Open(src) // #nosec G304 -- a shard file under a configured volume
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	info, err := in.Stat()
	if err != nil {
		return err
	}
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, info.Mode().Perm()) // #nosec G304 -- the move's own copy
	if err != nil {
		return err
	}
	defer func() {
		if cerr := out.Close(); err == nil {
			err = cerr
		}
	}()
	buf := make([]byte, moveChunk)
	for {
		if err := ts.moveCancelled(ctx); err != nil {
			return err
		}
		n, rerr := io.ReadFull(in, buf)
		if n > 0 {
			if allZero(buf[:n]) {
				_, err = out.Seek(int64(n), io.SeekCurrent)
			} else {
				_, err = out.Write(buf[:n])
			}
			if err != nil {
				return err
			}
		}
		if errors.Is(rerr, io.EOF) || errors.Is(rerr, io.ErrUnexpectedEOF) {
			break
		}
		if rerr != nil {
			return rerr
		}
	}
	if err := out.Truncate(info.Size()); err != nil { // a trailing hole
		return err
	}
	return out.Sync()
}

func allZero(b []byte) bool {
	for _, c := range b {
		if c != 0 {
			return false
		}
	}
	return true
}

func syncDir(dir string) error {
	d, err := os.Open(dir) // #nosec G304 -- a directory under a configured volume
	if err != nil {
		return fmt.Errorf("graph: sync dir %s: %w", dir, err)
	}
	err = d.Sync()
	if cerr := d.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return fmt.Errorf("graph: sync dir %s: %w", dir, err)
	}
	return nil
}

// removeMoveOrphans removes, at open, what a crashed move left: copies being
// made (*.moving-*) and a copy of an event shard on a volume its catalog
// entry does not name, once the named copy is there. It never fails the
// store: what it cannot remove it logs.
func (ts *Store) removeMoveOrphans() {
	for _, v := range []string{"", VolumeWarm, VolumeCold} {
		root, ok := ts.volumeDir(v)
		if !ok {
			continue
		}
		ts.removeOrphansIn(v, root, "events", nil)
		ts.removeOrphansIn(v, root, "", []string{"reference", "archive"})
	}
}

// removeOrphansIn removes the move orphans in root/sub on volume v: every
// copy being made, and every shard copy whose catalog entry names another
// volume where its copy is. only, when set, limits it to those shards (a
// volume root holds other directories).
func (ts *Store) removeOrphansIn(v, root, sub string, only []string) {
	dir := filepath.Join(root, sub)
	ents, err := os.ReadDir(dir)
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			slog.Warn("tiered: move orphans not checked", "dir", dir, "err", err)
		}
		return
	}
	for _, e := range ents {
		name := e.Name()
		shard, _, moving := strings.Cut(name, ".moving-")
		if only != nil && !slices.Contains(only, shard) {
			continue
		}
		if !moving {
			entry, ok := ts.catalog.GetShard(name)
			if !ok || entry.Volume == v || ts.shardRel(entry) != filepath.Join(sub, name) {
				continue
			}
			named, _ := ts.volumeDir(entry.Volume)
			if _, err := os.Stat(filepath.Join(named, filepath.Join(sub, name))); err != nil {
				slog.Warn("tiered: shard copy kept: the copy its catalog entry names is not there", "shard", name, "kept", filepath.Join(dir, name), "err", err)
				continue
			}
		}
		if err := os.RemoveAll(filepath.Join(dir, name)); err != nil {
			slog.Warn("tiered: move orphan not removed", "dir", filepath.Join(dir, name), "err", err)
		}
	}
}

// shardRel is the directory of a catalog entry's shard under its volume
// root: the reference shard's and the archive's are fixed (the reference
// entry's Path is a label, "data/reference"), an event shard's is its Path.
func (ts *Store) shardRel(e *ShardEntry) string {
	switch e.Kind {
	case ShardReference:
		return "reference"
	case ShardArchive:
		return "archive"
	}
	return e.Path
}

// volumeRank orders the catalog volumes from fast to slow.
func volumeRank(v string) int {
	switch v {
	case VolumeWarm:
		return 1
	case VolumeCold:
		return 2
	}
	return 0
}

// sweepVolume is the catalog volume the idle sweep moves a shard of tier to:
// the tier's own, or the next faster one the config maps (a cold shard goes
// to warm when only WarmDir is set); a hot shard stays on hot.
func (ts *Store) sweepVolume(tier ShardTier) string {
	switch {
	case tier == TierCold && ts.coldDir != "":
		return VolumeCold
	case tier != TierHot && ts.warmDir != "":
		return VolumeWarm
	}
	return ""
}

// sweepMoveOne is the idle sweep's move (ADR-0012): of the event shards on a
// faster volume than their tier's, it moves the one whose last failed move is
// oldest (one never failed first), then the oldest, a step down to
// sweepVolume; a shard on a slower volume (moved there by hand) stays. A
// failed move is logged and retried on a later tick, never recorded as the
// store's background error.
func (ts *Store) sweepMoveOne() {
	if ts.inMemory {
		return
	}
	var (
		pick   *EventShard
		target string
	)
	ts.mu.RLock()
	for _, entry := range ts.catalog.EventShards() {
		vol := ts.sweepVolume(entry.Tier)
		es := ts.eventShards[entry.Name]
		if es == nil || volumeRank(vol) <= volumeRank(entry.Volume) {
			continue
		}
		if pick == nil || es.moveFailedAt.Load() < pick.moveFailedAt.Load() ||
			es.moveFailedAt.Load() == pick.moveFailedAt.Load() && es.timeStart.Before(pick.timeStart) {
			pick, target = es, vol
		}
	}
	ts.mu.RUnlock()
	if pick == nil {
		return
	}
	if err := ts.MoveShard(context.Background(), pick.name, target); err != nil {
		pick.moveFailedAt.Store(time.Now().UnixNano())
		slog.Error("graph: idle sweep: move shard (retried on a later tick)", "shard", pick.name, "volume", target, "error", err)
	}
}
