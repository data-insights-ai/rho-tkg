package tiered

import (
	"fmt"
	"path/filepath"

	snowflake "github.com/bds421/rho-snowflake-2026"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/generatedcreate"
	snowflakepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/snowflake"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// A window in several parts (Config.Parts). One badger store takes one flush at a time and badger writes it in one
// goroutine, so the writers of one window share one write pipe. With parts, a writer named by store.WithWriter mints
// its new event IDs with its part in the ID's node field (31 - part, as the window's first part mints at 31), and
// every door finds the shard of an ID from the ID alone: its window, then its part. A part is an event shard of its
// own, with the window of the first part, made at its first write and kept in the catalog with its number; it is
// warm (or cold, as its window), so the window's one hot shard stays the first part. The reference shard, the key
// index and its flusher, the registries, the write-buffer allowance stay one for all parts; the parts of a window
// share its caches' budget and its write buffer (partBuffer). A relationship whose start node is an event node lives
// with it, in the start node's part.

// writersPerPart is how many writers share a part.
const writersPerPart = 4

// maxParts bounds the parts: their node fields lie above the core's generators.
const maxParts = 24

// checkParts refuses a Config.Parts the store cannot keep.
func checkParts(cfg Config) error {
	switch {
	case cfg.Parts <= 1:
		return nil
	case cfg.Parts > maxParts:
		return fmt.Errorf("graph: Config.Parts %d exceeds %d", cfg.Parts, maxParts)
	case !cfg.MintAtValidFrom:
		return fmt.Errorf("graph: Config.Parts needs MintAtValidFrom")
	}
	return nil
}

// idField is the node field of a raw ID.
func idField(raw snowflake.ID) int64 { return int64(raw) >> vtNodeShift & (1<<5 - 1) }

// partField is the node field part's IDs carry.
func partField(part int) int64 { return int64(vtField - part) }

// partOfID is the part raw was minted in; 0 for an ID minted outside the parts' fields.
func (ts *Store) partOfID(raw snowflake.ID) int {
	if ts.parts <= 1 {
		return 0
	}
	if p := int(vtField - idField(raw)); p > 0 && p < ts.parts {
		return p
	}
	return 0
}

// partOfWriter is the part writer writes into.
func (ts *Store) partOfWriter(writer int) int {
	if ts.parts <= 1 || writer <= 0 {
		return 0
	}
	return (writer / writersPerPart) % ts.parts
}

// Parts is generatedcreate.PartMintCapability: the most parts a window is written in.
func (ts *Store) Parts() int { return max(ts.parts, 1) }

// MintNodeIDForWriter is MintNodeIDAt in writer's part.
func (ts *Store) MintNodeIDForWriter(writer int, primaryLabel uint16, at types.Instant, set bool) (types.NodeID, bool, error) {
	if err := ts.checkOpen(); err != nil {
		return 0, false, err
	}
	if !ts.calendar || ts.ontology.ClassifyByToken(primaryLabel) == ClassReference {
		return 0, false, nil
	}
	id, err := ts.mintAt(ts.validInstant(at, set), nil, ts.partOfWriter(writer))
	return types.NodeID(id), err == nil, err
}

// MintRelIDForWriter is MintRelIDAt (ends nil) or MintRelIDAtEnds in writer's part.
func (ts *Store) MintRelIDForWriter(writer int, start types.NodeID, ends *generatedcreate.RelEnds, at types.Instant, set bool) (types.RelID, bool, error) {
	if err := ts.checkOpen(); err != nil {
		return 0, false, err
	}
	if !ts.calendar {
		return 0, false, nil
	}
	startRef := ends != nil && ends.StartRef
	if ends == nil || !ends.StartRef {
		raw := start.SnowflakeID()
		archive := ts.refArchive.Load()
		startRef = ts.refShard.HasNodeID(raw) || (archive != nil && archive.HasNodeID(raw))
	}
	return ts.mintRelID(start, startRef, at, set, ts.partOfWriter(writer))
}

var _ generatedcreate.PartMintCapability = (*Store)(nil)

// partOfShardLocked is es's part p of its window, es itself for p 0, nil when the part is not made. Caller holds
// ts.mu.
func partOfShardLocked(es *EventShard, p int) *EventShard {
	if p == 0 || es == nil {
		return es
	}
	if p < len(es.parts) {
		return es.parts[p]
	}
	return nil
}

// attachPartsLocked hangs every part > 0 on its window's first part, which idx (the first parts, sorted by start)
// holds. Caller holds ts.mu.Lock.
func (ts *Store) attachPartsLocked(idx []*EventShard) {
	if ts.parts <= 1 {
		return
	}
	for _, es := range idx {
		es.parts = nil
	}
	for _, es := range ts.eventShards {
		if es.part == 0 {
			continue
		}
		es.owner = nil
		first := shardWindowFor(idx, es.timeStart)
		if first == nil || !first.timeStart.Equal(es.timeStart) {
			continue // a part whose first part is gone: reads still reach it through the catalog's shards
		}
		if len(first.parts) <= es.part {
			first.parts = append(first.parts, make([]*EventShard, es.part+1-len(first.parts))...)
		}
		first.parts[es.part] = es
		es.owner = first
	}
}

// ensurePartShard makes the part of raw's window that raw was minted in, after its window's first part exists
// (ensureWindowShard).
func (ts *Store) ensurePartShard(raw snowflake.ID) error {
	p := ts.partOfID(raw)
	if p == 0 {
		return nil
	}
	created := snowflakepkg.Layout.CreatedAt(raw)
	ts.mu.RLock()
	first := shardWindowFor(ts.shardIndex, created)
	made := first != nil && partOfShardLocked(first, p) != nil
	ts.mu.RUnlock()
	if made || first == nil {
		return nil
	}
	releaseLifecycle, err := ts.beginSequentialStoreWideOperation()
	if err != nil {
		return err
	}
	defer releaseLifecycle()
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if err := ts.checkOpen(); err != nil {
		return err
	}
	if err := ts.backgroundError(); err != nil {
		return err
	}
	first = shardWindowFor(ts.shardIndex, created)
	if first == nil || partOfShardLocked(first, p) != nil {
		return nil
	}
	return ts.makePartShardLocked(first, p)
}

// makePartShardLocked makes part p of first's window: warm, or cold with a cold window, saving the catalog before
// the topology changes. Caller holds ts.mu.Lock.
func (ts *Store) makePartShardLocked(first *EventShard, p int) error {
	if err := ts.checkWritable(); err != nil {
		return err
	}
	name := fmt.Sprintf("%s.p%02d", first.name, p)
	if ts.eventShardNameTakenLocked(name) {
		name = fmt.Sprintf("%s-%d", name, first.timeStart.UnixMilli())
	}
	dir := name
	if !ts.inMemory {
		dir = filepath.Join("events", name)
	}
	tier := TierWarm
	if first.currentTier() == TierCold {
		tier = TierCold
	}
	store, err := ts.openNewEventShard(name, dir, tier)
	if err != nil {
		return err
	}
	snapshot := ts.catalog.snapshotShards()
	ts.catalog.AddShard(ShardEntry{Name: name, Kind: ShardEvent, Tier: tier, Path: dir, TimeStart: first.timeStart, TimeEnd: first.timeEnd, Part: p, Recover: !ts.inMemory})
	if !ts.inMemory {
		if err := ts.catalog.Save(); err != nil {
			ts.catalog.restoreShards(snapshot)
			ts.discardNewEventShard(store, name, dir)
			return fmt.Errorf("graph: save catalog after making part %d of shard %s: %w", p, first.name, err)
		}
	}
	es := &EventShard{name: name, part: p, store: store, tier: tier, timeStart: first.timeStart, timeEnd: first.timeEnd, readOnly: true, path: dir}
	es.initTier(tier)
	ts.eventShards[name] = es
	ts.reindexShardsLocked()
	if tier == TierCold {
		es.shardMu.Lock()
		es.countColdStoreLocked(ts)
		es.shardMu.Unlock()
		freeColdRelTemporalIndexes(store, name)
		if !ts.holdMadeShard(first.timeStart.UnixMilli(), es) {
			ts.sweepPend(es)
		}
	}
	return nil
}

// partBuffer gives a writable open of a part of a day its share of the day's write buffer: the memtable divided by
// Parts, at least 1 MB, with a value threshold of at most 14 % of it (badger takes at most 15 %).
func (ts *Store) partBuffer(name string, cfg BadgerStoreConfig) BadgerStoreConfig {
	if ts.parts <= 1 || cfg.ReadOnly || blockCacheKind(name) != ShardEvent {
		return cfg
	}
	size := max(hotMemTableSize(cfg.MemTableSize)/int64(ts.parts), minPartBuffer)
	cfg.MemTableSize = size
	if limit := size * 14 / 100; cfg.ValueThreshold == 0 || cfg.ValueThreshold > limit {
		cfg.ValueThreshold = limit
	}
	return cfg
}

// minPartBuffer is the smallest memtable of a part (badger's floor with a value threshold).
const minPartBuffer = 1 << 20

// dayShardRef is how a day entry names es: its window's start in milliseconds, its part above them.
func dayShardRef(es *EventShard) int64 {
	return es.timeStart.UnixMilli() | int64(es.part)<<dayShardPartShift
}

// splitDayShardRef is the window start and the part a day entry's shard names.
func splitDayShardRef(ref int64) (ms int64, part int) {
	return ref & (1<<dayShardPartShift - 1), int(ref >> dayShardPartShift)
}

// dayShardPartShift places a part above every window start in milliseconds (2^48 ms is past the year 10000).
const dayShardPartShift = 48
