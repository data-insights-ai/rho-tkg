package tiered

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	snowflake "github.com/bds421/rho-snowflake-2026"
	badger "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store/badger"
)

// ShardKind describes the functional role of a shard.
type ShardKind string

const (
	// ShardReference holds long-lived reference entities (e.g., Case, User).
	ShardReference ShardKind = "reference"
	// ShardEvent holds time-windowed event entities (e.g., Signal, Alert).
	ShardEvent ShardKind = "event"
	// ShardArchive holds archived reference entities (closed cases).
	ShardArchive ShardKind = "archive"
)

// ShardTier describes the temperature/lifecycle stage of an event shard.
type ShardTier string

const (
	// TierHot is the current write-active shard.
	TierHot ShardTier = "hot"
	// TierWarm is a recently rotated shard (still frequently queried).
	TierWarm ShardTier = "warm"
	// TierCold is an older shard (infrequently accessed, may be lazily opened).
	TierCold ShardTier = "cold"
)

// ShardEntry describes a single shard in the catalog.
type ShardEntry struct {
	Name string    `json:"name"`
	Kind ShardKind `json:"kind"`
	Tier ShardTier `json:"tier"`
	Path string    `json:"path"`
	// Volume is where the shard's directory lives (ADR-0012): "" = hot
	// (DataDir), VolumeWarm or VolumeCold, resolved through the config.
	Volume    string    `json:"volume,omitempty"`
	TimeStart time.Time `json:"time_start,omitempty"`
	TimeEnd   time.Time `json:"time_end,omitempty"`
	// Part is the shard's part of its window (Config.Parts); 0 the window's first, which the others hang on.
	Part        int      `json:"part,omitempty"`
	Labels      []string `json:"labels"`
	RelTypes    []string `json:"rel_types"`
	ApproxNodes int      `json:"approx_nodes"`
	ApproxRels  int      `json:"approx_rels"`
	Verified    bool     `json:"verified"`

	// CountsSealed marks ApproxNodes/ApproxRels and the two maps below as
	// EXACT and FINAL for a shard that can no longer change: a closed shard
	// cannot be written to, because every write path opens it first.
	//
	// It exists so a count is computed once in the life of a shard rather than
	// once per process. Without it, every start reopened every cold shard the
	// first time anything asked for a total — for numbers that had been fixed
	// since the shard's window closed, sometimes months earlier.
	CountsSealed bool `json:"counts_sealed,omitempty"`
	// NodeCountsByLabel and RelCountsByType are keyed by TOKEN, rendered in
	// decimal, because JSON object keys must be strings. Tokens are safe to
	// persist: the label and rel-type registries are themselves persisted and
	// validated at open, so a token means the same thing across restarts.
	NodeCountsByLabel map[string]int `json:"node_counts_by_label,omitempty"`
	RelCountsByType   map[string]int `json:"rel_counts_by_type,omitempty"`
	// NoRows marks a sealed shard that held no row when it closed. Fan-out reads
	// skip it. Cleared, and saved, before the shard opens for writing.
	NoRows bool `json:"no_rows,omitempty"`
	// RelIDs marks a sealed shard whose relationship ID range is recorded:
	// RelIDLo..RelIDHi spans every relationship ID it holds a current or
	// history row of, and RelIDNone says it holds none. By-ID reads of a
	// relationship outside it skip the shard. Cleared with the seal.
	RelIDs    bool  `json:"rel_ids,omitempty"`
	RelIDNone bool  `json:"rel_id_none,omitempty"`
	RelIDLo   int64 `json:"rel_id_lo,omitempty"`
	RelIDHi   int64 `json:"rel_id_hi,omitempty"`
	// RelHull is a sealed shard's recorded valid hull of its current and
	// history relationship rows (VALIDSTART, VALIDEND; badger.RelValidHull: the
	// span of their starts and the latest end per type). A relationship read
	// with a valid-time window or a valid-start filter leaves out a shard whose
	// hull proves no row answers it (EventShard.sealedWithoutRelFor). nil: not
	// recorded (an entry sealed before it, or a store that did not know it), and
	// the shard is read. Cleared with the seal.
	RelHull *badger.RelValidHull `json:"rel_hull,omitempty"`
	// LogLSN is the highest change-log LSN a sealed shard holds (0: none); a
	// feed pull after it leaves the shard out. nil: not recorded.
	LogLSN *uint64 `json:"log_lsn,omitempty"`
	// FormerLabelsKnown marks a sealed shard whose FormerLabels (label tokens
	// it holds former members of) were recorded; the label membership
	// enumerations skip it for any other token. Cleared with the seal.
	FormerLabelsKnown bool     `json:"former_labels_known,omitempty"`
	FormerLabels      []uint16 `json:"former_labels,omitempty"`
	// Recover marks a shard whose directory may hold what only a writable open
	// recovers: an unclean WAL, or no close header at its newest version (a
	// read-only open, a metered read's, refuses both). A new hot or window
	// shard's entry carries it from its first save (the shard's directory is
	// made and opened just before that save; a kill between leaves a directory
	// the catalog does not name, which no reader opens). New sets and saves it
	// on the hot and warm shards it opens before they open
	// (markWritableAtOpen); a cold shard's writable open sets and saves it
	// before the open (unsealForWriteLocked). A hot or warm shard keeps it
	// while it runs, so a demotion needs no mark of its own. A writable
	// handle's close that wrote its close image clears it, a cold shard's at
	// run time and every shard's at Store.Close (noteCloseLocked). A metered
	// read's open of a closed cold shard that succeeds clears it too, in
	// memory (that open refuses every directory that needs a writable one:
	// openColdReadOnlyLocked); one refused for a repair sets it in memory
	// (sweepOweRepairLocked). New settles the cold shards that
	// carry it before it returns, and no other (settleMarkedAtOpen).
	Recover bool `json:"recover,omitempty"`

	// sealGen counts the entry's seals and unseals in this process (not
	// saved): two copies of an entry carry the same seal only if it is equal
	// (keepDerived).
	sealGen uint64
}

// settled reports that the entry of a closed cold shard holds the shard's
// whole derived state: no recovery owed, its counts sealed, and its
// former-label set recorded unless it holds no row (every fan-out drops such
// a shard). A settled shard refuses no metered open and is answered or
// skipped from its seal; a closed cold shard that is not settled is owed to
// the handle sweep (handle_sweep.go).
func (e ShardEntry) settled() bool {
	return !e.Recover && e.CountsSealed && (e.NoRows || e.FormerLabelsKnown)
}

// keepDerived overwrites e's derived state (the recovery mark, the seal and
// what the seal records) with cur's. The node and relationship totals are the
// seal's when cur's seal is not the one e had (sealed or resealed meanwhile:
// sealGen moved, whatever the counts by label and by type say); under an
// unchanged seal, or none, they stay e's, so a transaction's own statistics
// are rolled back.
func (e *ShardEntry) keepDerived(cur ShardEntry) {
	sameSeal := e.CountsSealed && cur.CountsSealed && e.sealGen == cur.sealGen
	e.Recover = cur.Recover
	e.sealGen = cur.sealGen
	e.CountsSealed, e.NoRows = cur.CountsSealed, cur.NoRows
	e.NodeCountsByLabel, e.RelCountsByType = maps.Clone(cur.NodeCountsByLabel), maps.Clone(cur.RelCountsByType)
	e.RelIDs, e.RelIDNone, e.RelIDLo, e.RelIDHi = cur.RelIDs, cur.RelIDNone, cur.RelIDLo, cur.RelIDHi
	e.RelHull = cur.relHull()
	e.LogLSN = cur.logLSN()
	e.FormerLabelsKnown, e.FormerLabels = cur.FormerLabelsKnown, slices.Clone(cur.FormerLabels)
	if cur.CountsSealed && !sameSeal {
		e.ApproxNodes, e.ApproxRels = cur.ApproxNodes, cur.ApproxRels // the new seal's totals
	}
}

// formerLabels is the entry's recorded former-member label set, nil when
// none is recorded.
func (e ShardEntry) formerLabels() map[uint16]struct{} {
	if !e.FormerLabelsKnown {
		return nil
	}
	return tokenSet(e.FormerLabels)
}

// relIDRange is the entry's recorded relationship ID range, nil when none is.
func (e ShardEntry) relIDRange() *sealedRange[snowflake.ID] {
	if !e.RelIDs {
		return nil
	}
	return &sealedRange[snowflake.ID]{lo: snowflake.ID(e.RelIDLo), hi: snowflake.ID(e.RelIDHi), any: !e.RelIDNone}
}

// relHull is a copy of the entry's recorded valid hull, nil when none is.
func (e ShardEntry) relHull() *badger.RelValidHull {
	if e.RelHull == nil {
		return nil
	}
	h := e.RelHull.Clone()
	return &h
}

// logLSN is a copy of the entry's recorded highest change-log LSN, nil when none is.
func (e ShardEntry) logLSN() *uint64 {
	if e.LogLSN == nil {
		return nil
	}
	v := *e.LogLSN
	return &v
}

// ShardCatalog tracks all shards in a tiered store. It is persisted as JSON.
// All methods are safe for concurrent access via an internal RWMutex.
type ShardCatalog struct {
	// readOnly (Config.ReadOnly): Save refuses with ErrReadOnly; a read-only
	// open never persists its in-memory bookkeeping.
	readOnly bool
	mu       sync.RWMutex
	// saveMu orders the saves: Save holds it from the marshal to the rename
	// (and a failed write's rollback), so the file a nil Save leaves holds at
	// least what that Save marshalled, never an older marshal renamed after it.
	// A leaf: only sc.mu is taken under it, and nothing holding sc.mu saves.
	saveMu sync.Mutex
	Shards []ShardEntry `json:"shards"`
	// Dropped lists the shards a retention drop removed from Shards whose
	// directory may still be on disk: saved in the same Save as the removal,
	// cleared once the directory is gone. A writable open removes what is
	// listed (Store.finishDrops), so a kill between the two leaves no orphan.
	Dropped []DroppedShard `json:"dropped,omitempty"`
	path    string
	saves   atomic.Int64 // catalog files written since the catalog was made (SavesForTest)
}

// NewShardCatalog creates a new catalog that will persist to the given path.
func NewShardCatalog(path string) *ShardCatalog {
	return &ShardCatalog{
		path: path,
	}
}

// Load reads the catalog from disk. Returns nil if the file doesn't exist.
func (sc *ShardCatalog) Load() error {
	if sc.path == "" {
		return nil
	}
	sc.mu.Lock()
	defer sc.mu.Unlock()
	data, err := os.ReadFile(sc.path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("shard catalog: read: %w", err)
	}
	var loaded ShardCatalog
	if err := json.Unmarshal(data, &loaded); err != nil {
		return fmt.Errorf("shard catalog: unmarshal: %w", err)
	}
	shards, err := stripFormatSentinel(loaded.Shards)
	if err != nil {
		return err
	}
	loaded.Shards = shards
	if err := loaded.validateLoadedLocked(); err != nil {
		return err
	}
	sc.Shards = cloneShardEntries(loaded.Shards)
	sc.Dropped = slices.Clone(loaded.Dropped)
	return nil
}

// stripFormatSentinel removes the format sentinel from loaded entries. A
// sentinel of another kind was written by a newer release; a shard off the
// hot volume without one was not written by Save.
func stripFormatSentinel(entries []ShardEntry) ([]ShardEntry, error) {
	out := entries[:0:0]
	sentinel, offHot := false, false
	for _, e := range entries {
		if e.Name == catalogFormatSentinel {
			if e.Kind != catalogFormatKind {
				return nil, fmt.Errorf("shard catalog: format %q is newer than this release reads (%q)", e.Kind, catalogFormatKind)
			}
			sentinel = true
			continue
		}
		offHot = offHot || e.Volume != ""
		out = append(out, e)
	}
	if offHot && !sentinel {
		return nil, fmt.Errorf("shard catalog: a shard off the hot volume but no %s entry", catalogFormatSentinel)
	}
	return out, nil
}

// withFormatSentinel is entries plus the format sentinel when a shard is off
// the hot volume; a store that never left it is written as before.
func withFormatSentinel(entries []ShardEntry) []ShardEntry {
	for _, e := range entries {
		if e.Volume != "" {
			return append(entries[:len(entries):len(entries)], ShardEntry{Name: catalogFormatSentinel, Kind: catalogFormatKind})
		}
	}
	return entries
}

func (sc *ShardCatalog) validateLoadedLocked() error {
	seenNames := make(map[string]struct{}, len(sc.Shards))
	hotEvents := 0
	referenceShards := 0
	archiveShards := 0

	for _, entry := range sc.Shards {
		if entry.Name == "" {
			return fmt.Errorf("shard catalog: empty shard name")
		}
		if _, exists := seenNames[entry.Name]; exists {
			return fmt.Errorf("shard catalog: duplicate shard name %q", entry.Name)
		}
		seenNames[entry.Name] = struct{}{}
		if !isSafeCatalogShardPath(entry.Path) {
			return fmt.Errorf("shard catalog: invalid path for shard %q: %q", entry.Name, entry.Path)
		}
		if entry.ApproxNodes < 0 || entry.ApproxRels < 0 {
			return fmt.Errorf("shard catalog: negative stats for shard %q", entry.Name)
		}

		switch entry.Volume {
		case "", VolumeWarm, VolumeCold:
		default:
			return fmt.Errorf("shard catalog: shard %q has unknown volume %q", entry.Name, entry.Volume)
		}

		switch entry.Kind {
		case ShardReference:
			referenceShards++
			if entry.Volume == VolumeCold {
				return fmt.Errorf("shard catalog: reference shard %q is on the cold volume", entry.Name)
			}
			if entry.Tier != TierHot {
				return fmt.Errorf("shard catalog: reference shard %q has invalid tier %q", entry.Name, entry.Tier)
			}
		case ShardArchive:
			archiveShards++
			if entry.Tier != TierCold {
				return fmt.Errorf("shard catalog: archive shard %q has invalid tier %q", entry.Name, entry.Tier)
			}
		case ShardEvent:
			switch entry.Tier {
			case TierHot:
				hotEvents++
				if entry.Volume != "" {
					return fmt.Errorf("shard catalog: hot event shard %q is off the hot volume", entry.Name)
				}
			case TierWarm, TierCold:
			default:
				return fmt.Errorf("shard catalog: event shard %q has invalid tier %q", entry.Name, entry.Tier)
			}
			if entry.TimeStart.IsZero() || entry.TimeEnd.IsZero() || !entry.TimeEnd.After(entry.TimeStart) {
				return fmt.Errorf("shard catalog: event shard %q has invalid time window", entry.Name)
			}
		default:
			return fmt.Errorf("shard catalog: shard %q has invalid kind %q", entry.Name, entry.Kind)
		}
	}
	for _, d := range sc.Dropped {
		if d.Name == "" || !isSafeCatalogShardPath(d.Path) {
			return fmt.Errorf("shard catalog: invalid dropped shard %q at %q", d.Name, d.Path)
		}
		switch d.Volume {
		case "", VolumeWarm, VolumeCold:
		default:
			return fmt.Errorf("shard catalog: dropped shard %q has unknown volume %q", d.Name, d.Volume)
		}
	}
	if referenceShards > 1 {
		return fmt.Errorf("shard catalog: multiple reference shards")
	}
	if archiveShards > 1 {
		return fmt.Errorf("shard catalog: multiple archive shards")
	}
	if hotEvents > 1 {
		return fmt.Errorf("shard catalog: multiple hot event shards")
	}
	return nil
}

func isSafeCatalogShardPath(path string) bool {
	if path == "" || filepath.IsAbs(path) {
		return false
	}
	clean := filepath.Clean(path)
	if clean == "." || clean == ".." {
		return false
	}
	if clean != path {
		return false
	}
	return !strings.HasPrefix(clean, ".."+string(filepath.Separator))
}

// Save writes the catalog to disk atomically (write-tmp + fsync + rename).
func (sc *ShardCatalog) Save() error {
	if sc.path == "" {
		return nil
	}
	if sc.readOnly {
		return ErrReadOnly
	}
	sc.saveMu.Lock()
	defer sc.saveMu.Unlock()
	sc.mu.RLock()
	if err := sc.validateLoadedLocked(); err != nil {
		sc.mu.RUnlock()
		return err
	}
	data, err := json.MarshalIndent(struct {
		Shards  []ShardEntry   `json:"shards"`
		Dropped []DroppedShard `json:"dropped,omitempty"`
	}{withFormatSentinel(sc.Shards), sc.Dropped}, "", "  ")
	sc.mu.RUnlock()
	if err != nil {
		return fmt.Errorf("shard catalog: marshal: %w", err)
	}
	snapshot, err := snapshotShardCatalogFile(sc.path)
	if err != nil {
		return err
	}
	sc.saves.Add(1)
	if err := atomicWriteFile(sc.path, data, "shard catalog"); err != nil {
		if restoreErr := restoreShardCatalogFile(snapshot); restoreErr != nil {
			return fmt.Errorf("shard catalog: save: %w (rollback failed: %v)", err, restoreErr)
		}
		return err
	}
	return nil
}

type shardCatalogFileSnapshot struct {
	path   string
	data   []byte
	exists bool
}

func snapshotShardCatalogFile(path string) (shardCatalogFileSnapshot, error) {
	data, err := os.ReadFile(path) // #nosec G304 — path derived from trusted Store config
	if err != nil {
		if os.IsNotExist(err) {
			return shardCatalogFileSnapshot{path: path}, nil
		}
		return shardCatalogFileSnapshot{}, fmt.Errorf("shard catalog: snapshot: %w", err)
	}
	return shardCatalogFileSnapshot{path: path, data: data, exists: true}, nil
}

func restoreShardCatalogFile(snapshot shardCatalogFileSnapshot) error {
	if snapshot.path == "" {
		return nil
	}
	if snapshot.exists {
		return atomicWriteFile(snapshot.path, snapshot.data, "shard catalog rollback")
	}
	if err := os.Remove(snapshot.path); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("shard catalog rollback: remove: %w", err)
	}
	if err := syncParentDir(snapshot.path, "shard catalog rollback"); err != nil {
		return err
	}
	return nil
}

// AddShard appends a new shard entry to the catalog.
func (sc *ShardCatalog) AddShard(entry ShardEntry) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	sc.Shards = append(sc.Shards, cloneShardEntry(entry))
}

// RemoveShard deletes the entry named `name` and reports whether it was present. Used
// by the retention-purge cold-shard fast-drop (ADR-0008 R4 optimization), which
// physically removes a wholly-aged-out single-label event shard. Pair with
// snapshotShards()/restoreShards() + Save() for a transactional drop.
func (sc *ShardCatalog) RemoveShard(name string) bool {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	for i := range sc.Shards {
		if sc.Shards[i].Name == name {
			sc.Shards = append(sc.Shards[:i], sc.Shards[i+1:]...)
			return true
		}
	}
	return false
}

// DroppedShard names the directory of a shard a retention drop removed from
// the catalog: its name, catalog volume and path under that volume's root.
type DroppedShard struct {
	Name   string `json:"name"`
	Volume string `json:"volume,omitempty"`
	Path   string `json:"path"`
}

// dropShard removes shard name from Shards and lists it in Dropped, one
// in-memory step for the Save that commits a retention drop.
func (sc *ShardCatalog) dropShard(d DroppedShard) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	sc.Shards = slices.DeleteFunc(sc.Shards, func(e ShardEntry) bool { return e.Name == d.Name })
	sc.Dropped = append(sc.Dropped, d)
}

// forgetDropped takes shard name off Dropped (its directory is gone, or the
// drop rolled back).
func (sc *ShardCatalog) forgetDropped(name string) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	sc.Dropped = slices.DeleteFunc(sc.Dropped, func(d DroppedShard) bool { return d.Name == name })
}

// droppedShards returns a copy of Dropped.
func (sc *ShardCatalog) droppedShards() []DroppedShard {
	sc.mu.RLock()
	defer sc.mu.RUnlock()
	return slices.Clone(sc.Dropped)
}

// snapshotShards returns a deep copy of the current Shards slice. Used by
// transactional mutators (e.g. RotateHotShard) that need to roll back
// in-memory catalog mutations when a subsequent Save() fails.
func (sc *ShardCatalog) snapshotShards() []ShardEntry {
	sc.mu.RLock()
	defer sc.mu.RUnlock()
	return cloneShardEntries(sc.Shards)
}

// restoreShards puts the catalog's entries back as snapshot had them: the
// rollback of a transaction (snapshotShards, mutations, a failed Save) that
// added, removed or re-tiered shards. An entry that is still cataloged keeps
// its derived state as it is now (ShardEntry.keepDerived): the recovery mark
// and the seal belong to whoever holds that shard's lock, and a late write's
// open of another shard unseals and marks it while the transaction runs. Put
// back from the snapshot, that shard's old seal and no-rows mark would be
// written by the next save and adopted after a kill, hiding its new rows.
func (sc *ShardCatalog) restoreShards(snapshot []ShardEntry) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	now := make(map[string]int, len(sc.Shards))
	for i := range sc.Shards {
		now[sc.Shards[i].Name] = i
	}
	restored := cloneShardEntries(snapshot)
	for i := range restored {
		if j, ok := now[restored[i].Name]; ok {
			restored[i].keepDerived(sc.Shards[j])
		}
	}
	sc.Shards = restored
}

// shardOwes reports that shard name is cataloged and its entry is not settled
// (ShardEntry.settled): closed and cold, it is owed to the handle sweep.
func (sc *ShardCatalog) shardOwes(name string) bool {
	owes, _ := sc.shardOwed(name)
	return owes
}

// shardOwed is shardOwes, also reporting whether the entry carries the
// recovery mark.
func (sc *ShardCatalog) shardOwed(name string) (owes, marked bool) {
	sc.mu.RLock()
	defer sc.mu.RUnlock()
	for i := range sc.Shards {
		if sc.Shards[i].Name == name {
			return !sc.Shards[i].settled(), sc.Shards[i].Recover
		}
	}
	return false, false
}

// unsettledColdShards returns the names of the cold event shards whose entry
// is not settled, in catalog order (New queues them for the handle sweep).
func (sc *ShardCatalog) unsettledColdShards() []string {
	sc.mu.RLock()
	defer sc.mu.RUnlock()
	var names []string
	for i := range sc.Shards {
		if e := &sc.Shards[i]; e.Kind == ShardEvent && e.Tier == TierCold && !e.settled() {
			names = append(names, e.Name)
		}
	}
	return names
}

// UpdateShardVolume sets the volume of shard name; false when it is not
// cataloged.
func (sc *ShardCatalog) UpdateShardVolume(name, volume string) bool {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	for i := range sc.Shards {
		if sc.Shards[i].Name == name {
			sc.Shards[i].Volume = volume
			return true
		}
	}
	return false
}

// volumeOfPath is the volume of the shard at catalog path rel, "" (hot) when
// none is cataloged there.
func (sc *ShardCatalog) volumeOfPath(rel string) string {
	sc.mu.RLock()
	defer sc.mu.RUnlock()
	for i := range sc.Shards {
		if sc.Shards[i].Path == rel {
			return sc.Shards[i].Volume
		}
	}
	return ""
}

// GetShard looks up a shard by name.
func (sc *ShardCatalog) GetShard(name string) (*ShardEntry, bool) {
	sc.mu.RLock()
	defer sc.mu.RUnlock()
	for i := range sc.Shards {
		if sc.Shards[i].Name == name {
			entry := cloneShardEntry(sc.Shards[i])
			return &entry, true
		}
	}
	return nil, false
}

// EventShards returns all shards with Kind == ShardEvent.
func (sc *ShardCatalog) EventShards() []ShardEntry {
	sc.mu.RLock()
	defer sc.mu.RUnlock()
	var out []ShardEntry
	for _, s := range sc.Shards {
		if s.Kind == ShardEvent {
			out = append(out, cloneShardEntry(s))
		}
	}
	return out
}

// HotEventShard returns the hot event shard, if any.
func (sc *ShardCatalog) HotEventShard() (*ShardEntry, bool) {
	sc.mu.RLock()
	defer sc.mu.RUnlock()
	for i := range sc.Shards {
		if sc.Shards[i].Kind == ShardEvent && sc.Shards[i].Tier == TierHot {
			entry := cloneShardEntry(sc.Shards[i])
			return &entry, true
		}
	}
	return nil, false
}

// UpdateShardTier changes the tier of a shard by name. Returns true if found.
func (sc *ShardCatalog) UpdateShardTier(name string, tier ShardTier) bool {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	for i := range sc.Shards {
		if sc.Shards[i].Name == name {
			sc.Shards[i].Tier = tier
			return true
		}
	}
	return false
}

// UpdateShardTimeEnd changes the time window end of a shard by name. Returns true if found.
func (sc *ShardCatalog) UpdateShardTimeEnd(name string, timeEnd time.Time) bool {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	for i := range sc.Shards {
		if sc.Shards[i].Name == name {
			sc.Shards[i].TimeEnd = timeEnd
			return true
		}
	}
	return false
}

// UpdateShardVerified sets the Verified flag on a shard by name. Returns true if found.
func (sc *ShardCatalog) UpdateShardVerified(name string, verified bool) bool {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	for i := range sc.Shards {
		if sc.Shards[i].Name == name {
			sc.Shards[i].Verified = verified
			return true
		}
	}
	return false
}

// UpdateShardStats sets the approximate node and relationship counts for a shard.
// Returns true if found.
func (sc *ShardCatalog) UpdateShardStats(name string, nodes, rels int) bool {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	for i := range sc.Shards {
		if sc.Shards[i].Name == name {
			sc.Shards[i].ApproxNodes = nodes
			sc.Shards[i].ApproxRels = rels
			return true
		}
	}
	return false
}

// ColdEventShards returns all shards with Kind == ShardEvent and Tier == TierCold.
func (sc *ShardCatalog) ColdEventShards() []ShardEntry {
	sc.mu.RLock()
	defer sc.mu.RUnlock()
	var out []ShardEntry
	for _, s := range sc.Shards {
		if s.Kind == ShardEvent && s.Tier == TierCold {
			out = append(out, cloneShardEntry(s))
		}
	}
	return out
}

func cloneShardEntries(entries []ShardEntry) []ShardEntry {
	if entries == nil {
		return nil
	}
	out := make([]ShardEntry, len(entries))
	for i := range entries {
		out[i] = cloneShardEntry(entries[i])
	}
	return out
}

func cloneShardEntry(entry ShardEntry) ShardEntry {
	if entry.Labels != nil {
		entry.Labels = append([]string(nil), entry.Labels...)
	}
	if entry.RelTypes != nil {
		entry.RelTypes = append([]string(nil), entry.RelTypes...)
	}
	return entry
}

// AddLabel tracks a label in the given shard entry (idempotent).
func (sc *ShardCatalog) AddLabel(shardName, label string) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	for i := range sc.Shards {
		if sc.Shards[i].Name == shardName {
			for _, l := range sc.Shards[i].Labels {
				if l == label {
					return
				}
			}
			sc.Shards[i].Labels = append(sc.Shards[i].Labels, label)
			return
		}
	}
}

// AddRelType tracks a relationship type in the given shard entry (idempotent).
func (sc *ShardCatalog) AddRelType(shardName, relType string) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	for i := range sc.Shards {
		if sc.Shards[i].Name == shardName {
			for _, rt := range sc.Shards[i].RelTypes {
				if rt == relType {
					return
				}
			}
			sc.Shards[i].RelTypes = append(sc.Shards[i].RelTypes, relType)
			return
		}
	}
}

// SealShardCounts records a shard's counts as exact and final. Call it only for
// a shard that is closed, or about to be, and therefore cannot change again.
//
// Returns true if the entry changed (the counts were not sealed, or differ from
// the sealed ones): only then has the saved catalog gone stale. A shard sealed
// again with the counts it carries, as a read-only open of it does at each
// close, changes nothing and costs no save. A shard the catalog does not know
// reports no change. The maps are copied, so the caller may reuse or mutate its
// own.
func (sc *ShardCatalog) SealShardCounts(name string, nodes, rels int, byLabel, byRelType map[uint16]int) bool {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	for i := range sc.Shards {
		e := &sc.Shards[i]
		if e.Name != name {
			continue
		}
		labels, relTypes := tokenCountsToJSON(byLabel), tokenCountsToJSON(byRelType)
		changed := !e.CountsSealed || e.ApproxNodes != nodes || e.ApproxRels != rels ||
			!maps.Equal(e.NodeCountsByLabel, labels) || !maps.Equal(e.RelCountsByType, relTypes)
		e.ApproxNodes = nodes
		e.ApproxRels = rels
		e.NodeCountsByLabel = labels
		e.RelCountsByType = relTypes
		e.CountsSealed = true
		if changed {
			e.sealGen++
		}
		return changed
	}
	return false
}

// relIDRange is a sealed shard's relationship ID range.
type relIDRange = sealedRange[snowflake.ID]

// SetShardRelIDRange records a sealed shard's relationship ID range (nil:
// not known) and leaves its valid hull. Returns true if the entry changed.
func (sc *ShardCatalog) SetShardRelIDRange(name string, ids *relIDRange) bool {
	return sc.setRelRanges(name, ids, nil, false)
}

// SetShardRelRanges records a sealed shard's relationship ID range and its
// valid hull (nil: not known). Returns true if the entry changed.
func (sc *ShardCatalog) SetShardRelRanges(name string, ids *sealedRange[snowflake.ID], hull *badger.RelValidHull) bool {
	return sc.setRelRanges(name, ids, hull, true)
}

// setRelRanges records name's ID range and, when withHull, its valid hull.
func (sc *ShardCatalog) setRelRanges(name string, ids *sealedRange[snowflake.ID], hull *badger.RelValidHull, withHull bool) bool {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	for i := range sc.Shards {
		e := &sc.Shards[i]
		if e.Name != name {
			continue
		}
		before := *e
		e.RelIDs, e.RelIDNone, e.RelIDLo, e.RelIDHi = recordRange(ids)
		if !withHull {
			return e.RelIDs != before.RelIDs || e.RelIDNone != before.RelIDNone || e.RelIDLo != before.RelIDLo || e.RelIDHi != before.RelIDHi
		}
		e.RelHull = nil
		if hull != nil {
			h := hull.Clone()
			e.RelHull = &h
		}
		sameHull := (e.RelHull == nil) == (before.RelHull == nil) && (e.RelHull == nil || e.RelHull.Equal(*before.RelHull))
		return e.RelIDs != before.RelIDs || e.RelIDNone != before.RelIDNone || e.RelIDLo != before.RelIDLo || e.RelIDHi != before.RelIDHi || !sameHull
	}
	return false
}

// recordRange is r as an entry records it: recorded, none, lo, hi.
func recordRange[T ~int64](r *sealedRange[T]) (recorded, none bool, lo, hi int64) {
	if r == nil {
		return false, false, 0, 0
	}
	if !r.any {
		return true, true, 0, 0
	}
	return true, false, int64(r.lo), int64(r.hi)
}

// SetShardFormerLabels records a sealed shard's former-member label tokens
// (known false: not known). Returns true if the entry changed.
func (sc *ShardCatalog) SetShardFormerLabels(name string, tokens []uint16, known bool) bool {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	for i := range sc.Shards {
		e := &sc.Shards[i]
		if e.Name != name {
			continue
		}
		next := []uint16(nil)
		if known && len(tokens) > 0 {
			next = slices.Sorted(slices.Values(tokens))
		}
		changed := e.FormerLabelsKnown != known || !slices.Equal(e.FormerLabels, next)
		e.FormerLabelsKnown, e.FormerLabels = known, next
		return changed
	}
	return false
}

// SetShardLogLSN records a sealed shard's highest change-log LSN (nil: not
// known). Returns true if the entry changed.
func (sc *ShardCatalog) SetShardLogLSN(name string, lsn *uint64) bool {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	for i := range sc.Shards {
		e := &sc.Shards[i]
		if e.Name != name {
			continue
		}
		changed := (e.LogLSN == nil) != (lsn == nil) || (lsn != nil && *e.LogLSN != *lsn)
		e.LogLSN = nil
		if lsn != nil {
			v := *lsn
			e.LogLSN = &v
		}
		return changed
	}
	return false
}

// SetShardNoRows records whether a sealed shard held no row.
func (sc *ShardCatalog) SetShardNoRows(name string, none bool) bool {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	for i := range sc.Shards {
		if sc.Shards[i].Name == name {
			changed := sc.Shards[i].NoRows != none
			sc.Shards[i].NoRows = none
			return changed
		}
	}
	return false
}

// SetShardRecover sets or clears a shard's recovery mark (ShardEntry.Recover).
// Returns true if the entry changed.
func (sc *ShardCatalog) SetShardRecover(name string, on bool) bool {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	for i := range sc.Shards {
		if sc.Shards[i].Name == name {
			changed := sc.Shards[i].Recover != on
			sc.Shards[i].Recover = on
			return changed
		}
	}
	return false
}

// UnsealShardCounts clears the sealed marker, for a shard that is being opened
// for writing again and can therefore change.
func (sc *ShardCatalog) UnsealShardCounts(name string) bool {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	for i := range sc.Shards {
		if sc.Shards[i].Name != name {
			continue
		}
		sc.Shards[i].CountsSealed = false
		sc.Shards[i].sealGen++
		sc.Shards[i].NoRows = false
		sc.Shards[i].RelIDs, sc.Shards[i].RelIDNone, sc.Shards[i].RelIDLo, sc.Shards[i].RelIDHi = false, false, 0, 0
		sc.Shards[i].RelHull = nil
		sc.Shards[i].LogLSN = nil
		sc.Shards[i].FormerLabelsKnown, sc.Shards[i].FormerLabels = false, nil
		sc.Shards[i].NodeCountsByLabel = nil
		sc.Shards[i].RelCountsByType = nil
		return true
	}
	return false
}

func tokenCountsToJSON(in map[uint16]int) map[string]int {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]int, len(in))
	for tok, n := range in {
		out[strconv.FormatUint(uint64(tok), 10)] = n
	}
	return out
}

// tokenCountsFromJSON is the inverse; ok is false on an unparsable key, and
// the caller then does not adopt the counts (the shard is opened and counted,
// slow where a failed open would be fatal, and a missing key never reads as 0).
func tokenCountsFromJSON(in map[string]int) (map[uint16]int, bool) {
	if len(in) == 0 {
		return nil, true
	}
	out := make(map[uint16]int, len(in))
	for k, n := range in {
		tok, err := strconv.ParseUint(k, 10, 16)
		if err != nil {
			return nil, false
		}
		out[uint16(tok)] = n
	}
	return out, true
}
