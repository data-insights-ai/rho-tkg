package badger

import (
	indexpkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/index"
	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
)

// HasPropertyIndex satisfies store.PropertyIndexIntrospectionCapability.
func (bs *Store) HasPropertyIndex(labelToken uint16, propertyKey string) (bool, error) {
	if err := bs.checkOpen(); err != nil {
		return false, err
	}
	if err := storecontract.ValidateLabelToken(labelToken); err != nil {
		return false, err
	}
	if err := storecontract.ValidateIndexPropertyKey(propertyKey); err != nil {
		return false, err
	}
	bs.idxMu.RLock()
	defer bs.idxMu.RUnlock()
	_, ok := bs.propertyIndexes[indexpkg.PropertyIndexKey{LabelToken: labelToken, PropertyKey: propertyKey}]
	return ok, nil
}

// HasTemporalIndex satisfies store.TemporalIndexIntrospectionCapability;
// the interval kind only, a high-frequency index on the label does not count.
func (bs *Store) HasTemporalIndex(labelToken uint16) (bool, error) {
	if err := bs.checkOpen(); err != nil {
		return false, err
	}
	if err := storecontract.ValidateLabelToken(labelToken); err != nil {
		return false, err
	}
	bs.idxMu.RLock()
	defer bs.idxMu.RUnlock()
	_, ok := bs.temporalIndexes[labelToken]
	return ok, nil
}

// VectorIndexInfo satisfies store.VectorIndexIntrospectionCapability:
// the declared config of the live vector index, restored from the persisted
// definition at open, or (zero, false, nil).
func (bs *Store) VectorIndexInfo(labelToken uint16, propertyKey string) (storecontract.VectorIndexInfo, bool, error) {
	if err := bs.checkOpen(); err != nil {
		return storecontract.VectorIndexInfo{}, false, err
	}
	if err := storecontract.ValidateLabelToken(labelToken); err != nil {
		return storecontract.VectorIndexInfo{}, false, err
	}
	if err := storecontract.ValidateIndexPropertyKey(propertyKey); err != nil {
		return storecontract.VectorIndexInfo{}, false, err
	}
	bs.idxMu.RLock()
	defer bs.idxMu.RUnlock()
	vi, ok := bs.vectorIndexes[indexpkg.VectorIndexKey{LabelToken: labelToken, PropertyKey: propertyKey}]
	if !ok || vi == nil {
		return storecontract.VectorIndexInfo{}, false, nil
	}
	return storecontract.VectorIndexInfo{
		Dims:   vi.Dims,
		Metric: vi.Metric,
		Options: storecontract.VectorIndexOptions{
			UseBruteForce:  vi.BruteForce,
			M:              vi.HNSWM,
			EfConstruction: vi.HNSWEfConstruction,
			EfSearch:       vi.HNSWEfSearch,
		},
	}, true, nil
}

// HasRelPropertyIndex satisfies store.RelPropertyIndexIntrospectionCapability.
func (bs *Store) HasRelPropertyIndex(relTypeToken uint16, propertyKey string) (bool, error) {
	if err := bs.checkOpen(); err != nil {
		return false, err
	}
	if err := storecontract.ValidateRelTypeToken(relTypeToken); err != nil {
		return false, err
	}
	if err := storecontract.ValidateIndexPropertyKey(propertyKey); err != nil {
		return false, err
	}
	bs.idxMu.RLock()
	defer bs.idxMu.RUnlock()
	_, ok := bs.relPropertyIndexes[indexpkg.RelPropertyIndexKey{RelTypeToken: relTypeToken, PropertyKey: propertyKey}]
	return ok, nil
}

var (
	_ storecontract.PropertyIndexOptionsCapability    = (*Store)(nil)
	_ storecontract.RelPropertyIndexOptionsCapability = (*Store)(nil)
)

// indexOptions is the options of every declared property index, read without
// the index lock: a get-or-create asks them on every call, and a read under
// the lock waits behind every create of the shard.
type indexOptions struct {
	nodes map[indexpkg.PropertyIndexKey]storecontract.PropertyIndexOptions
	rels  map[indexpkg.RelPropertyIndexKey]storecontract.PropertyIndexOptions
}

// publishIndexOptionsLocked hands the declared indexes' options to the readers.
// Every change of propertyIndexes or relPropertyIndexes calls it before it
// gives up idxMu.
func (bs *Store) publishIndexOptionsLocked() {
	o := &indexOptions{
		nodes: make(map[indexpkg.PropertyIndexKey]storecontract.PropertyIndexOptions, len(bs.propertyIndexes)),
		rels:  make(map[indexpkg.RelPropertyIndexKey]storecontract.PropertyIndexOptions, len(bs.relPropertyIndexes)),
	}
	for k, idx := range bs.propertyIndexes {
		o.nodes[k] = storecontract.PropertyIndexOptions{RangeCounts: idx.RangeCounts(), Elements: idx.Elements()}
	}
	for k, idx := range bs.relPropertyIndexes {
		o.rels[k] = storecontract.PropertyIndexOptions{RangeCounts: idx.RangeCounts(), Elements: idx.Elements()}
	}
	bs.indexOptions.Store(o)
}

// indexOptionsPublishedLocked reports whether the published options are those
// of the declared indexes. Caller holds idxMu.
func (bs *Store) indexOptionsPublishedLocked() bool {
	o := bs.indexOptions.Load()
	if o == nil {
		return len(bs.propertyIndexes) == 0 && len(bs.relPropertyIndexes) == 0
	}
	if len(o.nodes) != len(bs.propertyIndexes) || len(o.rels) != len(bs.relPropertyIndexes) {
		return false
	}
	for k, idx := range bs.propertyIndexes {
		if got, ok := o.nodes[k]; !ok || got.RangeCounts != idx.RangeCounts() || got.Elements != idx.Elements() {
			return false
		}
	}
	for k, idx := range bs.relPropertyIndexes {
		if got, ok := o.rels[k]; !ok || got.RangeCounts != idx.RangeCounts() || got.Elements != idx.Elements() {
			return false
		}
	}
	return true
}

// PropertyIndexOptions returns the options the index on (labelToken, propertyKey)
// was created with; ok=false when there is none.
func (bs *Store) PropertyIndexOptions(labelToken uint16, propertyKey string) (storecontract.PropertyIndexOptions, bool, error) {
	if err := bs.checkOpen(); err != nil {
		return storecontract.PropertyIndexOptions{}, false, err
	}
	if err := storecontract.ValidateLabelToken(labelToken); err != nil {
		return storecontract.PropertyIndexOptions{}, false, err
	}
	o := bs.indexOptions.Load()
	if o == nil {
		return storecontract.PropertyIndexOptions{}, false, nil
	}
	opts, ok := o.nodes[indexpkg.PropertyIndexKey{LabelToken: labelToken, PropertyKey: propertyKey}]
	return opts, ok, nil
}

// RelPropertyIndexOptions is the relationship mirror of PropertyIndexOptions.
func (bs *Store) RelPropertyIndexOptions(relTypeToken uint16, propertyKey string) (storecontract.PropertyIndexOptions, bool, error) {
	if err := bs.checkOpen(); err != nil {
		return storecontract.PropertyIndexOptions{}, false, err
	}
	if err := storecontract.ValidateRelTypeToken(relTypeToken); err != nil {
		return storecontract.PropertyIndexOptions{}, false, err
	}
	o := bs.indexOptions.Load()
	if o == nil {
		return storecontract.PropertyIndexOptions{}, false, nil
	}
	opts, ok := o.rels[indexpkg.RelPropertyIndexKey{RelTypeToken: relTypeToken, PropertyKey: propertyKey}]
	return opts, ok, nil
}

// PropertyIndexUsable reports whether the node property index on (labelToken,
// propertyKey) is declared and finished (not being created): the state in
// which its membership lookups answer. A fan-out over shards asks it of every
// shard before it walks one (tiered).
func (bs *Store) PropertyIndexUsable(labelToken uint16, propertyKey string) bool {
	if bs.checkOpen() != nil {
		return false
	}
	bs.idxMu.RLock()
	defer bs.idxMu.RUnlock()
	return bs.nodePropIndexUsableLocked(indexpkg.PropertyIndexKey{LabelToken: labelToken, PropertyKey: propertyKey})
}

// RelPropertyIndexUsable is PropertyIndexUsable for a relationship property
// index.
func (bs *Store) RelPropertyIndexUsable(relTypeToken uint16, propertyKey string) bool {
	if bs.checkOpen() != nil {
		return false
	}
	bs.idxMu.RLock()
	defer bs.idxMu.RUnlock()
	return bs.relPropIndexUsableLocked(indexpkg.RelPropertyIndexKey{RelTypeToken: relTypeToken, PropertyKey: propertyKey})
}
