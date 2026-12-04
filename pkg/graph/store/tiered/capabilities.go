package tiered

import (
	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/generatedcreate"
	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
)

// Compile-time assertions: tiered.Store satisfies every capability interface
// defined in the store contract. See pkg/graph/store/memory/capabilities.go
// for the rationale.
var (
	_ storecontract.Store                                = (*Store)(nil)
	_ storecontract.Lifecycle                            = (*Store)(nil)
	_ storecontract.NodeCRUDCapability                   = (*Store)(nil)
	_ storecontract.NodeIntegrityHashCapability          = (*Store)(nil)
	_ storecontract.EndpointIntegrityHashCapability      = (*Store)(nil)
	_ storecontract.RelationshipCRUDCapability           = (*Store)(nil)
	_ generatedcreate.Capability                         = (*Store)(nil)
	_ generatedcreate.RelationshipEndpointHashCapability = (*Store)(nil)
	_ generatedcreate.RelationshipsBatchCapability       = (*Store)(nil)
	_ storecontract.AdjacencyCapability                  = (*Store)(nil)
	_ storecontract.BulkReadCapability                   = (*Store)(nil)
	_ storecontract.BatchCapability                      = (*Store)(nil)
	_ storecontract.HistoryCapability                    = (*Store)(nil)
	_ storecontract.HistoryCompactionCapability          = (*Store)(nil)
	_ storecontract.RetentionPurgeCapability             = (*Store)(nil)
	_ storecontract.RangePurgeLogCapability              = (*Store)(nil)
	_ storecontract.StatsCapability                      = (*Store)(nil)
	_ storecontract.IterationCapability                  = (*Store)(nil)
	_ storecontract.DepthHistoryIterationCapability      = (*Store)(nil)
	_ storecontract.PropertyIndexCapability              = (*Store)(nil)
	_ storecontract.TemporalIndexCapability              = (*Store)(nil)
	_ storecontract.VectorIndexCapability                = (*Store)(nil)
	_ storecontract.FilteredVectorSearchCapability       = (*Store)(nil)
	_ storecontract.HighFrequencyIndexCapability         = (*Store)(nil)
	_ storecontract.NodePropertyStatsCapability          = (*Store)(nil)
	_ storecontract.ChangeFeedCapability                 = (*Store)(nil)
	_ storecontract.ChangeLogStatusCapability            = (*Store)(nil)
)

var _ storecontract.ReadOnlyCapability = (*Store)(nil)

// ReadOnlyStore reports Config.ReadOnly (store.ReadOnlyCapability).
func (ts *Store) ReadOnlyStore() bool {
	if ts != nil && ts.streams != nil {
		return ts.home().ReadOnlyStore()
	}
	return ts != nil && ts.readOnly
}
