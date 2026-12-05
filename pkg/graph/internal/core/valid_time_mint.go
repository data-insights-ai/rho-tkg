package core

import (
	"fmt"

	"github.com/data-insights-ai/rho-tkg/v4/pkg/graph/internal/generatedcreate"
	storepkg "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// validTimeMinter returns the store's valid-time minter (ADR-0013) when the
// store mints, after checking that no generator of this core draws the field
// the store mints on: the interactive pair {snowflakeNodeID*2, *2+1} and every
// lane slot. Nil when the store does not mint.
func validTimeMinter(store storepkg.MandatoryStore, snowflakeNodeID int64, laneSlots []uint8) (storepkg.ValidTimeMintCapability, error) {
	m, ok := store.(storepkg.ValidTimeMintCapability)
	if !ok || !m.MintsAtValidTime() {
		return nil, nil
	}
	const field = storepkg.ValidTimeMintField
	if snowflakeNodeID*2+1 >= field {
		return nil, fmt.Errorf("graph: SnowflakeNodeID %d needs node field %d, which the store's MintAtValidFrom reserves: use 0-%d",
			snowflakeNodeID, snowflakeNodeID*2+1, (field-2)/2)
	}
	for _, slot := range laneSlots {
		if slot == field {
			return nil, fmt.Errorf("graph: IngestLanes %d needs node field %d, which the store's MintAtValidFrom reserves: use at most %d lanes",
				len(laneSlots), field, field-2)
		}
	}
	return m, nil
}

// validTimed reports whether a create's start (claimedStart) is an instant the
// store mints at: an untimed create starts at the whole axis
// (types.UnboundedValidFrom) or, on the legacy axis, at 0, which the store
// mints at its clock too.
func validTimed(validFrom types.Instant) bool { return validFrom != types.UnboundedValidFrom }

// mintNodeIDAt mints a generated node ID: the store's, at the node's ValidFrom
// (untimed: the store's clock), when it mints this label, else the lane's
// generator.
func (c *Core) mintNodeIDAt(lane, primaryLabel uint16, validFrom types.Instant) (types.NodeID, error) {
	return c.mintNodeIDAtStream(0, 0, lane, primaryLabel, validFrom)
}

// mintNodeIDAtStream is mintNodeIDAt in the write stream a store with streams
// mints in (stream 0 for every other store), in the writer's part of a store of
// several parts.
func (c *Core) mintNodeIDAtStream(stream, writer int, lane, primaryLabel uint16, validFrom types.Instant) (types.NodeID, error) {
	if pm, ok := c.validTimeMint.(generatedcreate.PartMintCapability); ok && pm.Parts() > 1 {
		if id, ok, err := pm.MintNodeIDForWriter(writer, primaryLabel, validFrom, validTimed(validFrom)); ok || err != nil {
			return id, err
		}
	}
	if sm, ok := c.validTimeMint.(storepkg.StreamMintCapability); ok && sm.Streams() > 1 {
		if id, ok, err := sm.MintNodeIDAtStream(stream, primaryLabel, validFrom, validTimed(validFrom)); ok || err != nil {
			return id, err
		}
	}
	if c.validTimeMint != nil {
		if id, ok, err := c.validTimeMint.MintNodeIDAt(primaryLabel, validFrom, validTimed(validFrom)); ok || err != nil {
			return id, err
		}
	}
	return c.nextNodeIDForLane(lane), nil
}

// mintRelIDAt mints a generated relationship ID: the store's, inside its start
// node's window, when it mints, else the lane's generator. ends, when set, is
// the store's read of the create's ends, which the mint uses instead of asking again.
func (c *Core) mintRelIDAt(lane uint16, startID types.NodeID, validFrom types.Instant, ends *generatedcreate.RelEnds) (types.RelID, error) {
	return c.mintRelIDAtStream(0, 0, lane, startID, validFrom, ends)
}

// mintRelIDAtStream is mintRelIDAt in the write stream a store with streams
// mints in (stream 0 for every other store), in the writer's part of a store of
// several parts.
func (c *Core) mintRelIDAtStream(stream, writer int, lane uint16, startID types.NodeID, validFrom types.Instant, ends *generatedcreate.RelEnds) (types.RelID, error) {
	if pm, ok := c.validTimeMint.(generatedcreate.PartMintCapability); ok && pm.Parts() > 1 {
		if id, ok, err := pm.MintRelIDForWriter(writer, startID, ends, validFrom, validTimed(validFrom)); ok || err != nil {
			return id, err
		}
	}
	if sm, ok := c.validTimeMint.(storepkg.StreamMintCapability); ok && sm.Streams() > 1 {
		if id, ok, err := sm.MintRelIDAtStream(stream, startID, validFrom, validTimed(validFrom)); ok || err != nil {
			return id, err
		}
	}
	if c.validTimeMint != nil && ends != nil && c.relEnds != nil {
		if id, ok, err := c.relEnds.MintRelIDAtEnds(*ends, validFrom, validTimed(validFrom)); ok || err != nil {
			return id, err
		}
	} else if c.validTimeMint != nil {
		if id, ok, err := c.validTimeMint.MintRelIDAt(startID, validFrom, validTimed(validFrom)); ok || err != nil {
			return id, err
		}
	}
	return c.nextRelIDForLane(lane), nil
}

// relPlacement is where a relationship create mints its ID, and so on which
// shard its row lies.
type relPlacement uint8

const (
	placeAtValid relPlacement = iota // at its valid start (the store's valid-time mint)
	placeAtClock                     // at the store's clock: the current shard, whatever its valid day
)

// mintAt is the instant a create placed by p mints at.
func (p relPlacement) mintAt(validFrom types.Instant) types.Instant {
	if p == placeAtClock {
		return types.UnboundedValidFrom
	}
	return validFrom
}

// refuseOnStreams refuses door on a store with write streams: its writes would
// span streams, which no write does atomically.
func (c *Core) refuseOnStreams(door string) error {
	if sm, ok := c.store.(storepkg.StreamMintCapability); ok && sm.Streams() > 1 {
		return fmt.Errorf("%w: %s", storepkg.ErrStreamsRefused, door)
	}
	return nil
}
