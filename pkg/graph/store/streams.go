package store

import (
	"context"
	"errors"

	"github.com/data-insights-ai/rho-tkg/v4/pkg/types"
)

// Write streams: a store may write through several streams of one graph. The
// caller names a create's stream in its context; the stream is carried in the
// new ID's node field, so every later read and write of the entity finds it
// from the ID alone.

// ErrStreamsRefused refuses, by name and before any effect, a door a store
// with write streams does not route: transactions and batches over several
// streams, the change log, archive, purge, shard moves and maintenance,
// ordered and column walks, vector search, history compaction and reopen.
var ErrStreamsRefused = errors.New("graph: refused on a store with write streams")

type streamKey struct{}

// WithStream names the write stream of the creates made with ctx.
func WithStream(ctx context.Context, stream int) context.Context {
	return context.WithValue(ctx, streamKey{}, stream)
}

// StreamOf is the write stream ctx names, 0 when it names none.
func StreamOf(ctx context.Context) int {
	if ctx == nil {
		return 0
	}
	s, _ := ctx.Value(streamKey{}).(int)
	return s
}

type localKey struct{}

// WithLocalReads makes the label and property reads made with ctx read only
// the stream ctx names: a reader whose state lies in its own stream.
func WithLocalReads(ctx context.Context) context.Context {
	return context.WithValue(ctx, localKey{}, true)
}

// LocalStreamOf is 1+ the stream ctx reads alone, 0 when it reads every stream.
func LocalStreamOf(ctx context.Context) int {
	if ctx == nil {
		return 0
	}
	if on, _ := ctx.Value(localKey{}).(bool); !on {
		return 0
	}
	return StreamOf(ctx) + 1
}

// StreamMintCapability is OPTIONAL: a store with several write streams mints
// an entity's ID in the stream the caller names.
type StreamMintCapability interface {
	// Streams is the number of write streams; 1 for a store without them.
	Streams() int
	MintNodeIDAtStream(stream int, primaryLabel uint16, at types.Instant, set bool) (types.NodeID, bool, error)
	MintRelIDAtStream(stream int, start types.NodeID, at types.Instant, set bool) (types.RelID, bool, error)
}
