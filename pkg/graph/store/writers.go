package store

import "context"

type writerKey struct{}

// WithWriter names the writer of the creates made with ctx, a small number per writer goroutine: a store that
// writes a window in several parts writes each writer's new rows into a part of its own.
func WithWriter(ctx context.Context, writer int) context.Context {
	return context.WithValue(ctx, writerKey{}, writer)
}

// WriterOf is the writer ctx names, 0 when it names none.
func WriterOf(ctx context.Context) int {
	if ctx == nil {
		return 0
	}
	w, _ := ctx.Value(writerKey{}).(int)
	return w
}
