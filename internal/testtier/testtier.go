// Package testtier marks tests that are too slow for the development run.
//
// `go test -short` is the development run and must stay fast. A test that
// takes a noticeable fraction of a second calls Slow first: it then skips
// under -short, unless RHO_GATE is set. `make race` and the tag's CI set
// RHO_GATE=1 and run every such test; the gate (`make check`) skips them.
package testtier

import (
	"os"
	"testing"
)

// Slow skips t in the development run (`go test -short` without RHO_GATE).
func Slow(t testing.TB) {
	t.Helper()
	if testing.Short() && os.Getenv("RHO_GATE") == "" {
		t.Skip("slow: runs in make race (RHO_GATE=1)")
	}
}
