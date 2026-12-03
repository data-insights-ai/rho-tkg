//go:build race

package index

// raceEnabled reports whether the test binary was built with -race; timing guards skip under it.
const raceEnabled = true
