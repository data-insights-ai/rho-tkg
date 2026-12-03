//go:build !race

package index

// raceEnabled reports whether the test binary was built with -race.
const raceEnabled = false
