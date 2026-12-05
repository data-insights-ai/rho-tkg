package badger

// Every test of this package runs with the check that a store never gives up
// its index lock with published index options that are not those of its
// declared indexes.
func init() { indexOptionsCheck = true }
