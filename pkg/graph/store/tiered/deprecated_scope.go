package tiered

// Deprecated: the change log has no scope; this does nothing and goes with the next major.
func (ts *Store) BeginLogScope() error {
	return nil
}

// Deprecated: the change log has no scope; this does nothing and goes with the next major.
func (ts *Store) SetLogDivert(on bool) {}

// Deprecated: the change log has no scope; this does nothing and goes with the next major.
func (ts *Store) CommitLogScope() (uint64, error) {
	return 0, nil
}

// Deprecated: the change log has no scope; this does nothing and goes with the next major.
func (ts *Store) DiscardLogScope() error {
	return nil
}

// Deprecated: the change log has no scope; this does nothing and goes with the next major.
func (ts *Store) SetScopeFlagHookForTest(fn func()) {}
