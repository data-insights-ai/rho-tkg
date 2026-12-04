package tiered

// Deprecated: the change log has no scope; this does nothing and goes with the next major.
func (ts *Store) BeginLogScope() error {
	if ts != nil && ts.streams != nil {
		return refuseStreams("BeginLogScope")
	}
	return nil
}

// Deprecated: the change log has no scope; this does nothing and goes with the next major.
func (ts *Store) SetLogDivert(on bool) {}

// Deprecated: the change log has no scope; this does nothing and goes with the next major.
func (ts *Store) CommitLogScope() (uint64, error) {
	if ts != nil && ts.streams != nil {
		return 0, refuseStreams("CommitLogScope")
	}
	return 0, nil
}

// Deprecated: the change log has no scope; this does nothing and goes with the next major.
func (ts *Store) DiscardLogScope() error {
	if ts != nil && ts.streams != nil {
		return refuseStreams("DiscardLogScope")
	}
	return nil
}

// Deprecated: the change log has no scope; this does nothing and goes with the next major.
func (ts *Store) SetScopeFlagHookForTest(fn func()) {}
