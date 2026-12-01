package sharded

// Deprecated: the change log has no scope; this does nothing and goes with the next major.
func (s *Store) BeginLogScope() error { return nil }

// Deprecated: the change log has no scope; this does nothing and goes with the next major.
func (s *Store) SetLogDivert(on bool) {}

// Deprecated: the change log has no scope; this does nothing and goes with the next major.
func (s *Store) CommitLogScope() (uint64, error) { return 0, nil }

// Deprecated: the change log has no scope; this does nothing and goes with the next major.
func (s *Store) DiscardLogScope() error { return nil }
