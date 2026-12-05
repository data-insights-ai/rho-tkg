package badger

import "testing"

// ValidateMemTableSize is MemTableSize's own check (tiered.Config.WarmMemTableSize
// uses it): 0 for badger's stock, else [8 MB, 1 GB], and from 1 MB with a
// ValueThreshold of at most 15% of the size.
func TestValidateMemTableSize(t *testing.T) {
	for _, tc := range []struct {
		size, threshold int64
		ok              bool
	}{
		{0, 0, true}, {8 << 20, 0, true}, {64 << 20, 0, true}, {1 << 30, 0, true},
		{8<<20 - 1, 0, false}, {1<<30 + 1, 0, false}, {-1, 0, false},
		{2 << 20, 256 << 10, true}, {1 << 20, 150 << 10, true},
		{2 << 20, 400 << 10, false}, {1<<20 - 1, 64 << 10, false},
	} {
		if err := ValidateMemTableSize(tc.size, tc.threshold); (err == nil) != tc.ok {
			t.Errorf("ValidateMemTableSize(%d, %d) = %v, want ok %v", tc.size, tc.threshold, err, tc.ok)
		}
		// New refuses exactly what the exported check refuses; a size that
		// is accepted and large is not opened (its arena is the point).
		if tc.ok && (tc.size == 0 || tc.size > 8<<20) {
			continue
		}
		s, err := New(Config{InMemory: true, MemTableSize: tc.size, ValueThreshold: tc.threshold})
		if (err == nil) != tc.ok {
			t.Errorf("New(MemTableSize %d, ValueThreshold %d) = %v, want ok %v", tc.size, tc.threshold, err, tc.ok)
		}
		if err == nil {
			_ = s.Close()
		}
	}
}
