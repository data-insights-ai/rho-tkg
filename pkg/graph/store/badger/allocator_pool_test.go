package badger

import (
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/dgraph-io/badger/v4/options"
	"github.com/dgraph-io/badger/v4/table"
	"github.com/dgraph-io/badger/v4/y"
	"github.com/dgraph-io/ristretto/v2/z"
)

// TestTableBuilderPoolHoldsOneFirstBuffer builds tables of growing size through badger's builder pool.
// The pool must then hold one allocator's first buffer, however many and however large the builds were. The pool is
// the process's, so the test runs with no store open beside it.
func TestTableBuilderPoolHoldsOneFirstBuffer(t *testing.T) {
	const tableSize = 64 << 10
	probe := z.NewAllocator(2*tableSize, "probe")
	first := probe.Allocated()
	probe.Release()

	for _, builds := range []int{1, 16} {
		for _, tableBytes := range []int{4 * tableSize, 64 * tableSize} {
			t.Run(fmt.Sprintf("builds=%d/table=%dx", builds, tableBytes/tableSize), func(t *testing.T) {
				pool := z.NewAllocatorPool(8)
				defer pool.Release()
				opts := table.Options{
					TableSize:          tableSize,
					BlockSize:          4 << 10,
					BloomFalsePositive: 0.01,
					Compression:        options.None,
					AllocPool:          pool,
				}
				value := make([]byte, 1000)
				for range builds {
					b := table.NewTableBuilder(opts)
					key := make([]byte, 8)
					for i := 0; i*len(value) < tableBytes; i++ {
						binary.BigEndian.PutUint64(key, uint64(i))
						b.Add(y.KeyWithTs(key, 1), y.ValueStruct{Value: value}, 0)
					}
					b.Finish()
					b.Close()
				}
				pooled := pool.Get(2*tableSize, "probe")
				held := pooled.Allocated()
				pooled.Release()
				if held > first {
					t.Errorf("the pool holds %d bytes, more than one first buffer of %d (%.1fx)", held, first, float64(held)/float64(first))
				}
			})
		}
	}
}
