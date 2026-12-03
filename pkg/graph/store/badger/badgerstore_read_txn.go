package badger

import (
	"fmt"
	"sync/atomic"

	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
	badgerv4 "github.com/dgraph-io/badger/v4"
)

// readTxnsTotal counts the badger read transactions the store's read paths
// open (every bs.view and every scan or read snapshot), across every store of
// the process: the seam of the transactions-per-scan tests.
// openReadTxns counts the snapshot transactions open right now (a View's
// lives only inside the call): the seam that no snapshot outlives the reads
// it serves.
var readTxnsTotal, openReadTxns atomic.Int64

// view is db.View, counted.
func (bs *Store) view(fn func(txn *badgerv4.Txn) error) (err error) {
	readTxnsTotal.Add(1)
	if h := bs.readTxnOpenTestHook; h != nil {
		h()
	}
	defer recoverBadgerPanic(&err)
	pin := bs.vlogReaders.enter() // before the transaction takes its read timestamp
	defer bs.vlogReaders.exit(pin)
	return bs.db.View(fn)
}

// viewCommitted runs fn on the store's committed view when it is current, else in a new read transaction. The view
// holds every commit whose rows left the write buffer, so a read that takes the buffer and the entity cache first
// sees what a new transaction shows, without waiting for a commit in flight.
func (bs *Store) viewCommitted(fn func(txn *badgerv4.Txn) error) (err error) {
	bs.wbMu.Lock()
	v := bs.asOfSnap.view
	if v == nil || bs.asOfSnap.gen != bs.commitGen.Load() || bs.rawWrites.Load() {
		bs.wbMu.Unlock()
		return bs.view(fn)
	}
	v.refs.Add(1)
	bs.wbMu.Unlock()
	pin := bs.vlogReaders.enter() // before the first Get on the view, as pinAsOfView
	defer bs.unpinAsOfView(v, pin)
	defer recoverBadgerPanic(&err)
	return fn(v.txn)
}

// recoverBadgerPanic turns a panic out of badger into ErrCorruptWire. badger
// parses a table block's trailer before it verifies the block's checksum
// (table/table.go:575-604), so a damaged trailer panics the reader even under
// ChecksumVerificationMode OnBlockRead (VERIFY; badgerstore_verify_test.go).
// The read fails; the process lives.
func recoverBadgerPanic(err *error) {
	if p := recover(); p != nil {
		*err = fmt.Errorf("%w: badger panicked reading the store (a damaged table): %v", storecontract.ErrCorruptWire, p)
	}
}

// newReadTxn opens a read transaction, counted and entered in vlogReaders
// (badgerstore_vlog_guard.go); the caller ends it with endReadTxn and the pin.
func (bs *Store) newReadTxn() (*badgerv4.Txn, vlogPin) {
	readTxnsTotal.Add(1)
	if h := bs.readTxnOpenTestHook; h != nil {
		h()
	}
	openReadTxns.Add(1)
	pin := bs.vlogReaders.enter()
	return bs.db.NewTransaction(false), pin
}

// endReadTxn ends a transaction newReadTxn opened; discard is false once the
// database closed (its read mark died with it).
func (bs *Store) endReadTxn(txn *badgerv4.Txn, pin vlogPin, discard bool) {
	openReadTxns.Add(-1)
	if discard {
		txn.Discard()
	}
	bs.vlogReaders.exit(pin)
}
