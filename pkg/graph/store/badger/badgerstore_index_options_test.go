package badger

import (
	"testing"
	"time"

	storecontract "github.com/data-insights-ai/rho-tkg/v4/pkg/graph/store"
)

// A read of an index's options does not wait for the index lock: it answers
// while a writer holds the lock alone, with the options of the index as
// declared, and with none once the index is dropped.
func TestIndexOptionsAnswerWhileTheIndexLockIsHeld(t *testing.T) {
	bs := newTestBadgerStore(t)
	const label, relType = uint16(1), uint16(2)
	if err := bs.CreatePropertyIndexWithOptions(label, "tags", storecontract.PropertyIndexOptions{Elements: true}); err != nil {
		t.Fatal(err)
	}
	if err := bs.CreateRelPropertyIndex(relType, "rec"); err != nil {
		t.Fatal(err)
	}
	type answer struct {
		node, rel       storecontract.PropertyIndexOptions
		nodeOK, relOK   bool
		nodeErr, relErr error
	}
	read := func() answer {
		var a answer
		a.node, a.nodeOK, a.nodeErr = bs.PropertyIndexOptions(label, "tags")
		a.rel, a.relOK, a.relErr = bs.RelPropertyIndexOptions(relType, "rec")
		return a
	}
	held := func() answer {
		bs.idxMu.Lock()
		defer bs.idxMu.Unlock()
		got := make(chan answer, 1)
		go func() { got <- read() }()
		select {
		case a := <-got:
			return a
		case <-time.After(5 * time.Second):
			t.Fatal("the options read waits for the index lock")
			return answer{}
		}
	}
	if a := held(); a.nodeErr != nil || a.relErr != nil || !a.nodeOK || !a.node.Elements || !a.relOK || a.rel.Elements {
		t.Fatalf("options under a held lock: %+v, want the node index with Elements and the relationship index without", a)
	}
	if err := bs.DropPropertyIndex(label, "tags"); err != nil {
		t.Fatal(err)
	}
	if err := bs.DropRelPropertyIndex(relType, "rec"); err != nil {
		t.Fatal(err)
	}
	if a := held(); a.nodeErr != nil || a.relErr != nil || a.nodeOK || a.relOK {
		t.Fatalf("options after the drops: %+v, want none", a)
	}
}
