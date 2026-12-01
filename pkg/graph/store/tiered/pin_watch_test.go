package tiered

import (
	"bytes"
	"fmt"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// The structural test of the gate rule: over the package's tests (RHO_GATE=1), no goroutine asks, on a shard
// it holds a pin on, for a pin that waits for that pin: one that may write while the shard's handle is
// read-only (the upgrade waits for the readers) or the move's source is read, or one that finds a gate closed
// with no source to read. A gate closes over no pin (tryGateLocked), so every other second ask finds none.
// Each such ask is listed once by its call stack, and the package fails.

type pinWatchLog struct {
	mu   sync.Mutex
	held map[uint64]map[*EventShard]int // goroutine -> shard -> pins
	seen map[string]bool
	asks []string
}

func goroutineID() uint64 {
	var buf [64]byte
	b := bytes.TrimPrefix(buf[:runtime.Stack(buf[:], false)], []byte("goroutine "))
	if i := bytes.IndexByte(b, ' '); i > 0 {
		id, _ := strconv.ParseUint(string(b[:i]), 10, 64)
		return id
	}
	return 0
}

// callers is the call stack inside this module, without the watcher and the checkout itself.
func callers() string {
	pcs := make([]uintptr, 32)
	frames := runtime.CallersFrames(pcs[:runtime.Callers(4, pcs)])
	var sb strings.Builder
	for {
		f, more := frames.Next()
		if strings.Contains(f.Function, "rho-tkg") && !strings.Contains(f.File, "_test.go") {
			file := f.File[strings.LastIndex(f.File, "/")+1:]
			fmt.Fprintf(&sb, "    %s (%s:%d)\n", f.Function[strings.LastIndex(f.Function, "/")+1:], file, f.Line)
		}
		if !more {
			break
		}
	}
	return sb.String()
}

func (l *pinWatchLog) watcher() *pinWatcher {
	return &pinWatcher{
		ask: func(es *EventShard, writable bool) {
			es.shardMu.Lock()
			waits := writable && (es.storeRO || es.moveRead != nil) || es.moveDone != nil && (writable || es.moveRead == nil)
			es.shardMu.Unlock()
			if !waits {
				return
			}
			id := goroutineID()
			l.mu.Lock()
			defer l.mu.Unlock()
			if l.held[id][es] == 0 {
				return
			}
			st := callers()
			if !l.seen[st] {
				l.seen[st] = true
				l.asks = append(l.asks, st)
			}
		},
		got: func(es *EventShard) {
			id := goroutineID()
			l.mu.Lock()
			defer l.mu.Unlock()
			if l.held[id] == nil {
				l.held[id] = map[*EventShard]int{}
			}
			l.held[id][es]++
		},
		drop: func(es *EventShard) {
			id := goroutineID()
			l.mu.Lock()
			defer l.mu.Unlock()
			// A pin dropped by another goroutine than the one that took it: the first holder found.
			for _, gid := range append([]uint64{id}, sortedKeys(l.held)...) {
				if h := l.held[gid]; h[es] > 0 {
					if h[es]--; h[es] == 0 {
						delete(h, es)
					}
					if len(h) == 0 {
						delete(l.held, gid)
					}
					return
				}
			}
		},
	}
}

func sortedKeys(m map[uint64]map[*EventShard]int) []uint64 {
	keys := make([]uint64, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func TestMain(m *testing.M) {
	l := &pinWatchLog{held: map[uint64]map[*EventShard]int{}, seen: map[string]bool{}}
	if os.Getenv("RHO_GATE") != "" {
		pinWatch.Store(l.watcher())
	}
	code := m.Run()
	pinWatch.Store(nil)
	if len(l.asks) > 0 {
		fmt.Printf("FAIL: %d places ask for a pin that waits for one they hold:\n", len(l.asks))
		for _, a := range l.asks {
			fmt.Print(a, "\n")
		}
		code = 1
	}
	os.Exit(code)
}
