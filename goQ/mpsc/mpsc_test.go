package mpsc

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"
)

// Start with NewLocked[T](capacity). Uncomment just the LockFree line in
// implementations below after NewLockFree[T](capacity) exists. The interface
// here belongs to the tests only. Both constructors can return concrete pointers.
//
// go test -race -run '^TestMPSC$' -cpu=1,4,8 -count=3 -timeout=90s ./mpsc
// go test -run '^$' -bench '^BenchmarkMPSC$' -cpu=8 -benchmem -benchtime=500ms -count=3 ./mpsc
type testQueue[T any] interface {
	Enqueue(T) bool
	Dequeue() (T, bool)
}

type testFactory[T any] struct {
	name     string
	newQueue func(int) testQueue[T]
}

func implementations[T any]() []testFactory[T] {
	return []testFactory[T]{
		{"Locked", func(n int) testQueue[T] { return NewLocked[T](n) }},
		{"LockFree", func(n int) testQueue[T] { return NewLockFree[T](n) }},
	}
}

func TestMPSC(t *testing.T) {
	for _, version := range implementations[uint64]() {
		t.Run(version.name, func(t *testing.T) {
			t.Run("Boundaries", func(t *testing.T) {
				for _, capacity := range []int{1, 2, 8} {
					q := version.newQueue(capacity)
					for cycle := range 40 {
						if v, ok := q.Dequeue(); ok || v != 0 {
							t.Fatalf("empty queue returned (%d, %t)", v, ok)
						}
						base := cycle * capacity
						for i := range capacity {
							if !q.Enqueue(uint64(base + i)) {
								t.Fatalf("capacity %d rejected item %d", capacity, i)
							}
						}
						if q.Enqueue(999999) {
							t.Fatalf("capacity %d accepted an extra item", capacity)
						}
						for i := range capacity {
							if v, ok := q.Dequeue(); !ok || v != uint64(base+i) {
								t.Fatalf("got (%d,%t), want (%d,true)", v, ok, base+i)
							}
						}
					}
				}
			})
			t.Run("Publication", func(t *testing.T) {
				// One producer returns before the second begins. Both calls
				// must be visible in that order, without further enqueues.
				q := version.newQueue(2)
				for _, v := range []uint64{20, 10} {
					result := make(chan bool, 1)
					go func(x uint64) { result <- q.Enqueue(x) }(v)
					if !<-result {
						t.Fatal("failed to enqueue into available space")
					}
				}
				for _, want := range []uint64{20, 10} {
					if v, ok := q.Dequeue(); !ok || v != want {
						t.Fatalf("got (%d,%t), want %d", v, ok, want)
					}
				}
			})
			t.Run("ConcurrentFull", func(t *testing.T) { checkConcurrentFull(t, version.newQueue(8)) })
			for _, capacity := range []int{1, 8, 1024} {
				t.Run(fmt.Sprintf("Handoff/cap=%d", capacity), func(t *testing.T) {
					checkHandoff(t, version.newQueue(capacity), 4, 10003)
				})
			}
		})
	}
	for _, version := range implementations[*int]() {
		t.Run(version.name+"/NilPayload", func(t *testing.T) {
			q := version.newQueue(1)
			if !q.Enqueue(nil) {
				t.Fatal("nil must be a valid payload")
			}
			if v, ok := q.Dequeue(); !ok || v != nil {
				t.Fatal("queued nil must return (nil,true)")
			}
			if v, ok := q.Dequeue(); ok || v != nil {
				t.Fatal("empty pointer queue must return (nil,false)")
			}
		})
	}
}

// Sixteen producers each try once. With no consumer running, exactly eight
// items fit. Check that the items drained match the successful calls.
func checkConcurrentFull(t *testing.T, q testQueue[uint64]) {
	const producers = 16
	start := make(chan struct{})
	accepted := make(chan uint64, producers)
	var wg sync.WaitGroup
	wg.Add(producers)
	for id := range producers {
		go func(v uint64) {
			defer wg.Done()
			<-start
			if q.Enqueue(v) {
				accepted <- v
			}
		}(uint64(id + 1))
	}
	close(start)
	wg.Wait()
	close(accepted)
	want := make(map[uint64]bool)
	for v := range accepted {
		want[v] = true
	}
	if len(want) != 8 {
		t.Fatalf("%d successful calls for 8 slots", len(want))
	}
	for range 8 {
		v, ok := q.Dequeue()
		if !ok || !want[v] {
			t.Fatalf("missing, unexpected or duplicate item (%d,%t)", v, ok)
		}
		delete(want, v)
	}
	if _, ok := q.Dequeue(); ok {
		t.Fatal("extra message")
	}
}

// One op is one checked message. Each benchmark transfers exactly b.N
// messages in total. Timing includes retries, yields and order checks.
func BenchmarkMPSC(b *testing.B) {
	for _, version := range implementations[uint64]() {
		for _, producers := range []int{1, 2, 4, 8} {
			b.Run(fmt.Sprintf("%s/producers=%d", version.name, producers), func(b *testing.B) {
				checkHandoff(b, version.newQueue(4096), producers, b.N)
			})
		}
	}
}

func checkHandoff(tb testing.TB, q testQueue[uint64], producers, total int) {
	tb.Helper()
	b, timed := tb.(*testing.B)
	ctx := tb.Context()
	if !timed {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
	}
	expired := ctx.Done()
	stop := make(chan struct{})
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(producers)
	next := make([]uint64, producers)
	step := uint64(producers)
	// Producer i sends i+1, i+1+step, ... . Cross-producer interleaving
	// is unconstrained. Per-producer sequence numbers detect loss and duplicates.
	for i := range producers {
		next[i] = uint64(i + 1)
		go func(first uint64) {
			defer wg.Done()
			<-start
			for v := first; v <= uint64(total); v += step {
				for !q.Enqueue(v) {
					select {
					case <-stop:
						return
					case <-expired:
						return
					default:
						runtime.Gosched()
					}
				}
			}
		}(next[i])
	}
	defer func() { close(stop); wg.Wait() }()
	if timed {
		b.ReportAllocs()
		b.ResetTimer()
	}
	close(start)
	for received := 0; received < total; {
		v, ok := q.Dequeue()
		if !ok {
			select {
			case <-expired:
				tb.Fatalf("timed out after %d/%d messages", received, total)
			default:
				runtime.Gosched()
			}
			continue
		}
		if v == 0 || v > uint64(total) {
			tb.Fatalf("out-of-range value %d", v)
		}
		id := (v - 1) % step
		if v != next[id] {
			tb.Fatalf("producer %d: got %d, want %d", id, v, next[id])
		}
		next[id] += step
		received++
	}
	wg.Wait()
	if timed {
		b.StopTimer()
	}
	if _, ok := q.Dequeue(); ok {
		tb.Fatal("extra message after drain")
	}
	if timed {
		b.ReportMetric(float64(total)/b.Elapsed().Seconds(), "msgs/s")
	}
}
