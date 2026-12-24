package spsc

import (
	"context"
	"fmt"
	"math"
	"runtime"
	"testing"
	"time"
)

// The slot, cache and rollover checks inspect private state only while
// the queue is idle. The concurrent test uses only the public API.
func TestNewRejectsInvalidCapacity(t *testing.T) {
	for _, capacity := range []int{-8, -1, 0, 3, 6, 17} {
		t.Run(fmt.Sprint(capacity), func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatalf("New[int](%d) should panic", capacity)
				}
			}()
			New[int](capacity)
		})
	}
}

func TestCapacityAndFIFO(t *testing.T) {
	for _, capacity := range []int{1, 2, 8, 64} {
		t.Run(fmt.Sprint(capacity), func(t *testing.T) {
			q := New[int](capacity)
			for cycle := range 4 {
				if v, ok := q.Dequeue(); ok || v != 0 {
					t.Fatalf("empty Dequeue = (%d, %t), want (0, false)", v, ok)
				}
				base := cycle * capacity
				for i := range capacity {
					if !q.Enqueue(base + i) {
						t.Fatalf("queue rejected item %d of %d", i+1, capacity)
					}
				}
				if q.Enqueue(-1) {
					t.Fatal("full queue accepted another item")
				}
				for i := range capacity {
					want := base + i
					if got, ok := q.Dequeue(); !ok || got != want {
						t.Fatalf("Dequeue = (%d, %t), want (%d, true)", got, ok, want)
					}
				}
			}
		})
	}
}

func TestWrapWithUnreadItems(t *testing.T) {
	q := New[int](8)
	// Keep six values outstanding while repeatedly crossing the array boundary.
	for i := range 6 {
		if !q.Enqueue(i) {
			t.Fatalf("prefill failed at %d", i)
		}
	}
	for i := range 1000 {
		if v, ok := q.Dequeue(); !ok || v != i {
			t.Fatalf("Dequeue = (%d, %t), want (%d, true)", v, ok, i)
		}
		if !q.Enqueue(i + 6) {
			t.Fatalf("Enqueue(%d) failed with space available", i+6)
		}
	}
	for i := 1000; i < 1006; i++ {
		if v, ok := q.Dequeue(); !ok || v != i {
			t.Fatalf("drain = (%d, %t), want (%d, true)", v, ok, i)
		}
	}
}

func TestSlotClearedAndNilPayload(t *testing.T) {
	q := New[*int](1)
	value := 42
	if !q.Enqueue(&value) {
		t.Fatal("failed to enqueue pointer")
	}
	if got, ok := q.Dequeue(); !ok || got != &value {
		t.Fatal("failed to return the original pointer")
	}
	if q.data[0] != nil {
		t.Fatal("consumed slot still retains a pointer")
	}
	if !q.Enqueue(nil) {
		t.Fatal("failed to enqueue nil")
	}
	if v, ok := q.Dequeue(); !ok || v != nil {
		t.Fatal("a queued nil must return (nil, true)")
	}
	if v, ok := q.Dequeue(); ok || v != nil {
		t.Fatal("empty queue must return (nil, false)")
	}
}

// TestV4Walkthrough inspects the queue between calls in one goroutine.
// A consumer must be able to see even a single item, and a producer must
// be able to reuse a slot as soon as Dequeue has returned.
func TestV4Walkthrough(t *testing.T) {
	q := New[string](2)
	check := func(step string, wantTail, wantHead uint64, slot0, slot1 string) {
		t.Helper()
		tail, head := q.tail.Load(), q.head.Load()
		t.Logf("%-16s slots=%q  producerTail=%d tail=%d  consumerHead=%d head=%d  cachedHead=%d cachedTail=%d",
			step, q.data, q.producerTail, tail, q.consumerHead, head, q.cachedHead, q.cachedTail)
		if q.producerTail != wantTail || tail != wantTail {
			t.Fatalf("%s: producerTail=%d, tail=%d, want both %d", step, q.producerTail, tail, wantTail)
		}
		if q.consumerHead != wantHead || head != wantHead {
			t.Fatalf("%s: consumerHead=%d, head=%d, want both %d", step, q.consumerHead, head, wantHead)
		}
		if q.data[0] != slot0 || q.data[1] != slot1 {
			t.Fatalf("%s: got slots %q, want %q", step, q.data, []string{slot0, slot1})
		}
	}
	enqueue := func(value string, wantOK bool) {
		t.Helper()
		if ok := q.Enqueue(value); ok != wantOK {
			t.Fatalf("Enqueue(%q) returned %t, want %t", value, ok, wantOK)
		}
	}
	dequeue := func(want string, wantOK bool) {
		t.Helper()
		if value, ok := q.Dequeue(); value != want || ok != wantOK {
			t.Fatalf("Dequeue returned (%q, %t), want (%q, %t)", value, ok, want, wantOK)
		}
	}

	check("initial", 0, 0, "", "")
	enqueue("A", true)
	check("enqueue A", 1, 0, "A", "")
	enqueue("B", true)
	check("enqueue B", 2, 0, "A", "B")
	enqueue("C", false)
	check("queue full", 2, 0, "A", "B")
	dequeue("A", true)
	check("dequeue A", 2, 1, "", "B")
	enqueue("C", true)
	check("enqueue C", 3, 1, "C", "B")
	dequeue("B", true)
	check("dequeue B", 3, 2, "C", "")
	dequeue("C", true)
	check("dequeue C", 3, 3, "", "")
	dequeue("", false)
	check("queue empty", 3, 3, "", "")
}

// Stop the producer short of a hypothetical 32-item batch. No extra
// enqueue or flush should be necessary for the consumer to see all 17.
func TestV4ProducerStopsAt17(t *testing.T) {
	q := New[int](64)
	for i := 1; i <= 17; i++ {
		if !q.Enqueue(i) {
			t.Fatalf("could not enqueue item %d", i)
		}
	}
	for i := 1; i <= 17; i++ {
		v, ok := q.Dequeue()
		if !ok || v != i {
			t.Fatalf("producer stopped after 17 enqueues: got (%d, %t), want (%d, true)", v, ok, i)
		}
	}
	if _, ok := q.Dequeue(); ok {
		t.Fatal("queue should be empty after 17 dequeues")
	}
}

// A deterministic schedule tests the refresh-on-boundary policy without
// depending on goroutine scheduling. Both snapshots are private uint64s.
func TestCachedIndices(t *testing.T) {
	q := New[int](4)
	push := func(value int) {
		t.Helper()
		if !q.Enqueue(value) {
			t.Fatalf("Enqueue(%d) rejected a free slot", value)
		}
	}
	pop := func(want int) {
		t.Helper()
		if got, ok := q.Dequeue(); !ok || got != want {
			t.Fatalf("Dequeue = (%d, %t), want (%d, true)", got, ok, want)
		}
	}
	check := func(head, tail uint64) {
		t.Helper()
		if q.cachedHead != head || q.cachedTail != tail {
			t.Fatalf("cachedHead, cachedTail = (%d, %d), want (%d, %d)",
				q.cachedHead, q.cachedTail, head, tail)
		}
	}

	push(1)
	push(2)
	check(0, 0)
	pop(1) // The consumer discovers two published items.
	check(0, 2)

	push(3)
	push(4)
	check(0, 2) // Producer still has the older head snapshot.
	push(5)     // The queue looked full, but the consumer freed one slot.
	check(1, 2)
	if q.Enqueue(6) {
		t.Fatal("accepted a sixth item despite a genuinely full queue")
	}

	pop(2)
	check(1, 2) // The second item was covered by the first snapshot.
	pop(3)      // The queue looked empty, but three more items were published.
	check(1, 5)
	pop(4)
	pop(5)
	if _, ok := q.Dequeue(); ok {
		t.Fatal("a genuinely empty queue returned another item")
	}
}

func TestCounterRollover(t *testing.T) {
	q := New[int](4)
	// Seed a reachable empty state two increments before uint64 rollover.
	// Both owners have just refreshed their local snapshots.
	const start uint64 = math.MaxUint64 - 1
	q.head.Store(start)
	q.tail.Store(start)
	q.cachedHead = start
	q.cachedTail = start
	q.producerTail = start
	q.consumerHead = start
	if _, ok := q.Dequeue(); ok {
		t.Fatal("empty queue returned a value immediately before rollover")
	}
	for i := 1; i <= 4; i++ {
		if !q.Enqueue(i) {
			t.Fatalf("Enqueue(%d) failed across rollover", i)
		}
	}
	if q.Enqueue(5) || q.tail.Load() != 2 || q.producerTail != 2 {
		t.Fatal("expected a full queue with both tail counters at 2")
	}
	for i := 1; i <= 4; i++ {
		if v, ok := q.Dequeue(); !ok || v != i {
			t.Fatalf("Dequeue = (%d, %t), want (%d, true)", v, ok, i)
		}
	}
	if _, ok := q.Dequeue(); ok || q.head.Load() != 2 || q.consumerHead != 2 {
		t.Fatal("expected an empty queue with both head counters at 2")
	}
}

func TestSteadyStateAllocations(t *testing.T) {
	q := New[[]byte](8)
	buf := make([]byte, 1024)
	allocs := testing.AllocsPerRun(1000, func() {
		if !q.Enqueue(buf) {
			t.Fatal("unexpected full queue")
		}
		got, ok := q.Dequeue()
		if !ok || len(got) != len(buf) || &got[0] != &buf[0] {
			t.Fatal("expected the original slice")
		}
	})
	if allocs != 0 {
		t.Fatalf("got %v allocations per pair, want zero", allocs)
	}
}

func TestConcurrentFIFO(t *testing.T) {
	// The producer publishes two related words so stale or partial reads
	// are visible. Only the caller retries when the queue is full or empty.
	type message struct{ sequence, check int }
	const total = 20_000
	for _, capacity := range []int{1, 8, 1024} {
		t.Run(fmt.Sprint(capacity), func(t *testing.T) {
			q := New[message](capacity)
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			done := make(chan struct{})
			go func() {
				defer close(done)
				for i := 1; i <= total; i++ {
					for !q.Enqueue(message{i, ^i}) {
						if ctx.Err() != nil {
							return
						}
						runtime.Gosched()
					}
				}
			}()
			defer func() {
				cancel()
				<-done
			}()
			for want := 1; want <= total; {
				if ctx.Err() != nil {
					t.Fatalf("timed out waiting for message %d", want)
				}
				got, ok := q.Dequeue()
				if !ok {
					runtime.Gosched()
					continue
				}
				if got != (message{want, ^want}) {
					t.Fatalf("message %d was %+v", want, got)
				}
				want++
			}
			<-done
			if _, ok := q.Dequeue(); ok {
				t.Fatal("queue still contains data after all messages were received")
			}
		})
	}
}
