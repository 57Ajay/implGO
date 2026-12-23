package queue

import (
	"slices"
	"sync"
	"testing"
)

func TestEmptyQueue(t *testing.T) {
	var q Queue[int]

	requireLen(t, &q, 0)
	for range 2 {
		if got, ok := q.Dequeue(); ok || got != 0 {
			t.Fatalf("Dequeue() = (%d, %t), want (0, false)", got, ok)
		}
		requireLen(t, &q, 0)
	}
}

func TestEnqueue(t *testing.T) {
	var q Queue[int]
	q.Enqueue(1)
	requireLen(t, &q, 1)

	// Go one item past the first allocation, then check every value.
	n := cap(q.data) + 1
	for i := 2; i <= n; i++ {
		q.Enqueue(i)
		requireLen(t, &q, i)
	}
	for i := 1; i <= n; i++ {
		requireDequeue(t, &q, i)
	}
}

func TestFIFO(t *testing.T) {
	var q Queue[int]
	q.Enqueue(10)
	q.Enqueue(20)
	q.Enqueue(30)

	requireDequeue(t, &q, 10)
	requireDequeue(t, &q, 20)
	requireDequeue(t, &q, 30)
	requireLen(t, &q, 0)
}

func TestZeroValue(t *testing.T) {
	var q Queue[int]
	q.Enqueue(0)
	requireDequeue(t, &q, 0)
	if got, ok := q.Dequeue(); ok || got != 0 {
		t.Fatalf("Dequeue() after draining = (%d, %t), want (0, false)", got, ok)
	}
}

func TestDuplicateValues(t *testing.T) {
	var q Queue[int]
	values := []int{7, 7, 3, 7, 3}
	for _, v := range values {
		q.Enqueue(v)
	}
	for _, want := range values {
		requireDequeue(t, &q, want)
	}
	requireLen(t, &q, 0)
}

// A slice is a valid message even though it cannot be compared with ==.
func TestSlicePayload(t *testing.T) {
	var q Queue[[]byte]
	q.Enqueue([]byte("goQ"))
	got, ok := q.Dequeue()
	if !ok || !slices.Equal(got, []byte("goQ")) {
		t.Fatalf("Dequeue() = (%q, %t), want (%q, true)", got, ok, "goQ")
	}
	if got, ok := q.Dequeue(); ok || got != nil {
		t.Fatalf("empty Dequeue() = (%#v, %t), want (nil, false)", got, ok)
	}
}

// Check the reference directly so the test is independent of GC timing.
func TestDequeueClearsSlot(t *testing.T) {
	var q Queue[[]byte]
	q.Enqueue([]byte("first"))
	q.Enqueue([]byte("second"))

	for _, want := range []string{"first", "second"} {
		slot := q.head
		got, ok := q.Dequeue()
		if !ok || string(got) != want {
			t.Fatalf("Dequeue() = (%q, %t), want (%q, true)", got, ok, want)
		}
		if q.data[slot] != nil {
			t.Fatalf("slot %d still holds a slice after dequeue", slot)
		}
	}
}

func TestWrapAround(t *testing.T) {
	var q Queue[int]
	n := fillAndWrap(t, &q)
	for want := 2; want <= n+1; want++ {
		requireDequeue(t, &q, want)
	}
}

func TestGrowthAfterWrapAround(t *testing.T) {
	var q Queue[int]
	n := fillAndWrap(t, &q)

	// Growing a wrapped ring must copy from the head, not slot zero.
	q.Enqueue(n + 2)
	requireLen(t, &q, n+1)
	for want := 2; want <= n+2; want++ {
		requireDequeue(t, &q, want)
	}
}

func TestQueueReuse(t *testing.T) {
	var q Queue[int]
	q.Enqueue(0)
	q.Enqueue(10)
	requireDequeue(t, &q, 0)
	requireDequeue(t, &q, 10)
	requireLen(t, &q, 0)

	q.Enqueue(42)
	requireLen(t, &q, 1)
	requireDequeue(t, &q, 42)
	requireLen(t, &q, 0)
}

func TestQueueReuseAfterWrapAround(t *testing.T) {
	var q Queue[int]
	n := fillAndWrap(t, &q)
	for want := 2; want <= n+1; want++ {
		requireDequeue(t, &q, want)
	}
	requireLen(t, &q, 0)

	// This time the next read starts at a different position in the ring.
	q.Enqueue(42)
	requireDequeue(t, &q, 42)
	requireLen(t, &q, 0)
}

// Run these tests with -race. A correct final length alone can hide races.
func TestConcurrentLen(t *testing.T) {
	const n = 10000
	var q Queue[int]
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range n {
			q.Enqueue(i)
		}
	})

	// There is only one producer and no consumer, so Len can only increase
	// or stay the same. No particular intermediate length is required.
	last := 0
	for range n {
		got := q.Len()
		if got < last || got > n {
			t.Errorf("Len() = %d after %d, want a value in [%d, %d]", got, last, last, n)
			break
		}
		last = got
	}
	wg.Wait()
	requireLen(t, &q, n)
}

func TestConcurrentProducers(t *testing.T) {
	const n = 10000
	type message struct {
		producer int
		seq      int
	}
	var q Queue[message]
	var wg sync.WaitGroup
	for p := range 2 {
		wg.Go(func() {
			for i := range n {
				q.Enqueue(message{producer: p, seq: i})
			}
		})
	}
	wg.Wait()
	requireLen(t, &q, 2*n)

	// The producers may interleave in any order. Each producer's sequence
	// must still be 0 through n-1, with no missing or repeated messages.
	var next [2]int
	for i := range 2 * n {
		m, ok := q.Dequeue()
		if !ok {
			t.Fatalf("queue empty after %d messages, want %d", i, 2*n)
		}
		p := m.producer
		if p < 0 || p >= len(next) {
			t.Fatalf("message %d has unknown producer %d", i, p)
		}
		if m.seq != next[p] {
			t.Fatalf("message %d from producer %d has sequence %d, want %d", i, p, m.seq, next[p])
		}
		next[p]++
	}
	if next != [2]int{n, n} {
		t.Fatalf("messages per producer = %v, want %d each", next, n)
	}
	requireLen(t, &q, 0)
}

func TestConcurrentEnqueueDequeue(t *testing.T) {
	// Prefill so even a consumer that runs first can remove n messages.
	// This exercises both ends of the ring without timing or retry loops.
	const n = 1024
	var q Queue[int]
	for i := range n {
		q.Enqueue(i)
	}

	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range n {
			q.Enqueue(n + i)
		}
	})
	// The length may change between calls while the producer is active.
	for want := range n {
		got, ok := q.Dequeue()
		if !ok || got != want {
			t.Errorf("Dequeue() = (%d, %t), want (%d, true)", got, ok, want)
			break
		}
	}
	wg.Wait()
	requireLen(t, &q, n)
	for i := range n {
		requireDequeue(t, &q, n+i)
	}
	requireLen(t, &q, 0)
}

// fillAndWrap leaves a full ring with values 2 through n+1 in FIFO order.
// Use the actual capacity so changes to the initial size still exercise wrapping.
func fillAndWrap(t *testing.T, q *Queue[int]) int {
	t.Helper()
	q.Enqueue(1)
	q.Enqueue(2)
	n := cap(q.data)
	for i := 3; i <= n; i++ {
		q.Enqueue(i)
	}
	requireDequeue(t, q, 1)
	q.Enqueue(n + 1)
	requireLen(t, q, n)
	return n
}

func requireLen[T any](t *testing.T, q *Queue[T], want int) {
	t.Helper()
	if got := q.Len(); got != want {
		t.Fatalf("Len() = %d, want %d", got, want)
	}
}

func requireDequeue(t *testing.T, q *Queue[int], want int) {
	t.Helper()
	before := q.Len()
	got, ok := q.Dequeue()
	if !ok || got != want {
		t.Fatalf("Dequeue() = (%d, %t), want (%d, true)", got, ok, want)
	}
	requireLen(t, q, before-1)
}

// Both benchmarks start with 4,096 distinct 1 KiB buffers. The first
// b.Loop call resets the timer and allocation counters after this setup.
// One pair is one successful dequeue followed by one enqueue. Neither
// benchmark includes a worker, I/O, or application-level payload processing.
const (
	benchDepth       = 4096
	benchPayloadSize = 1024
)

func fillBenchmarkQueue() *Queue[[]byte] {
	var q Queue[[]byte]
	for range benchDepth {
		q.Enqueue(make([]byte, benchPayloadSize))
	}
	return &q
}

func BenchmarkQueueFresh(b *testing.B) {
	q := fillBenchmarkQueue()
	b.ReportAllocs()
	for b.Loop() {
		if _, ok := q.Dequeue(); !ok {
			b.Fatal("unexpected empty queue")
		}
		q.Enqueue(make([]byte, benchPayloadSize))
	}
	if q.Len() != benchDepth {
		b.Fatalf("final length = %d, want %d", q.Len(), benchDepth)
	}
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "pairs/s")
}

func BenchmarkQueueReuse(b *testing.B) {
	q := fillBenchmarkQueue()
	b.ReportAllocs()
	for b.Loop() {
		buf, ok := q.Dequeue()
		if !ok {
			b.Fatal("unexpected empty queue")
		}
		// No other consumer holds this buffer, so we can safely return it.
		q.Enqueue(buf)
	}
	if q.Len() != benchDepth {
		b.Fatalf("final length = %d, want %d", q.Len(), benchDepth)
	}
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "pairs/s")
}
