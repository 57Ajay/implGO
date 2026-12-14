package queue

import (
	"slices"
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
	for i := 1; i <= 17; i++ {
		q.Enqueue(i)
		requireLen(t, &q, i)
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

func TestWrapAround(t *testing.T) {
	var q Queue[int]
	q.Enqueue(0)
	q.Enqueue(10)
	requireDequeue(t, &q, 0)

	// The freed slot is before the current head.
	q.Enqueue(20)
	requireLen(t, &q, 2)
	requireDequeue(t, &q, 10)
	requireDequeue(t, &q, 20)
}

func TestGrowthAfterWrapAround(t *testing.T) {
	var q Queue[int]
	q.Enqueue(0)
	q.Enqueue(10)
	requireDequeue(t, &q, 0)
	q.Enqueue(20)

	// Logical order is 10, 20 even though 20 occupies the first slot.
	q.Enqueue(30)
	requireLen(t, &q, 3)
	requireDequeue(t, &q, 10)
	requireDequeue(t, &q, 20)
	requireDequeue(t, &q, 30)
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
	q.Enqueue(0)
	q.Enqueue(10)
	requireDequeue(t, &q, 0)
	q.Enqueue(20)
	requireDequeue(t, &q, 10)
	requireDequeue(t, &q, 20)
	requireLen(t, &q, 0)

	// This time the next read starts at a different position in the ring.
	q.Enqueue(42)
	requireDequeue(t, &q, 42)
	requireLen(t, &q, 0)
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
