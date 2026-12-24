package mpsc

import (
	"math"
	"testing"
	"time"
)

// Seed a reachable empty state at MaxUint64. No other goroutine can see
// the dummy node during setup. Subsequent operations use the public API.
func TestLockFreeSequenceRollover(t *testing.T) {
	q := NewLockFree[int](2)
	q.head.Load().seq = math.MaxUint64
	if !q.Enqueue(10) {
		t.Fatal("first slot should be free")
	}
	// Head is MaxUint64 and the first item has sequence 0.
	// Run separately so a broken retry loop fails promptly.
	result := make(chan bool, 1)
	go func() { result <- q.Enqueue(20) }()
	select {
	case ok := <-result:
		if !ok {
			t.Fatal("second slot should be free across rollover")
		}
	case <-time.After(time.Second):
		// Moving the head to 0 unblocks the old unsigned ordering check.
		q.Dequeue()
		t.Fatal("Enqueue(20) stalled with one slot free after sequence rollover")
	}
	if q.Enqueue(30) {
		t.Fatal("full queue accepted a third item")
	}
	for _, want := range []int{10, 20} {
		if v, ok := q.Dequeue(); !ok || v != want {
			t.Fatalf("got (%d,%t), want %d", v, ok, want)
		}
	}
	if _, ok := q.Dequeue(); ok {
		t.Fatal("queue should be empty")
	}
}

// Model the exact state after P1 links A but before it tries to advance tail.
// P2 must help P1 and then append B. No sleeps or timing assumptions.
func TestLockFreeHelpLaggingTail(t *testing.T) {
	q := NewLockFree[int](2)
	dummy := q.tail.Load()
	a := &node[int]{value: 10, seq: dummy.seq + 1}
	if !dummy.next.CompareAndSwap(nil, a) {
		t.Fatal("failed to set up lagging tail")
	}
	if !q.Enqueue(20) {
		t.Fatal("P2 failed to append after helping")
	}
	b := a.next.Load()
	if b == nil || b.value != 20 || q.tail.Load() != b {
		t.Fatal("expected dummy -> A -> B, with tail at B")
	}
	if q.tail.CompareAndSwap(dummy, a) {
		t.Fatal("P1's stale CAS unexpectedly succeeded")
	}
	if q.tail.Load() != b {
		t.Fatal("stale tail update moved tail backwards")
	}
	for _, want := range []int{10, 20} {
		if v, ok := q.Dequeue(); !ok || v != want {
			t.Fatalf("got (%d,%t), want %d", v, ok, want)
		}
	}
}

// An item can be consumed as soon as it is linked, even if tail lags.
func TestLockFreeDequeueBeforeTailUpdate(t *testing.T) {
	q := NewLockFree[int](1)
	dummy := q.tail.Load()
	a := &node[int]{value: 42, seq: dummy.seq + 1}
	dummy.next.Store(a)
	if v, ok := q.Dequeue(); !ok || v != 42 {
		t.Fatalf("got (%d,%t), want 42", v, ok)
	}
	if !q.Enqueue(99) {
		t.Fatal("producer did not reclaim the free slot")
	}
	if v, ok := q.Dequeue(); !ok || v != 99 {
		t.Fatalf("got (%d,%t), want 99", v, ok)
	}
}
