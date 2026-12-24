package spsc

import (
	"context"
	"runtime"
	"testing"
	"time"
)

// V6 exercise. Place this beside the V5 tests once the four methods exist.
//
// Producer: Reserve(limit int) []T, Commit(n int)
// Consumer: Acquire(limit int) []T, Release(n int)
//
// Each call returns at most one contiguous span, bounded by the requested
// length, the available slots, and the physical end of the ring. Its capacity
// must equal its length. A zero-length result opens no view. Never wait.
//
// Each side can hold one nonempty view at a time. Finish it before making
// another call on that side, including scalar or batch operations. A valid n
// lies in [0, len(view)]. Completing any prefix ends the whole view. Never
// access the old slice or any pointers into its slots afterward.
// Commit clears the unused suffix and publishes only the chosen prefix.
// Release clears only the consumed prefix. The rest remains queued.
// The tests use q.data directly only while the queue is single-threaded.
//
// go test -run '^TestV6Ownership$' -v ./spsc
// go test -race -run '^TestV6' -cpu=1,2,4,8 -count=3 ./spsc

func TestV6Ownership(t *testing.T) {
	q := New[int](1)
	w := q.Reserve(1)
	if len(w) != 1 || &w[0] != &q.data[0] {
		t.Fatal("Reserve must lend the actual ring slot")
	}
	w[0] = 42
	if len(q.Acquire(1)) != 0 {
		t.Fatal("consumer saw an uncommitted write")
	}
	t.Log("Producer wrote 42. Consumer still sees an empty queue.")
	q.Commit(1)

	r := q.Acquire(1)
	if len(r) != 1 || &r[0] != &q.data[0] || r[0] != 42 {
		t.Fatal("Acquire must lend the committed slot containing 42")
	}
	if len(q.Reserve(1)) != 0 {
		t.Fatal("producer was allowed to overwrite a slot before Release")
	}
	t.Log("Consumer holds 42. Producer still sees a full queue.")
	q.Release(1)

	next := q.Reserve(1)
	if len(next) != 1 {
		t.Fatal("Release should make the slot reusable")
	}
	next[0] = 99
	q.Commit(1)
	if v, ok := q.Dequeue(); !ok || v != 99 {
		t.Fatalf("V4 dequeue got (%v, %v), want (99, true)", v, ok)
	}
	t.Log("After Release the producer reused the slot for 99.")
}

func TestV6WrapAndBounds(t *testing.T) {
	q := New[int](4)
	if len(q.Reserve(0)) != 0 || len(q.Acquire(2)) != 0 {
		t.Fatal("zero request or empty queue should yield an empty view")
	}
	// Leave both counters at 3, with all four slots available.
	for i := 1; i <= 3; i++ {
		if !q.Enqueue(i) {
			t.Fatal("setup enqueue failed")
		}
		if v, ok := q.Dequeue(); !ok || v != i {
			t.Fatal("setup dequeue failed")
		}
	}
	w := q.Reserve(3)
	if len(w) != 1 || cap(w) != 1 || &w[0] != &q.data[3] {
		t.Fatal("only slot 3 is contiguous before wrap")
	}
	w[0] = 10
	q.Commit(1)
	w = q.Reserve(2)
	if len(w) != 2 || cap(w) != 2 || &w[0] != &q.data[0] {
		t.Fatal("expected exactly slots 0 and 1")
	}
	w[0], w[1] = 20, 30
	q.Commit(2)
	r := q.Acquire(8)
	if len(r) != 1 || cap(r) != 1 || r[0] != 10 {
		t.Fatal("read must stop at slot 3")
	}
	q.Release(1)
	r = q.Acquire(8)
	if len(r) != 2 || cap(r) != 2 || r[0] != 20 || r[1] != 30 {
		t.Fatal("expected the two unread items after wrap")
	}
	q.Release(2)
}

func TestV6PrefixesAndCancellation(t *testing.T) {
	q := New[*int](4)
	a, b, c := 10, 20, 30
	w := q.Reserve(3)
	if len(w) != 3 || cap(w) != 3 {
		t.Fatal("expected three writable slots")
	}
	w[0], w[1], w[2] = &a, &b, &c
	q.Commit(2)
	if q.data[2] != nil {
		t.Fatal("discarded write retained a pointer")
	}
	r := q.Acquire(4)
	if len(r) != 2 || r[0] != &a || r[1] != &b {
		t.Fatal("only two items should be published")
	}
	q.Release(1)
	if q.data[0] != nil || q.data[1] != &b {
		t.Fatal("clear only the released prefix")
	}
	r = q.Acquire(4)
	if len(r) != 1 || r[0] != &b {
		t.Fatal("unreleased suffix must be readable again")
	}
	q.Release(0)
	if p, ok := q.Dequeue(); !ok || p != &b {
		t.Fatal("Release(0) consumed data")
	}

	w = q.Reserve(1)
	if len(w) != 1 {
		t.Fatal("missing writable slot")
	}
	w[0] = &c
	q.Commit(0)
	if q.data[2] != nil || len(q.Acquire(4)) != 0 {
		t.Fatal("Commit(0) retained or published data")
	}
}

func TestV6SteadyStateAllocations(t *testing.T) {
	q := New[int](8)
	allocs := testing.AllocsPerRun(1000, func() {
		w := q.Reserve(1)
		if len(w) != 1 {
			t.Fatal("unexpected full queue")
		}
		w[0] = 42
		q.Commit(1)
		r := q.Acquire(1)
		if len(r) != 1 || r[0] != 42 {
			t.Fatal("unexpected read")
		}
		q.Release(1)
	})
	if allocs != 0 {
		t.Fatalf("got %g allocations per round trip, want 0", allocs)
	}
}

func TestV6ConcurrentFIFO(t *testing.T) {
	type pair struct{ seq, check int }
	const total = 20003
	q := New[pair](16)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for next := 1; next <= total; {
			if ctx.Err() != nil {
				return
			}
			limit := min(7, total-next+1)
			w := q.Reserve(limit)
			if len(w) == 0 {
				runtime.Gosched()
				continue
			}
			if len(w) > limit || cap(w) != len(w) {
				t.Error("invalid write view")
				cancel()
				return
			}
			for i := range w {
				w[i] = pair{next, ^next}
				next++
			}
			q.Commit(len(w))
		}
	}()
	defer func() { cancel(); <-done }()
	for want := 1; want <= total; {
		if ctx.Err() != nil {
			t.Fatalf("transfer stopped at message %d", want)
		}
		r := q.Acquire(5)
		if len(r) == 0 {
			runtime.Gosched()
			continue
		}
		if len(r) > 5 || cap(r) != len(r) {
			t.Fatal("invalid read view")
		}
		for _, got := range r {
			if want > total || got != (pair{want, ^want}) {
				t.Fatalf("message %d was %+v", want, got)
			}
			want++
		}
		q.Release(len(r))
	}
	<-done
	if len(q.Acquire(1)) != 0 {
		t.Fatal("extra message after drain")
	}
}
