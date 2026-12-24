package spsc

import (
	"fmt"
	"math"
	"runtime"
	"testing"
)

// Start two slots before the counters wrap. The producer crosses zero while
// the consumer holds the first slot. This also checks that the two views
// remain disjoint and that cancellation does not lose any committed data.
func TestV6RolloverAndDisjointViews(t *testing.T) {
	q := New[int](4)
	const start uint64 = math.MaxUint64 - 1
	q.head.Store(start)
	q.tail.Store(start)
	q.cachedHead, q.cachedTail = start, start
	q.consumerHead, q.producerTail = start, start

	w := q.Reserve(4)
	if len(w) != 2 {
		t.Fatalf("first span has %d slots, want 2", len(w))
	}
	w[0], w[1] = 10, 20
	q.Commit(1)
	r := q.Acquire(4)
	if len(r) != 1 || r[0] != 10 {
		t.Fatal("expected only 10 after partial commit")
	}
	w = q.Reserve(3)
	if len(w) != 1 || &r[0] == &w[0] {
		t.Fatal("producer must get only slot 3")
	}
	w[0] = 20
	q.Commit(1)
	if q.tail.Load() != 0 || q.producerTail != 0 {
		t.Fatal("tail did not wrap to zero")
	}
	w = q.Reserve(4)
	if len(w) != 2 {
		t.Fatalf("can use slots 0 and 1, got %d slots", len(w))
	}
	w[0], w[1] = 30, 40
	q.Commit(2)
	if len(q.Reserve(1)) != 0 || r[0] != 10 {
		t.Fatal("producer reused a held slot")
	}
	q.Release(1)

	for _, want := range []int{20, 30, 40} {
		r = q.Acquire(1)
		if len(r) != 1 || r[0] != want {
			t.Fatalf("want %d, got %v", want, r)
		}
		q.Release(1)
	}
	if q.head.Load() != 2 || q.tail.Load() != 2 || q.consumerHead != 2 || q.producerTail != 2 {
		t.Fatal("expected all four progress counters to end at 2")
	}
}

// Checks the panic behavior of the submitted V6 methods. A rejected count
// should leave the outstanding view intact so a valid finish still works.
func TestV6InvalidCountsKeepView(t *testing.T) {
	mustPanic := func(f func(int), n int) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Errorf("count %d should panic for a two-slot view", n)
			}
		}()
		f(n)
	}
	q := New[int](4)
	w := q.Reserve(2)
	if len(w) != 2 {
		t.Fatal("expected two slots")
	}
	w[0], w[1] = 10, 20
	mustPanic(q.Commit, -1)
	mustPanic(q.Commit, 3)
	if len(q.Acquire(1)) != 0 {
		t.Fatal("invalid commit published data")
	}
	q.Commit(2)
	r := q.Acquire(2)
	if len(r) != 2 || r[0] != 10 || r[1] != 20 {
		t.Fatal("failed to recover from a rejected commit")
	}
	mustPanic(q.Release, -1)
	mustPanic(q.Release, 3)
	if q.head.Load() != 0 || r[0] != 10 || r[1] != 20 {
		t.Fatal("rejected release modified the view")
	}
	q.Release(2)
	if len(q.Acquire(1)) != 0 {
		t.Fatal("expected an empty queue")
	}
}

// Use alongside the existing tests. One op is one checked message. Msgs/s
// includes payload generation, queue transfer, retries, and verification.
// Both versions write every word on the producer and check every word on
// the consumer. V5 copies via reusable buffers. V6 accesses the ring directly.
//
// go test -run '^$' -bench '^BenchmarkV5V6$' -benchmem -cpu=8 -benchtime=500ms -count=5 ./spsc
func BenchmarkV5V6(b *testing.B) {
	for _, width := range []int{32, 127, 128} {
		for _, view := range []bool{false, true} {
			label := "V5"
			if view {
				label = "V6"
			}
			suffix := fmt.Sprintf("/width=%d/%s", width, label)
			b.Run("8B"+suffix, func(b *testing.B) { benchV5V6[[1]uint64](b, width, view) })
			b.Run("256B"+suffix, func(b *testing.B) { benchV5V6[[32]uint64](b, width, view) })
		}
	}
}

func benchV5V6[T [1]uint64 | [32]uint64](b *testing.B, width int, view bool) {
	const capacity = 4096
	q := New[T](capacity)
	total := b.N
	var zero T
	words := len(zero)
	var src, dst []T
	if !view {
		src = make([]T, width)
		dst = make([]T, width)
	}
	start := make(chan struct{})
	done := make(chan struct{})
	stop := make(chan struct{})
	writes := 0
	go func() {
		defer close(done)
		<-start
		for sent := 0; sent < total; {
			size := min(width, total-sent)
			var chunk []T
			if view {
				chunk = q.Reserve(size)
				if len(chunk) == 0 {
					select {
					case <-stop:
						return
					default:
						runtime.Gosched()
						continue
					}
				}
			} else {
				chunk = src[:size]
			}
			n := len(chunk)
			for i := range n {
				first := uint64(sent + i + 1)
				for j := range words {
					chunk[i][j] = first + uint64(j)
				}
			}
			if view {
				q.Commit(n)
				writes++
			} else {
				for len(chunk) > 0 {
					k := q.EnqueueBatch(chunk)
					if k == 0 {
						select {
						case <-stop:
							return
						default:
							runtime.Gosched()
							continue
						}
					}
					writes++
					chunk = chunk[k:]
				}
			}
			sent += n
		}
	}()
	defer func() { close(stop); <-done }()
	b.ReportAllocs()
	b.SetBytes(int64(words) * 8)
	b.ResetTimer()
	close(start)
	producerDone := false
	for received := 0; received < total; {
		limit := min(width, total-received)
		var items []T
		if view {
			items = q.Acquire(limit)
		} else {
			n := q.DequeueBatch(dst[:limit])
			items = dst[:n]
		}
		n := len(items)
		if n == 0 {
			if producerDone {
				b.Fatalf("missing message %d after producer finished", received+1)
			}
			// Recheck after seeing done. The last publication may have
			// happened between our empty read and the channel check.
			select {
			case <-done:
				producerDone = true
			default:
				runtime.Gosched()
			}
			continue
		}
		for i := range n {
			first := uint64(received + i + 1)
			for j := range words {
				if got, want := items[i][j], first+uint64(j); got != want {
					b.Fatalf("message %d, word %d: got %d, want %d", first, j, got, want)
				}
			}
		}
		if view {
			q.Release(n)
		}
		received += n
	}
	<-done
	b.StopTimer()
	if _, ok := q.Dequeue(); ok {
		b.Fatal("unexpected extra item")
	}
	b.ReportMetric(float64(total)/b.Elapsed().Seconds(), "msgs/s")
	b.ReportMetric(float64(total)/float64(writes), "msgs/write")
}
