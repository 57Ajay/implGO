package spsc

import (
	"context"
	"fmt"
	"math"
	"runtime"
	"slices"
	"testing"
	"time"
)

//	EnqueueBatch(src []T) int
//	DequeueBatch(dst []T) int
//
// Calls transfer the largest available prefix after refreshing a limiting
// snapshot. They return immediately, including on empty input, full or empty
// queues, and batches smaller than a preferred batch size. Only a single
// goroutine inspects the queue's fields, between completed operations.
func TestV5Wrap(t *testing.T) {
	q := New[int](16)
	// Walk an empty queue up to slot 14 using only V4 operations.
	for i := range 14 {
		if !q.Enqueue(i) {
			t.Fatal("failed to set up wrap")
		}
		if got, ok := q.Dequeue(); !ok || got != i {
			t.Fatal("failed to set up wrap")
		}
	}
	values := []int{1, 2, 3, 4, 5, 6, 7, 8}
	if n := q.EnqueueBatch(values); n != 8 {
		t.Fatalf("EnqueueBatch returned %d, want 8", n)
	}
	t.Logf("slots 14..15 = %v, slots 0..5 = %v, tail = %d", q.data[14:], q.data[:6], q.tail.Load())
	if !slices.Equal(q.data[14:], []int{1, 2}) || !slices.Equal(q.data[:6], []int{3, 4, 5, 6, 7, 8}) {
		t.Fatalf("incorrect wrap, physical slots = %v", q.data)
	}
	if q.producerTail != 22 || q.tail.Load() != 22 {
		t.Fatal("both tail counters should be 22 after writing eight values")
	}
	out := make([]int, 8)
	if n := q.DequeueBatch(out); n != 8 || !slices.Equal(out, values) {
		t.Fatalf("DequeueBatch returned %d, dst = %v, want 8 and %v", n, out, values)
	}
	if q.consumerHead != 22 || q.head.Load() != 22 {
		t.Fatal("both head counters should be 22 after reading eight values")
	}
	t.Logf("dequeued = %v, head = %d", out, q.head.Load())
}

func TestV5PartialAndRetry(t *testing.T) {
	q := New[int](4)
	if !q.Enqueue(1) || !q.Enqueue(2) {
		t.Fatal("prefill failed")
	}
	src := []int{3, 4, 5, 6, 7}
	n := q.EnqueueBatch(src)
	if n != 2 {
		t.Fatalf("two free slots, accepted %d items", n)
	}
	if q.EnqueueBatch(src[n:]) != 0 {
		t.Fatal("full queue accepted more items")
	}
	if !slices.Equal(src, []int{3, 4, 5, 6, 7}) {
		t.Fatalf("modified source %v", src)
	}
	src[0] = 99 // A successfully enqueued int must be independent of src.
	dst := []int{-1, -1, -1, -1, -1, -1}
	if k := q.DequeueBatch(dst); k != 4 || !slices.Equal(dst, []int{1, 2, 3, 4, -1, -1}) {
		t.Fatalf("got n=%d, dst=%v, want four values and two untouched sentinels", k, dst)
	}
	if k := q.EnqueueBatch(src[n:]); k != 3 {
		t.Fatalf("retry accepted %d, want 3", k)
	}
	for _, want := range []int{5, 6, 7} {
		if v, ok := q.Dequeue(); !ok || v != want {
			t.Fatalf("got (%d,%t), want (%d,true)", v, ok, want)
		}
	}
	if q.DequeueBatch(dst) != 0 || !slices.Equal(dst, []int{1, 2, 3, 4, -1, -1}) {
		t.Fatal("empty queue must leave dst untouched and return 0")
	}
}

func TestV5ZeroLengthAndCapacityOne(t *testing.T) {
	q := New[int](1)
	buf := []int{99}
	if q.EnqueueBatch(nil) != 0 || q.EnqueueBatch(buf[:0]) != 0 {
		t.Fatal("consumed empty source")
	}
	if n := q.EnqueueBatch([]int{7, 8}); n != 1 {
		t.Fatalf("capacity one accepted %d, want 1", n)
	}
	if q.DequeueBatch(nil) != 0 || q.DequeueBatch(buf[:0]) != 0 || buf[0] != 99 {
		t.Fatal("zero-length destination changed state")
	}
	if n := q.DequeueBatch(buf); n != 1 || buf[0] != 7 {
		t.Fatalf("got %v (n=%d), want [7]", buf, n)
	}
	if q.tail.Load() != 1 || q.head.Load() != 1 {
		t.Fatal("empty calls must not advance counters")
	}
}

func TestV5RefreshBeforeShortTransfer(t *testing.T) {
	q := New[int](8)
	for i := 1; i <= 7; i++ {
		if !q.Enqueue(i) {
			t.Fatal("prefill failed")
		}
	}
	for i := 1; i <= 3; i++ {
		if v, ok := q.Dequeue(); !ok || v != i {
			t.Fatal("prefill drain failed")
		}
	}
	// cachedHead can suggest one free slot. The consumer has freed three more.
	if n := q.EnqueueBatch([]int{8, 9, 10, 11}); n != 4 {
		t.Fatalf("accepted %d, want 4. Refresh head before returning a short write", n)
	}
	// cachedTail can suggest four readable slots. Another four are ready.
	dst := make([]int, 8)
	if n := q.DequeueBatch(dst); n != 8 || !slices.Equal(dst, []int{4, 5, 6, 7, 8, 9, 10, 11}) {
		t.Fatalf("got %d, dst=%v. Refresh tail before returning a short read", n, dst)
	}
}

func TestV5ClearOnlyConsumedSlots(t *testing.T) {
	q := New[*int](4)
	a, b, c := 1, 2, 3
	for range 3 {
		if !q.Enqueue(&a) {
			t.Fatal("setup enqueue failed")
		}
		if _, ok := q.Dequeue(); !ok {
			t.Fatal("setup dequeue failed")
		}
	}
	if q.EnqueueBatch([]*int{&a, &b, &c, nil}) != 4 {
		t.Fatal("failed to fill wrapped queue")
	}
	dst := make([]*int, 2)
	if q.DequeueBatch(dst) != 2 || dst[0] != &a || dst[1] != &b {
		t.Fatal("wrong first pair")
	}
	if q.data[3] != nil || q.data[0] != nil {
		t.Fatal("clear both consumed regions before releasing them")
	}
	if q.data[1] != &c {
		t.Fatal("cleared an unread pointer")
	}
	if q.DequeueBatch(dst) != 2 || dst[0] != &c || dst[1] != nil {
		t.Fatal("wrong second pair, nil is a valid payload")
	}
	if q.data[1] != nil {
		t.Fatal("queue retained a consumed pointer")
	}
}

func TestV5CounterRollover(t *testing.T) {
	q := New[int](4)
	const start uint64 = math.MaxUint64 - 1
	q.head.Store(start)
	q.tail.Store(start)
	q.producerTail, q.consumerHead = start, start
	q.cachedHead, q.cachedTail = start, start
	if q.EnqueueBatch([]int{1, 2, 3, 4, 5}) != 4 || q.producerTail != 2 || q.tail.Load() != 2 {
		t.Fatal("expected four items and tail counters at 2 across uint64 rollover")
	}
	dst := make([]int, 5)
	if q.DequeueBatch(dst) != 4 || q.consumerHead != 2 || q.head.Load() != 2 || !slices.Equal(dst, []int{1, 2, 3, 4, 0}) {
		t.Fatalf("expected head counters at 2 and FIFO across rollover, dst=%v", dst)
	}
}

func TestV5SteadyStateAllocations(t *testing.T) {
	q := New[int](8)
	src := []int{1, 2, 3, 4, 5}
	dst := make([]int, len(src))
	allocs := testing.AllocsPerRun(1000, func() {
		if q.EnqueueBatch(src) != len(src) || q.DequeueBatch(dst) != len(src) || !slices.Equal(src, dst) {
			t.Fatal("invalid transfer during allocation test")
		}
	})
	if allocs != 0 {
		t.Fatalf("got %v allocations per round trip, want zero", allocs)
	}
}

// Unequal widths force partial transfers. The producer reuses its input
// buffer and retries only the portion the queue has yet to accept.
func TestV5ConcurrentFIFO(t *testing.T) {
	for _, capacity := range []int{1, 8, 64} {
		t.Run(fmt.Sprint(capacity), func(t *testing.T) {
			v5Transfer(t, capacity, 13, 7, 20003)
		})
	}
}

// Each op counts one ordered uint64 transferred from producer to consumer.
// This includes filling the source, retries, and checking every result.
// Compare with BenchmarkSPSCHandoff at identical GOMAXPROCS settings.
// msgs/write is the mean number of messages per successful batch enqueue.
func BenchmarkSPSCBatchHandoff(b *testing.B) {
	for _, width := range []int{1, 8, 32, 128} {
		b.Run(fmt.Sprintf("batch=%d", width), func(b *testing.B) {
			v5Transfer(b, 4096, width, width, b.N)
		})
	}
}

func v5Transfer(tb testing.TB, capacity, sendWidth, recvWidth, total int) {
	tb.Helper()
	q := New[uint64](capacity)
	src := make([]uint64, sendWidth)
	dst := make([]uint64, recvWidth)
	b, timed := tb.(*testing.B)
	ctx := tb.Context()
	if !timed {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
	}
	start := make(chan struct{})
	stop := make(chan struct{})
	done := make(chan struct{})
	expired := ctx.Done()
	var producerErr error
	writes := 0
	go func() {
		defer close(done)
		<-start
		for base := 0; base < total; {
			chunk := src[:min(len(src), total-base)]
			for i := range chunk {
				chunk[i] = uint64(base + i + 1)
			}
			for len(chunk) > 0 {
				n := q.EnqueueBatch(chunk)
				if n < 0 || n > len(chunk) {
					producerErr = fmt.Errorf("EnqueueBatch returned %d for %d values", n, len(chunk))
					return
				}
				if n == 0 {
					select {
					case <-stop:
						return
					case <-expired:
						return
					default:
						runtime.Gosched()
					}
					continue
				}
				writes++
				base += n
				chunk = chunk[n:]
			}
		}
	}()
	defer func() { close(stop); <-done }()
	if timed {
		b.ReportAllocs()
		b.ResetTimer()
	}
	close(start)
	for received := 0; received < total; {
		out := dst[:min(len(dst), total-received)]
		n := q.DequeueBatch(out)
		if n == 0 {
			select {
			case <-expired:
				tb.Fatalf("timed out after %d messages", received)
			case <-done:
				if producerErr != nil {
					tb.Fatal(producerErr)
				}
				// The producer may have published after our first read.
				n = q.DequeueBatch(out)
				if n == 0 {
					tb.Fatalf("producer finished but message %d was missing", received+1)
				}
			default:
				runtime.Gosched()
				continue
			}
		}
		if n < 0 || n > len(out) {
			tb.Fatalf("DequeueBatch returned %d for %d slots", n, len(out))
		}
		for i, v := range out[:n] {
			if want := uint64(received + i + 1); v != want {
				tb.Fatalf("received %d, want %d", v, want)
			}
		}
		received += n
	}
	select {
	case <-done:
	case <-expired:
		tb.Fatal("producer failed to finish")
	}
	if timed {
		b.StopTimer()
	}
	if producerErr != nil {
		tb.Fatal(producerErr)
	}
	if q.DequeueBatch(dst) != 0 {
		tb.Fatal("unexpected messages left over")
	}
	if timed {
		b.ReportMetric(float64(total)/b.Elapsed().Seconds(), "msgs/s")
		b.ReportMetric(float64(total)/float64(writes), "msgs/write")
	}
}
