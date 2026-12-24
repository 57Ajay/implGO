package spsc

import (
	"runtime"
	"sync/atomic"
	"testing"

	"golang.org/x/sys/cpu"
)

func BenchmarkCompareSPSC(b *testing.B) {
	b.Run("Reuse", func(b *testing.B) {
		b.Run("version=V3", benchReuseV3)
		b.Run("version=V4", BenchmarkSPSCReuse)
	})
	b.Run("Handoff", func(b *testing.B) {
		b.Run("version=V3", benchHandoffV3)
		b.Run("version=V4", BenchmarkSPSCHandoff)
	})
}

// V3 caches only the opposite side's published index. Each side loads
// its own position from the atomic field on every call.
type benchQueueV3[T any] struct {
	data       []T
	head       atomic.Uint64
	cachedTail uint64
	_          cpu.CacheLinePad
	tail       atomic.Uint64
	cachedHead uint64
}

func newBenchQueueV3[T any](capacity int) *benchQueueV3[T] {
	if capacity <= 0 || capacity&(capacity-1) != 0 {
		panic("capacity must be positive and power of 2")
	}
	return &benchQueueV3[T]{data: make([]T, capacity)}
}

func (q *benchQueueV3[T]) Enqueue(value T) bool {
	tail := q.tail.Load()
	size := tail - q.cachedHead
	capacity := uint64(cap(q.data))
	if size == capacity {
		q.cachedHead = q.head.Load()
		if tail-q.cachedHead == capacity {
			return false
		}
	}
	idx := tail & (capacity - 1)
	q.data[idx] = value
	q.tail.Store(tail + 1)
	return true
}

func (q *benchQueueV3[T]) Dequeue() (T, bool) {
	var zero T
	head := q.head.Load()
	if q.cachedTail == head {
		q.cachedTail = q.tail.Load()
		if q.cachedTail == head {
			return zero, false
		}
	}
	idx := head & (uint64(cap(q.data)) - 1)
	value := q.data[idx]
	q.data[idx] = zero
	q.head.Store(head + 1)
	return value, true
}

// Match the original QueueReuse workload. One goroutine recycles 4,096
// existing 1 KiB slices. Each operation is one dequeue and one enqueue.
func benchReuseV3(b *testing.B) {
	const depth = 4096
	q := newBenchQueueV3[[]byte](depth)
	for range depth {
		if !q.Enqueue(make([]byte, 1024)) {
			b.Fatal("queue filled before reaching capacity")
		}
	}
	b.ReportAllocs()
	for b.Loop() {
		buf, ok := q.Dequeue()
		if !ok || !q.Enqueue(buf) {
			b.Fatal("failed to recycle a buffer")
		}
	}
	if seconds := b.Elapsed().Seconds(); seconds > 0 {
		b.ReportMetric(float64(b.N)/seconds, "pairs/s")
	}
}

// One producer hands off b.N ordered integers to one consumer. The timer
// includes retries and sequence checks. Only the benchmark yields on failure.
// Run with -cpu=2 or higher to allow the two goroutines to run in parallel.
func benchHandoffV3(b *testing.B) {
	q := newBenchQueueV3[uint64](4096)
	n := uint64(b.N)
	start := make(chan struct{})
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		<-start
		for seq := uint64(1); seq <= n; seq++ {
			for !q.Enqueue(seq) {
				select {
				case <-stop:
					return
				default:
					runtime.Gosched()
				}
			}
		}
	}()
	defer func() {
		close(stop)
		<-done
	}()
	b.ReportAllocs()
	b.ResetTimer()
	close(start)
	for want := uint64(1); want <= n; {
		got, ok := q.Dequeue()
		if !ok {
			select {
			case <-done:
				// The last enqueue may have happened after the empty read.
				got, ok = q.Dequeue()
				if !ok {
					b.Fatalf("producer finished before message %d was received", want)
				}
			default:
				runtime.Gosched()
				continue
			}
		}
		if got != want {
			b.Fatalf("got message %d, want %d", got, want)
		}
		want++
	}
	<-done
	b.StopTimer()
	if _, ok := q.Dequeue(); ok {
		b.Fatal("unexpected extra message")
	}
	if seconds := b.Elapsed().Seconds(); seconds > 0 {
		b.ReportMetric(float64(b.N)/seconds, "msgs/s")
	}
}
