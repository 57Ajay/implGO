package spsc

import (
	"runtime"
	"testing"
)

// Match the original QueueReuse workload. One goroutine recycles 4,096
// existing 1 KiB slices. Each operation is one dequeue and one enqueue.
func BenchmarkSPSCReuse(b *testing.B) {
	const depth = 4096
	q := New[[]byte](depth)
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
func BenchmarkSPSCHandoff(b *testing.B) {
	q := New[uint64](4096)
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
