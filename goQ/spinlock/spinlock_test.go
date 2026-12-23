package spinlock

import (
	"sync"
	"testing"
)

// One operation is Lock, one ordinary counter increment, then Unlock.
// Keep the lock types concrete so the timed loops avoid interface dispatch.
func BenchmarkSpinLock(b *testing.B) {
	var mu SpinLock
	var counter int

	b.ReportAllocs()
	for b.Loop() {
		mu.Lock()
		counter++
		mu.Unlock()
	}
	reportIncrements(b, counter)
}

func BenchmarkMutex(b *testing.B) {
	var mu sync.Mutex
	var counter int

	b.ReportAllocs()
	for b.Loop() {
		mu.Lock()
		counter++
		mu.Unlock()
	}
	reportIncrements(b, counter)
}

// Each parallel benchmark shares a single lock and counter across all workers.
// RunParallel distributes b.N total increments among them.
func BenchmarkSpinLockParallel(b *testing.B) {
	var mu SpinLock
	var counter int

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			mu.Lock()
			counter++
			mu.Unlock()
		}
	})
	b.StopTimer()
	reportIncrements(b, counter)
}

func BenchmarkMutexParallel(b *testing.B) {
	var mu sync.Mutex
	var counter int

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			mu.Lock()
			counter++
			mu.Unlock()
		}
	})
	b.StopTimer()
	reportIncrements(b, counter)
}

// b.Loop stops the timer automatically. The parallel cases stop it explicitly.
func reportIncrements(b *testing.B, counter int) {
	b.Helper()
	if counter != b.N {
		b.Fatalf("counter = %d, want %d", counter, b.N)
	}
	if elapsed := b.Elapsed().Seconds(); elapsed > 0 {
		b.ReportMetric(float64(counter)/elapsed, "ops/s")
	}
}
