package spinlock

import (
	"sync"
	"testing"
)

// Run alongside spinlock_bench_test.go, which provides reportIncrements.
// Each acquisition still protects one increment. It also protects 10,000
// dependent arithmetic steps so the lock stays held for longer. The steps
// run on a local value to avoid adding shared writes on every iteration.
// Unsigned overflow is intentional. Save the final result outside the timer.
var longCriticalSectionResult uint64

func BenchmarkSpinLockLongParallel(b *testing.B) {
	var mu SpinLock
	var counter int
	var acc uint64 = 1

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			mu.Lock()
			x := acc
			for range 10_000 {
				x = 3*x + 7
			}
			acc = x
			counter++
			mu.Unlock()
		}
	})
	b.StopTimer()
	reportIncrements(b, counter)
	longCriticalSectionResult = acc
}

func BenchmarkMutexLongParallel(b *testing.B) {
	var mu sync.Mutex
	var counter int
	var acc uint64 = 1

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			mu.Lock()
			x := acc
			for range 10_000 {
				x = 3*x + 7
			}
			acc = x
			counter++
			mu.Unlock()
		}
	})
	b.StopTimer()
	reportIncrements(b, counter)
	longCriticalSectionResult = acc
}
