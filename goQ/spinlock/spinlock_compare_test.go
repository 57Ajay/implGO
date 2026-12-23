package spinlock

import (
	"sync"
	"testing"
)

// Each increment gets its own critical section. Run this test with -race.
func TestSpinLockContendedIncrements(t *testing.T) {
	const workers, increments = 8, 10_000
	var mu SpinLock
	var counter int
	var wg sync.WaitGroup
	start := make(chan struct{})
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			<-start
			for range increments {
				mu.Lock()
				counter++
				mu.Unlock()
			}
		}()
	}
	close(start)
	wg.Wait()
	if counter != workers*increments {
		t.Fatalf("counter = %d, want %d", counter, workers*increments)
	}
}

// BenchmarkLockStrategies measures one lock, increment and unlock per operation.
// CAS and TTAS are test-only controls for the 0/1 atomic.Int32 state.
// Current calls the package's actual Lock method. All three use its Unlock.
// Keep concrete calls in the loops to avoid interface dispatch per operation.
func BenchmarkLockStrategies(b *testing.B) {
	b.Run("CAS", func(b *testing.B) {
		var mu SpinLock
		var counter int
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				for !mu.state.CompareAndSwap(0, 1) {
				}
				counter++
				mu.Unlock()
			}
		})
		b.StopTimer()
		checkStrategyCounter(b, counter)
	})

	b.Run("TTAS", func(b *testing.B) {
		var mu SpinLock
		var counter int
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				// Same acquisition sequence as Current, with the yield removed.
				for {
					for mu.state.Load() == 1 {
					}
					if mu.state.CompareAndSwap(0, 1) {
						break
					}
				}
				counter++
				mu.Unlock()
			}
		})
		b.StopTimer()
		checkStrategyCounter(b, counter)
	})

	b.Run("Current", func(b *testing.B) {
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
		checkStrategyCounter(b, counter)
	})

	b.Run("Mutex", func(b *testing.B) {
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
		checkStrategyCounter(b, counter)
	})
}

func checkStrategyCounter(b *testing.B, counter int) {
	b.Helper()
	if counter != b.N {
		b.Fatalf("counter = %d, want %d", counter, b.N)
	}
	if seconds := b.Elapsed().Seconds(); seconds > 0 {
		b.ReportMetric(float64(counter)/seconds, "ops/s")
	}
}
