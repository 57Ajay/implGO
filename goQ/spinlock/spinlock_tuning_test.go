package spinlock

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"
)

// These test-only controls vary the number of busy reads before yielding
// and whether losing a CAS causes a yield. All cases use SpinLock.Unlock.
func previousTTAS(s *SpinLock) {
	for {
		for s.state.Load() != 0 {
			runtime.Gosched()
		}
		if s.state.CompareAndSwap(0, 1) {
			return
		}
	}
}

func yieldAfterLossOnly(s *SpinLock) {
	for {
		for s.state.Load() != 0 {
			runtime.Gosched()
		}
		if s.state.CompareAndSwap(0, 1) {
			return
		}
		runtime.Gosched()
	}
}

func delayYieldOnly(s *SpinLock) {
	for {
		for spins := 0; s.state.Load() != 0; {
			spins++
			if spins >= 32 {
				runtime.Gosched()
				spins = 0
			}
		}
		if s.state.CompareAndSwap(0, 1) {
			return
		}
	}
}

// Current calls the actual Lock method. Each case pays the same indirect call
// cost. Compare timings within this benchmark. The short case increments an
// ordinary shared counter, while the long case adds 10,000 arithmetic steps.
func BenchmarkTTASTuning(b *testing.B) {
	for _, work := range []string{"Short", "Long"} {
		b.Run(work, func(b *testing.B) {
			for _, policy := range []struct {
				name string
				lock func(*SpinLock)
			}{
				{"Previous", previousTTAS},
				{"YieldAfterLossOnly", yieldAfterLossOnly},
				{"DelayYieldOnly", delayYieldOnly},
				{"Current", (*SpinLock).Lock},
			} {
				b.Run(policy.name, func(b *testing.B) {
					var mu SpinLock
					var counter int
					var acc uint64 = 1
					lock := policy.lock
					b.ReportAllocs()
					b.ResetTimer()
					b.RunParallel(func(pb *testing.PB) {
						if work == "Short" {
							for pb.Next() {
								lock(&mu)
								counter++
								mu.Unlock()
							}
							return
						}
						for pb.Next() {
							lock(&mu)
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
					runtime.KeepAlive(acc)
					if counter != b.N {
						b.Fatalf("counter = %d, want %d", counter, b.N)
					}
				})
			}
		})
	}
}

// BenchmarkFalseSharing uses two writers and assumes 64-byte cache lines.
// Check placement before timing because adjacent fields can straddle a line.
func BenchmarkFalseSharing(b *testing.B) {
	const line = 64
	type adjacent struct {
		a, b atomic.Int64
	}
	type padded struct {
		a atomic.Int64
		_ [56]byte
		b atomic.Int64
	}
	sameLine := func(x, y *atomic.Int64) bool {
		return uintptr(unsafe.Pointer(x))/line == uintptr(unsafe.Pointer(y))/line
	}
	b.Run("Adjacent", func(b *testing.B) {
		var pairs [2]adjacent
		for i := range pairs {
			p := &pairs[i]
			if sameLine(&p.a, &p.b) {
				benchmarkTwoWriters(b, &p.a, &p.b)
				return
			}
		}
		b.Skip("no pair found on the same 64-byte line")
	})
	b.Run("Padded", func(b *testing.B) {
		var p padded
		if unsafe.Offsetof(p.b) != line || sameLine(&p.a, &p.b) {
			b.Skip("unexpected counter layout")
		}
		benchmarkTwoWriters(b, &p.a, &p.b)
	})
}

// Split b.N between the two goroutines so ns/op is per atomic increment.
func benchmarkTwoWriters(b *testing.B, x, y *atomic.Int64) {
	start := make(chan struct{})
	var ready, done sync.WaitGroup
	ready.Add(2)
	done.Add(2)
	write := func(c *atomic.Int64, n int) {
		defer done.Done()
		ready.Done()
		<-start
		for range n {
			c.Add(1)
		}
	}
	n := b.N / 2
	go write(x, n)
	go write(y, b.N-n)
	ready.Wait()
	b.ResetTimer()
	close(start)
	done.Wait()
	b.StopTimer()
	if x.Load() != int64(n) || y.Load() != int64(b.N-n) {
		b.Fatalf("got (%d, %d), want (%d, %d)", x.Load(), y.Load(), n, b.N-n)
	}
}
