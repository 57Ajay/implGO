// Package spinlock
package spinlock

import (
	"runtime"
	"sync/atomic"
)

type SpinLock struct {
	state atomic.Int32
}

// Lock method is implemented as TTAS
// Test-Test-and-set
func (s *SpinLock) Lock() {
	const maxSpins = 32

	for {
		// Test
		for spins := 0; s.state.Load() != 0; {
			spins++
			if spins >= maxSpins {
				runtime.Gosched()
				spins = 0
			}
		}

		// Test And Set
		if s.state.CompareAndSwap(0, 1) {
			return
		}

		// here another goroutine acquired the lock first.
		// So Yield before retrying to reduce contention.
		runtime.Gosched()
	}
}

func (s *SpinLock) Unlock() {
	s.state.Store(0)
}
