// Package spsc
package spsc

import (
	"sync/atomic"

	"golang.org/x/sys/cpu"
)

type Queue[T any] struct {
	data       []T
	head       atomic.Uint64
	cachedTail uint64
	_          cpu.CacheLinePad
	tail       atomic.Uint64
	cachedHead uint64
}

func New[T any](capacity int) *Queue[T] {
	if capacity <= 0 || (capacity&(capacity-1)) != 0 {
		panic("capacity must be positive and power of 2")
	}
	return &Queue[T]{
		data: make([]T, capacity),
	}
}

func (q *Queue[T]) Enqueue(value T) bool {

	tail := q.tail.Load()
	l := tail - q.cachedHead
	capacity := uint64(cap(q.data))
	if l == capacity {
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

func (q *Queue[T]) Dequeue() (T, bool) {
	var zero T
	headIdx := q.head.Load()

	if q.cachedTail == headIdx {
		q.cachedTail = q.tail.Load()
		if q.cachedTail == headIdx {
			return zero, false
		}
	}

	idx := headIdx & (uint64(cap(q.data)) - 1)
	head := q.data[idx]
	q.data[idx] = zero
	q.head.Store(headIdx + 1)
	return head, true
}
