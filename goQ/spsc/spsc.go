// Package spsc
package spsc

import (
	"sync/atomic"

	"golang.org/x/sys/cpu"
)

type Queue[T any] struct {
	data         []T
	head         atomic.Uint64
	cachedTail   uint64
	consumerHead uint64
	acquired     uint64
	_            cpu.CacheLinePad
	reserved     uint64
	tail         atomic.Uint64
	cachedHead   uint64
	producerTail uint64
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
	if q.reserved != 0 {
		panic("active reservation must be committed first")
	}

	tail := q.producerTail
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
	next := tail + 1
	q.producerTail = next
	q.tail.Store(next)
	return true
}

func (q *Queue[T]) Dequeue() (T, bool) {
	if q.acquired != 0 {
		panic("active acquire must be released first")
	}

	var zero T
	headIdx := q.consumerHead

	if q.cachedTail == headIdx {
		q.cachedTail = q.tail.Load()
		if q.cachedTail == headIdx {
			return zero, false
		}
	}

	idx := headIdx & (uint64(cap(q.data)) - 1)
	head := q.data[idx]
	q.data[idx] = zero
	next := headIdx + 1
	q.consumerHead = next
	q.head.Store(next)
	return head, true
}

func (q *Queue[T]) EnqueueBatch(values []T) int {
	if q.reserved != 0 {
		panic("active reservation must be committed first")
	}
	if len(values) == 0 {
		return 0
	}

	tail := q.producerTail
	capacity := uint64(cap(q.data))
	requested := uint64(len(values))

	free := capacity - (tail - q.cachedHead)
	if free < requested {
		q.cachedHead = q.head.Load()
		free = capacity - (tail - q.cachedHead)
	}

	toWrite := min(requested, free)
	if toWrite == 0 {
		return 0
	}

	start := tail & (capacity - 1)
	first := min(toWrite, capacity-start)
	copy(q.data[start:start+first], values[:first])
	if first < toWrite {
		second := toWrite - first
		copy(q.data[:second], values[first:toWrite])
	}

	next := tail + toWrite
	q.producerTail = next
	q.tail.Store(next)
	return int(toWrite)
}

func (q *Queue[T]) DequeueBatch(dst []T) int {
	if q.acquired != 0 {
		panic("active acquire must be released first")
	}
	if len(dst) == 0 {
		return 0
	}

	head := q.consumerHead
	capacity := uint64(cap(q.data))
	requested := uint64(len(dst))

	available := q.cachedTail - head
	if available < requested {
		q.cachedTail = q.tail.Load()
		available = q.cachedTail - head
	}

	toRead := min(requested, available)
	if toRead == 0 {
		return 0
	}

	start := head & (capacity - 1)
	first := min(toRead, capacity-start)
	copy(dst[:first], q.data[start:start+first])
	clear(q.data[start : start+first])
	if first < toRead {
		second := toRead - first
		copy(dst[first:toRead], q.data[:second])
		clear(q.data[:second])
	}

	next := head + toRead
	q.consumerHead = next
	q.head.Store(next)
	return int(toRead)
}

func (q *Queue[T]) Reserve(n int) []T {
	if q.reserved != 0 {
		panic("active reservation must be committed first")
	}
	if n <= 0 {
		return nil
	}

	capacity := uint64(cap(q.data))
	tail := q.producerTail
	start := tail & (capacity - 1)
	free := capacity - (tail - q.cachedHead)
	requested := uint64(n)
	limit := min(requested, capacity-start)

	if free < limit {
		q.cachedHead = q.head.Load()
		free = capacity - (tail - q.cachedHead)
	}

	if free == 0 {
		return nil
	}

	writable := min(free, limit)
	end := start + writable
	q.reserved = writable
	return q.data[start:end:end]
}

func (q *Queue[T]) Commit(n int) {
	reserved := q.reserved
	if n < 0 || uint64(n) > reserved {
		panic("commit count out of the range")
	}

	if reserved == 0 {
		return
	}

	q.reserved = 0
	tail := q.producerTail
	capacity := uint64(cap(q.data))
	start := tail & (capacity - 1)
	committed := uint64(n)

	if committed < reserved {
		clear(q.data[start+committed : start+reserved])
	}

	if committed > 0 {
		next := tail + committed
		q.producerTail = next
		q.tail.Store(next)
	}

}

func (q *Queue[T]) Acquire(n int) []T {
	if q.acquired != 0 {
		panic("active acquire must be released first")
	}
	if n <= 0 {
		return nil
	}

	capacity := uint64(cap(q.data))
	head := q.consumerHead
	start := head & (capacity - 1)
	available := q.cachedTail - head
	requested := uint64(n)
	limit := min(requested, capacity-start)

	if available < limit {
		q.cachedTail = q.tail.Load()
		available = q.cachedTail - head
	}

	if available == 0 {
		return nil
	}

	readable := min(available, limit)
	end := start + readable
	q.acquired = readable
	return q.data[start:end:end]
}

func (q *Queue[T]) Release(n int) {
	acquired := q.acquired
	if n < 0 || uint64(n) > acquired {
		panic("release count out of range")
	}

	if acquired == 0 {
		return
	}

	q.acquired = 0
	if n == 0 {
		return
	}

	head := q.consumerHead
	capacity := uint64(cap(q.data))
	start := head & (capacity - 1)
	released := uint64(n)

	clear(q.data[start : start+released])

	next := head + released
	q.consumerHead = next
	q.head.Store(next)
}
