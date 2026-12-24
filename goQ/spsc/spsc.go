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
	_            cpu.CacheLinePad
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
