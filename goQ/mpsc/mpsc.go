// Package mpsc
package mpsc

import (
	"sync"
	"sync/atomic"

	"github.com/57ajay/goQ/spsc"
	"golang.org/x/sys/cpu"
)

type Locked[T any] struct {
	mu    sync.Mutex
	queue *spsc.Queue[T]
}

func NewLocked[T any](capacity int) *Locked[T] {
	return &Locked[T]{
		queue: spsc.New[T](capacity),
	}
}

func (q *Locked[T]) Enqueue(value T) bool {
	q.mu.Lock()
	ok := q.queue.Enqueue(value)
	q.mu.Unlock()
	return ok
}

func (q *Locked[T]) Dequeue() (T, bool) {
	return q.queue.Dequeue()
}

//-----------------------------Lock free------------------------------

type node[T any] struct {
	value T
	next  atomic.Pointer[node[T]]
	seq   uint64
}

type LockFree[T any] struct {
	head     atomic.Pointer[node[T]]
	_        cpu.CacheLinePad
	tail     atomic.Pointer[node[T]]
	capacity uint64
}

func NewLockFree[T any](capacity int) *LockFree[T] {
	if capacity <= 0 || (capacity&(capacity-1) != 0) {
		panic("capacity must be positive and power of 2")
	}

	n := &node[T]{}

	lf := &LockFree[T]{
		capacity: uint64(capacity),
	}
	lf.head.Store(n)
	lf.tail.Store(n)

	return lf
}

func (q *LockFree[T]) Enqueue(value T) bool {
	var n *node[T]

	for {
		tail := q.tail.Load()
		next := tail.next.Load()
		head := q.head.Load()

		if tail != q.tail.Load() {
			continue
		}

		if next != nil {
			q.tail.CompareAndSwap(tail, next)
			continue
		}

		if tail.seq-head.seq >= q.capacity {
			return false
		}

		if n == nil {
			n = &node[T]{value: value}
		}
		n.seq = tail.seq + 1

		if tail.next.CompareAndSwap(nil, n) {
			q.tail.CompareAndSwap(tail, n)
			return true
		}
	}
}

func (q *LockFree[T]) Dequeue() (T, bool) {
	var zero T
	head := q.head.Load()
	next := head.next.Load()
	if next == nil {
		return zero, false
	}

	value := next.value
	next.value = zero
	q.head.Store(next)
	return value, true
}
