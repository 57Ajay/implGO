// Package queue
package queue

import "sync"

type Queue[T any] struct {
	mu    sync.Mutex
	data  []T
	head  int
	tail  int
	count int
}

func (q *Queue[T]) Enqueue(value T) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if cap(q.data) == 0 {
		q.data = make([]T, 16)
		q.data[q.tail] = value
		q.count++
		return
	}
	if q.count == cap(q.data) {
		capacity := cap(q.data)
		data := make([]T, cap(q.data)*2)
		idx := q.head
		for i := range q.count {
			data[i] = q.data[idx]
			idx = (idx + 1) % capacity
		}
		q.data = data
		q.head = 0
		q.tail = q.count - 1
	}
	idx := (q.tail + 1) & (cap(q.data) - 1)
	// (q.tail +1) % cap(q.data)
	// this above line is also O(1)
	// but need more instructions to
	// execute, hence manual if
	// or bitwise `&` op is more
	// performant. btw, this bitwise
	// `&` is only working because we
	// are setting our capacity power
	// of 2.
	q.data[idx] = value
	q.count++
	q.tail = idx
}

func (q *Queue[T]) Dequeue() (T, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	var zero T
	if q.count == 0 {
		return zero, false
	}
	head := q.data[q.head]
	q.data[q.head] = zero
	q.head = (q.head + 1) & (cap(q.data) - 1)
	q.count--
	return head, true
}

func (q *Queue[T]) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()

	return q.count
}
