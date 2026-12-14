// Package queue
package queue

type Queue[T any] struct {
	count int
	head  int
	tail  int
	data  []T
}

func (q *Queue[T]) Enqueue(value T) {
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
	idx := (q.tail + 1) % cap(q.data)
	q.data[idx] = value
	q.count++
	q.tail = idx
}

func (q *Queue[T]) Dequeue() (T, bool) {
	var zero T
	if q.count == 0 {
		return zero, false
	}
	head := q.data[q.head]
	q.data[q.head] = zero
	q.head = (q.head + 1) % cap(q.data)
	q.count--
	return head, true
}

func (q *Queue[T]) Len() int {
	return q.count
}
