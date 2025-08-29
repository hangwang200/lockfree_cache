package pool

import (
	"errors"
)

var errQFull = errors.New("the queue is full")
var errQEmpty = errors.New("the queue is empty")

type LoopQueue[T any] struct {
	items  []T
	expiry []T
	head   int64
	tail   int64
	size   int64
	isFull bool
}

func NewLoopQueue[T any](size int64) *LoopQueue[T] {
	if size <= 0 {
		return nil
	}
	return &LoopQueue[T]{
		items: make([]T, size),
		size:  size,
	}
}

func (q *LoopQueue[T]) IsEmpty() bool {
	return q.head == q.tail && !q.isFull
}

func (q *LoopQueue[T]) Insert(i T) error {
	if q.isFull {
		return errQFull
	}
	q.items[q.tail] = i
	q.tail = (q.tail + 1) % q.size

	if q.tail == q.head {
		q.isFull = true
	}
	return nil
}

func (q *LoopQueue[T]) Pop() (T, error) {
	if q.IsEmpty() {
		return q.items[0], errQEmpty
	}

	i := q.items[q.head]
	q.head = (q.head + 1) % q.size
	q.isFull = false
	return i, nil

}

func (q *LoopQueue[T]) Reset() {
	q.head = 0
	q.tail = 0
	q.size = 0
	q.isFull = false

	// Clear references to allow GC
	for i := range q.items {
		var zero T
		q.items[i] = zero
	}
}
