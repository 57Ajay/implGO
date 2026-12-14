package main

import (
	"fmt"

	"github.com/57ajay/goQ/queue"
)

func main() {
	var q queue.Queue[int]
	q.Enqueue(69)
	q.Enqueue(420)
	q.Enqueue(609)
	q.Enqueue(4020)
	q.Dequeue()
	fmt.Println(q)
}
