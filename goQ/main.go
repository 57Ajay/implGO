package main

import (
	"fmt"
	"sync"

	"github.com/57ajay/goQ/queue"
)

func fill(name string, q *queue.Queue[int]) {
	for i := range 10_000 {
		q.Enqueue(i)
	}

	fmt.Println(name)
}

func main() {
	a := queue.Queue[int]{}

	wg := sync.WaitGroup{}

	wg.Go(func() {
		fill("a", &a)
	})

	wg.Go(func() {
		fill("b", &a)
	})

	wg.Wait()

	fmt.Println("a len: ", a.Len())
}
