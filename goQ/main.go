package main

import (
	"fmt"
	"unsafe"

	"golang.org/x/sys/cpu"
)

type check struct {
	name string
	x    cpu.CacheLinePad
	age  int
}

func main() {
	c := check{
		name: "AJAY",
		age:  69,
	}
	fmt.Println(c)
	fmt.Println(unsafe.Sizeof(cpu.CacheLinePad{}))
}
