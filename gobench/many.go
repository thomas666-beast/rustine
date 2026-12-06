package main

import (
	"fmt"
	"os"
	"runtime"
	"strconv"
	"sync"
	"time"
)

func main() {
	n := 10000
	if len(os.Args) > 1 {
		n, _ = strconv.Atoi(os.Args[1])
	}
	start := time.Now()
	ch := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-ch
		}()
	}
	time.Sleep(100 * time.Millisecond)
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	fmt.Printf("%d goroutines parked: Sys=%d MiB StackInuse=%d KiB elapsed=%v\n",
		n, m.Sys>>20, m.StackInuse>>10, time.Since(start))
	close(ch)
	wg.Wait()
	fmt.Println("all finished:", time.Since(start))
}
