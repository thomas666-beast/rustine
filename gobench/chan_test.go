package main

import (
	"sync"
	"sync/atomic"
	"testing"
)

const (
	N      = 100_000
	Rounds = 10_000
	Cap    = 1024
	Spawns = 10_000
)

var sink uint64

func BenchmarkBuffered1p1c(b *testing.B) {
	for i := 0; i < b.N; i++ {
		ch := make(chan uint64, Cap)
		go func() {
			for j := uint64(0); j < N; j++ {
				ch <- j
			}
		}()
		var sum uint64
		for j := 0; j < N; j++ {
			sum += <-ch
		}
		sink = sum
	}
}

func BenchmarkUnbufferedPingPong(b *testing.B) {
	for i := 0; i < b.N; i++ {
		req := make(chan uint64)
		resp := make(chan uint64)
		go func() {
			for v := range req {
				resp <- v + 1
			}
		}()
		var sum uint64
		for j := uint64(0); j < Rounds; j++ {
			req <- j
			sum += <-resp
		}
		close(req)
		sink = sum
	}
}

func BenchmarkSelect2Channels(b *testing.B) {
	for i := 0; i < b.N; i++ {
		a := make(chan uint64, 64)
		c := make(chan uint64, 64)
		go func() {
			for j := uint64(0); j < N/2; j++ {
				a <- j
			}
		}()
		go func() {
			for j := uint64(0); j < N/2; j++ {
				c <- j
			}
		}()
		var sum uint64
		for j := 0; j < N; j++ {
			select {
			case v := <-a:
				sum += v
			case v := <-c:
				sum += v
			}
		}
		sink = sum
	}
}

func BenchmarkSpawn10k(b *testing.B) {
	for i := 0; i < b.N; i++ {
		var n atomic.Uint64
		var wg sync.WaitGroup
		for j := 0; j < Spawns; j++ {
			wg.Add(1)
			go func() {
				n.Add(1)
				wg.Done()
			}()
		}
		wg.Wait()
		sink = n.Load()
	}
}
