// Closed-loop, in-process producers. Measures durable enqueue, not payments.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	p "leasequeue/internal/protocol"
	"leasequeue/internal/service"
)

func one(tmp string, n, workers, batch, trial int) {
	path := filepath.Join(tmp, "bench")
	q, err := service.Open(path, []byte("benchmark"), batch, 300*time.Microsecond)
	if err != nil {
		log.Fatal(err)
	}
	ctx := context.Background()
	latency := make([]float64, n)
	var next atomic.Int64
	var ready, done sync.WaitGroup
	ready.Add(workers)
	done.Add(workers)
	start := make(chan struct{})
	for w := 0; w < workers; w++ {
		go func() {
			defer done.Done()
			ready.Done()
			<-start
			for {
				i := int(next.Add(1)) - 1
				if i >= n {
					return
				}
				c := p.Command{Op: "put", ID: strconv.Itoa(i), Cents: 100}
				t := time.Now()
				r, err := q.Do(ctx, c)
				latency[i] = float64(time.Since(t).Nanoseconds()) / 1e6
				if err != nil || r.Code != "queued" {
					log.Fatal("enqueue failed")
				}
			}
		}()
	}
	ready.Wait()
	t := time.Now()
	close(start)
	done.Wait()
	rate := float64(n) / time.Since(t).Seconds()
	fs := q.Close()
	sort.Float64s(latency)
	fmt.Printf("%d,%d,%d,%d,%d,%.2f,%.4f,%.4f\n", trial, workers, batch, n, fs, rate, latency[(n-1)/2], latency[int(math.Ceil(.99*float64(n)))-1])
	if err = os.Remove(path); err != nil {
		log.Fatal(err)
	}
}
func main() {
	n := flag.Int("n", 1024, "puts per cell")
	reps := flag.Int("trials", 3, "repeats")
	flag.Parse()
	tmp, err := os.MkdirTemp(".", "bench-")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(tmp)
	fmt.Println("trial,workers,batch,puts,syncs,rate,p50_ms,p99_ms")
	var cells [][2]int
	for w := 1; w <= 128; w *= 2 {
		for _, b := range []int{1, 4, 16, 64} {
			cells = append(cells, [2]int{w, b})
		}
	}
	rng := rand.New(rand.NewSource(823))
	for trial := 1; trial <= *reps; trial++ {
		rng.Shuffle(len(cells), func(i, j int) { cells[i], cells[j] = cells[j], cells[i] })
		for _, c := range cells {
			one(tmp, *n, c[0], c[1], trial)
		}
	}
}
