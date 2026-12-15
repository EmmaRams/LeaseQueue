package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"time"

	"leasequeue/internal/cluster"
	"leasequeue/internal/ledger"
	p "leasequeue/internal/protocol"
	"leasequeue/internal/service"
	"strings"
)

func main() {
	mode := flag.String("mode", "local", "local, raft or pay")
	addr := flag.String("listen", "127.0.0.1:8100", "HTTP listen address")
	path := flag.String("file", "", "WAL or mock ledger path")
	batch := flag.Int("batch", 1, "max local batch")
	delay := flag.Duration("delay", 300*time.Microsecond, "maximum wait to fill a batch")
	tick := flag.Duration("tick", 0, "time between automatic logical ticks (0 for manual)")
	id := flag.Uint64("id", 0, "Raft voter 1..3")
	peers := flag.String("peers", "", "ordered list of three host:port pairs")
	marker := flag.String("isolate-file", "", "test only: suspend peer traffic while this path exists")
	flag.Parse()
	key := []byte(os.Getenv("LQ_KEY"))
	if *path == "" || len(key) < 16 {
		log.Fatal("specify -file and LQ_KEY (at least 16 bytes)")
	}
	mux := http.NewServeMux()
	var engine service.Endpoint
	switch *mode {
	case "raft":
		node, err := cluster.Start(*id, *addr, *path, strings.Split(*peers, ","), key, *marker, mux)
		if err != nil {
			log.Fatal(err)
		}
		engine = node
	case "local":
		local, err := service.Open(*path, key, *batch, *delay)
		if err != nil {
			log.Fatal(err)
		}
		engine = local
	case "pay":
		db, err := ledger.Open(*path, key)
		if err != nil {
			log.Fatal(err)
		}
		mux.HandleFunc("/pay", service.Handler(func(_ context.Context, c p.Command) (p.Reply, error) { return db.Pay(c) }))
	default:
		log.Fatal("unknown mode")
	}
	if engine != nil {
		mux.HandleFunc("/op", service.Handler(engine.Do))
		if *tick > 0 {
			go func() {
				for range time.Tick(*tick) {
					ctx, cancel := context.WithTimeout(context.Background(), time.Second)
					engine.Do(ctx, p.Command{Op: "tick"})
					cancel()
				}
			}()
		}
	}
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(ln.Addr())
	srv := http.Server{Handler: mux, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 6 * time.Second, WriteTimeout: 6 * time.Second, IdleTimeout: 15 * time.Second}
	log.Fatal(srv.Serve(ln))
}
