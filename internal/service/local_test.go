package service

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	p "leasequeue/internal/protocol"
)

func TestGroupDurability(t *testing.T) {
	path := filepath.Join(t.TempDir(), "jobs")
	key := []byte("key")
	q, err := Open(path, key, 16, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	results := make(chan p.Reply, 32)
	for i := 0; i < 32; i++ {
		go func() {
			r, err := q.Do(ctx, p.Command{Op: "put", ID: fmt.Sprint(i), Cents: int64(1 + i)})
			if err != nil {
				t.Error(err)
			}
			results <- r
		}()
	}
	for i := 0; i < 32; i++ {
		if (<-results).Code != "queued" {
			t.Fatal("enqueue failed")
		}
	}
	if n := q.Close(); n != 2 {
		t.Fatal("expected two frames", n)
	}
	recovered, err := Open(path, key, 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	for i := 0; i < 32; i++ {
		r, err := recovered.Do(ctx, p.Command{Op: "get", ID: fmt.Sprint(i)})
		if err != nil || r.Code != "ready" || r.Cents != int64(1+i) {
			t.Fatal(i, r, err)
		}
	}
}
