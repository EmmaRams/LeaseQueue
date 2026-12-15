// Package service hosts the local single-writer queue and its HTTP interface.
package service

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"log"
	"time"

	p "leasequeue/internal/protocol"
	"leasequeue/internal/wal"
)

type Endpoint interface {
	Do(context.Context, p.Command) (p.Reply, error)
}
type Request struct {
	Cmd  p.Command
	Done chan p.Reply
}

func Call(ctx context.Context, ch chan<- Request, c p.Command) (p.Reply, error) {
	r := Request{c, make(chan p.Reply, 1)}
	select {
	case ch <- r:
	case <-ctx.Done():
		return p.Reply{}, ctx.Err()
	}
	select {
	case result := <-r.Done:
		return result, nil
	case <-ctx.Done():
		return p.Reply{}, ctx.Err()
	}
}

type Local struct {
	input   chan Request
	done    chan struct{}
	journal *wal.Log
}

func (l *Local) Do(ctx context.Context, c p.Command) (p.Reply, error) { return Call(ctx, l.input, c) }

// Close after all clients have returned. Returns the number of commit fsyncs.
func (l *Local) Close() int { close(l.input); <-l.done; l.journal.Close(); return l.journal.Syncs }
func Open(path string, key []byte, batch int, wait time.Duration) (*Local, error) {
	if batch < 1 || batch > 1024 || wait < 0 {
		return nil, fmt.Errorf("invalid batch size or delay")
	}
	m := p.New(key)
	w, err := wal.Open(path, fmt.Sprintf("local-v2/%x", sha256.Sum256(key)), func(data []byte) error {
		var commands []p.Command
		if err := json.Unmarshal(data, &commands); err != nil {
			return err
		}
		for _, c := range commands {
			m.Apply(c)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	l := &Local{make(chan Request, 2048), make(chan struct{}), w}
	go func() {
		defer close(l.done)
		for first := range l.input {
			group := []Request{first}
			if batch > 1 {
				timer := time.NewTimer(wait)
			collect:
				for len(group) < batch {
					select {
					case r, ok := <-l.input:
						if !ok {
							break collect
						}
						group = append(group, r)
					case <-timer.C:
						break collect
					}
				}
				timer.Stop()
			}
			cmds := make([]p.Command, len(group))
			for i, r := range group {
				cmds[i] = r.Cmd
			}
			data, err := json.Marshal(cmds)
			if err != nil {
				log.Fatal(err)
			}
			if err = w.Append(data); err != nil {
				log.Fatal(err)
			}
			for _, r := range group {
				r.Done <- m.Apply(r.Cmd)
			}
		}
	}()
	return l, nil
}
