// Package cluster embeds etcd Raft. It owns the durability and application
// boundary, not the election or log-matching algorithm. Fixed three voters.
package cluster

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"hash"
	"io"
	"log"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	p "leasequeue/internal/protocol"
	"leasequeue/internal/service"
	"leasequeue/internal/wal"
)

type record struct {
	Hard    pb.HardState
	Entries []pb.Entry
}
type proposal struct {
	ID      string
	Command p.Command
}
type view struct {
	ID, Leader, Term, Applied uint64
	Digest                    string
}
type Node struct {
	id       uint64
	raw      *raft.RawNode
	memory   *raft.MemoryStorage
	disk     *wal.Log
	machine  *p.Machine
	digest   hash.Hash
	applied  uint64
	requests chan service.Request
	waiting  map[string]chan p.Reply
	status   atomic.Value
	network  *transport
}

func (n *Node) Do(ctx context.Context, c p.Command) (p.Reply, error) {
	return service.Call(ctx, n.requests, c)
}

func (n *Node) install(r record) error {
	if err := n.memory.Append(r.Entries); err != nil {
		return err
	}
	if !raft.IsEmptyHardState(r.Hard) {
		return n.memory.SetHardState(r.Hard)
	}
	return nil
}

func Start(id uint64, addr, path string, peers []string, key []byte, marker string, mux *http.ServeMux) (*Node, error) {
	if len(peers) != 3 || id < 1 || id > 3 || peers[id-1] != addr {
		return nil, fmt.Errorf("need -id 1..3 and three peer addresses matching -listen")
	}
	unique := map[string]bool{}
	for _, a := range peers {
		if unique[a] || a == "" {
			return nil, fmt.Errorf("peer addresses must be unique")
		}
		unique[a] = true
	}
	n := &Node{id: id, memory: raft.NewMemoryStorage(), applied: 1, digest: sha256.New(),
		machine: p.New(key), requests: make(chan service.Request, 128), waiting: make(map[string]chan p.Reply)}
	// Every process starts from the same genesis entry. Replay suffixes in
	// order so conflicting, uncommitted log tails are overwritten on restart.
	snap := pb.Snapshot{Metadata: pb.SnapshotMetadata{
		Index: 1, Term: 1, ConfState: pb.ConfState{Voters: []uint64{1, 2, 3}},
	}}
	if err := n.memory.ApplySnapshot(snap); err != nil {
		return nil, err
	}
	if err := n.memory.SetHardState(pb.HardState{Term: 1, Commit: 1}); err != nil {
		return nil, err
	}
	identity := fmt.Sprintf("raft-v2/%d/%s/%x", id, strings.Join(peers, ","), sha256.Sum256(key))
	disk, err := wal.Open(path, identity, func(data []byte) error {
		var rec record
		if err := json.Unmarshal(data, &rec); err != nil {
			return err
		}
		return n.install(rec)
	})
	if err != nil {
		return nil, err
	}
	n.disk = disk
	hs, _, err := n.memory.InitialState()
	if err != nil {
		return nil, err
	}
	var committed []pb.Entry
	if hs.Commit > 1 {
		committed, err = n.memory.Entries(2, hs.Commit+1, ^uint64(0))
	}
	if err != nil {
		return nil, err
	}
	for _, e := range committed {
		n.apply(e)
	}
	n.raw, err = raft.NewRawNode(&raft.Config{
		ID: id, HeartbeatTick: 1, ElectionTick: 10, Applied: hs.Commit, Storage: n.memory,
		PreVote: true, CheckQuorum: true, DisableProposalForwarding: true,
		MaxSizePerMsg: 256 << 10, MaxInflightMsgs: 64, MaxUncommittedEntriesSize: 4 << 20,
		Logger: &raft.DefaultLogger{Logger: log.New(io.Discard, "", 0)},
	})
	if err != nil {
		return nil, err
	}
	n.network = startTransport(id, peers, key, marker, mux)
	n.publish()
	mux.HandleFunc("/status", func(w http.ResponseWriter, r *http.Request) {
		// Diagnostics only. Ordinary GETs always go through consensus.
		json.NewEncoder(w).Encode(n.status.Load())
	})
	go n.loop()
	return n, nil
}
func (n *Node) publish() {
	s := n.raw.BasicStatus()
	n.status.Store(view{n.id, s.Lead, s.Term, n.applied, fmt.Sprintf("%x", n.digest.Sum(nil))})
}
func (n *Node) apply(e pb.Entry) {
	if e.Index != n.applied+1 || e.Type != pb.EntryNormal {
		log.Fatal("unexpected committed entry")
	}
	n.applied = e.Index
	fmt.Fprintf(n.digest, "%d/%d/%d/", e.Index, e.Term, len(e.Data))
	n.digest.Write(e.Data)
	if len(e.Data) == 0 {
		return
	}
	var prop proposal
	if err := json.Unmarshal(e.Data, &prop); err != nil {
		log.Fatal(err)
	}
	result := n.machine.Apply(prop.Command)
	if ch, ok := n.waiting[prop.ID]; ok {
		ch <- result
		delete(n.waiting, prop.ID)
	}
}

func (n *Node) drain() {
	for n.raw.HasReady() {
		rd := n.raw.Ready()
		if !raft.IsEmptySnap(rd.Snapshot) {
			log.Fatal("snapshots not supported")
		}
		if len(rd.Entries) > 0 || !raft.IsEmptyHardState(rd.HardState) {
			rec := record{rd.HardState, rd.Entries}
			data, err := json.Marshal(rec)
			if err != nil {
				log.Fatal(err)
			}
			if err = n.disk.Append(data); err != nil {
				log.Fatal(err)
			}
			if err = n.install(rec); err != nil {
				log.Fatal(err)
			}
		}
		// Do not acknowledge a vote or log append until it is durable.
		for _, msg := range rd.Messages {
			n.network.send(msg)
		}
		for _, e := range rd.CommittedEntries {
			n.apply(e)
		}
		n.raw.Advance(rd)
	}
	if n.raw.BasicStatus().RaftState != raft.StateLeader {
		for id, ch := range n.waiting {
			ch <- p.Reply{Code: "retry"}
			delete(n.waiting, id)
		}
	}
	n.publish()
}

func (n *Node) loop() {
	tick := time.NewTicker(40 * time.Millisecond)
	n.drain()
	for {
		select {
		case <-tick.C:
			n.raw.Tick()
		case msg := <-n.network.in:
			if err := n.raw.Step(msg); err != nil {
				log.Print(err)
			}
		case id := <-n.network.failed:
			n.raw.ReportUnreachable(id)
		case request := <-n.requests:
			if n.raw.BasicStatus().RaftState != raft.StateLeader {
				request.Done <- p.Reply{Code: "retry"}
				continue
			}
			var nonce [16]byte
			if _, err := rand.Read(nonce[:]); err != nil {
				log.Fatal(err)
			}
			id := fmt.Sprintf("%x", nonce)
			data, err := json.Marshal(proposal{id, request.Cmd})
			if err != nil {
				log.Fatal(err)
			}
			if err = n.raw.Propose(data); err != nil {
				request.Done <- p.Reply{Code: "retry"}
			} else {
				n.waiting[id] = request.Done
			}
		}
		n.drain()
	}
}
