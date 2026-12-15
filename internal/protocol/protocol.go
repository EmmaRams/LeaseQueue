// Package protocol implements the deterministic state machine shared by local
// group commit and Raft. Logical time advances only through logged Tick events.
package protocol

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
)

type Command struct {
	Op    string `json:"op"`
	ID    string `json:"id,omitempty"`
	Cents int64  `json:"cents,omitempty"`
	TTL   uint64 `json:"ttl,omitempty"`
	Token uint64 `json:"token,omitempty"`
	Proof string `json:"proof,omitempty"`
}

type Reply struct {
	ID    string `json:"id,omitempty"`
	Code  string `json:"code"`
	Cents int64  `json:"cents,omitempty"`
	Token uint64 `json:"token,omitempty"`
	Proof string `json:"proof,omitempty"`
}

type Job struct {
	Cents        int64
	Token, Until uint64
	Done         bool
}

type Machine struct {
	Key   []byte
	Jobs  map[string]Job
	Clock uint64
	order []string
}

func New(key []byte) *Machine { return &Machine{Key: key, Jobs: make(map[string]Job)} }

var validID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,96}$`)

func Valid(id string) bool { return validID.MatchString(id) }

// The ledger validates lease tickets. The queue validates payment receipts.
// The domain prefix prevents reusing a ticket as a receipt.
func Sign(key []byte, domain, id string, cents int64, token uint64) string {
	h := hmac.New(sha256.New, key)
	fmt.Fprintf(h, "%s/%s/%d/%d", domain, id, cents, token)
	return hex.EncodeToString(h.Sum(nil))
}

func Verify(key []byte, domain, id string, cents int64, token uint64, proof string) bool {
	return hmac.Equal([]byte(proof), []byte(Sign(key, domain, id, cents, token)))
}

func (m *Machine) Apply(c Command) Reply {
	if c.Op == "tick" {
		m.Clock++
		return Reply{Code: "tick"}
	}
	if c.Op == "next" {
		if c.TTL == 0 || c.TTL > 86400 {
			return Reply{Code: "invalid"}
		}
		for len(m.order) > 0 && m.Jobs[m.order[0]].Done {
			m.order = m.order[1:]
		}
		for _, id := range m.order {
			j := m.Jobs[id]
			if !j.Done && j.Until <= m.Clock {
				result := m.Apply(Command{Op: "take", ID: id, TTL: c.TTL})
				result.ID = id
				return result
			}
		}
		return Reply{Code: "empty"}
	}
	if !Valid(c.ID) {
		return Reply{Code: "invalid"}
	}
	j, found := m.Jobs[c.ID]
	if c.Op == "put" {
		if c.Cents <= 0 {
			return Reply{Code: "invalid"}
		}
		if found {
			if j.Cents != c.Cents {
				return Reply{Code: "conflict"}
			}
			return Reply{Code: "duplicate"}
		}
		m.Jobs[c.ID] = Job{Cents: c.Cents}
		m.order = append(m.order, c.ID)
		return Reply{Code: "queued"}
	}
	if !found {
		return Reply{Code: "missing"}
	}
	switch c.Op {
	case "take":
		if c.TTL == 0 || c.TTL > 86400 {
			return Reply{Code: "invalid"}
		}
		if j.Done {
			return Reply{Code: "done"}
		}
		if j.Until > m.Clock {
			return Reply{Code: "busy"}
		}
		j.Token++
		j.Until = m.Clock + c.TTL
		m.Jobs[c.ID] = j
		return Reply{Code: "leased", Cents: j.Cents, Token: j.Token, Proof: Sign(m.Key, "ticket", c.ID, j.Cents, j.Token)}
	case "ack":
		if c.Token == 0 || c.Token != j.Token {
			return Reply{Code: "stale"}
		}
		if !Verify(m.Key, "paid", c.ID, j.Cents, c.Token, c.Proof) {
			return Reply{Code: "unpaid"}
		}
		if !j.Done {
			if j.Until <= m.Clock {
				return Reply{Code: "expired"}
			}
			j.Done = true
			m.Jobs[c.ID] = j
		}
		return Reply{Code: "ok"}
	case "get":
		status := "ready"
		if j.Done {
			status = "done"
		} else if j.Until > m.Clock {
			status = "active"
		}
		return Reply{Code: status, Cents: j.Cents, Token: j.Token}
	}
	return Reply{Code: "invalid"}
}
