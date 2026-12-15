// Package history is a sequential specification for one order. It shares only
// wire types and the MAC algorithm with the server. No production Apply calls.
package history

import (
	"github.com/anishathalye/porcupine"
	p "leasequeue/internal/protocol"
)

// Time to live is counted down, independent of the server's absolute clock.
// paid tracks the highest token admitted by the separate mock provider.
type state struct {
	amount                  int64
	issued, remaining, paid uint64
	done                    bool
}

func Model(key []byte) porcupine.Model {
	return porcupine.Model{Init: func() any { return state{} }, Step: func(old, input, output any) (bool, any) {
		s, c, r := old.(state), input.(p.Command), output.(p.Reply)
		code := func(k string) (bool, any) { return r == (p.Reply{Code: k}), s }
		switch c.Op {
		case "tick":
			if s.remaining > 0 {
				s.remaining--
			}
			return code("tick")
		case "put":
			if c.Cents <= 0 {
				return code("invalid")
			}
			if s.amount == 0 {
				s.amount = c.Cents
				return code("queued")
			}
			if c.Cents == s.amount {
				return code("duplicate")
			}
			return code("conflict")
		case "pay":
			if c.Cents != s.amount || c.Token == 0 || c.Token > s.issued ||
				c.Proof != p.Sign(key, "ticket", c.ID, s.amount, c.Token) {
				return code("invalid")
			}
			if c.Token < s.paid {
				return code("stale")
			}
			k := "replayed"
			if s.paid == 0 {
				k = "charged"
			}
			s.paid = c.Token
			return r == (p.Reply{Code: k, Token: c.Token, Cents: s.amount, Proof: p.Sign(key, "paid", c.ID, s.amount, c.Token)}), s
		}
		if s.amount == 0 {
			return code("missing")
		}
		switch c.Op {
		case "take":
			if c.TTL == 0 || c.TTL > 86400 {
				return code("invalid")
			}
			if s.done {
				return code("done")
			}
			if s.remaining != 0 {
				return code("busy")
			}
			s.issued++
			s.remaining = c.TTL
			return r == (p.Reply{Code: "leased", Cents: s.amount, Token: s.issued, Proof: p.Sign(key, "ticket", c.ID, s.amount, s.issued)}), s
		case "get":
			k := "ready"
			if s.done {
				k = "done"
			} else if s.remaining > 0 {
				k = "active"
			}
			return r == (p.Reply{Code: k, Cents: s.amount, Token: s.issued}), s
		case "ack":
			if c.Token == 0 || c.Token != s.issued {
				return code("stale")
			}
			if c.Token > s.paid || c.Proof != p.Sign(key, "paid", c.ID, s.amount, c.Token) {
				return code("unpaid")
			}
			if !s.done && s.remaining == 0 {
				return code("expired")
			}
			s.done = true
			return code("ok")
		}
		return false, s
	}}
}
