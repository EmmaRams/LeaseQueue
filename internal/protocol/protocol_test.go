package protocol

import "testing"

func TestNextAndFencing(t *testing.T) {
	m := New([]byte("test"))
	for _, id := range []string{"z", "a"} {
		m.Apply(Command{Op: "put", ID: id, Cents: 15})
	}
	next := Command{Op: "next", TTL: 1}
	first := m.Apply(next)
	if first.ID != "z" || m.Apply(next).ID != "a" || m.Apply(next).Code != "empty" {
		t.Fatal("wrong order")
	}
	bad := Command{Op: "ack", ID: "z", Token: 1, Proof: first.Proof}
	if m.Apply(bad).Code != "unpaid" {
		t.Fatal("ticket used as receipt")
	}
	m.Apply(Command{Op: "tick"})
	bad.Proof = Sign(m.Key, "paid", "z", 15, 1)
	if m.Apply(bad).Code != "expired" {
		t.Fatal("accepted expired ack")
	}
	if m.Apply(next).Token != 2 || m.Apply(bad).Code != "stale" {
		t.Fatal("stale token")
	}
	good := Command{Op: "ack", ID: "z", Token: 2, Proof: Sign(m.Key, "paid", "z", 15, 2)}
	if m.Apply(good).Code != "ok" || m.Apply(good).Code != "ok" || m.Apply(next).ID != "a" {
		t.Fatal("idempotent ack")
	}
}

func TestInvalidAmounts(t *testing.T) {
	m := New(nil)
	for _, id := range []string{"", "a/3", "a b"} {
		if m.Apply(Command{Op: "put", ID: id, Cents: 100}).Code != "invalid" {
			t.Fatal(id)
		}
	}
	if m.Apply(Command{Op: "put", ID: "x", Cents: -1}).Code != "invalid" {
		t.Fatal("negative amount")
	}
}
