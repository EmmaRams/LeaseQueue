package ledger

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"

	p "leasequeue/internal/protocol"
)

func TestFencingAloneFails(t *testing.T) {
	var last uint64
	var debits int
	// A pays and disappears before ACK. B's strictly higher token is legal.
	for _, token := range []uint64{1, 2} {
		if token > last {
			debits++
			last = token
		}
	}
	t.Logf("negative control: %d charges for the same order", debits)
	if debits != 2 {
		t.Fatal("expected counterexample")
	}
}

func TestPaymentRaceAndRestart(t *testing.T) {
	key := []byte("test")
	path := filepath.Join(t.TempDir(), "pay.db")
	s, err := Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	pay := func(token uint64, cents int64) string {
		result, e := s.Pay(p.Command{ID: "invoice", Token: token, Cents: cents, Proof: p.Sign(key, "ticket", "invoice", cents, token)})
		if e != nil {
			t.Error(e)
		}
		return result.Code
	}
	results := make(chan string, 64)
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); results <- pay(1, 100) }()
	}
	wg.Wait()
	close(results)
	n := 0
	for r := range results {
		if r == "charged" {
			n++
		} else if r != "replayed" {
			t.Fatal(r)
		}
	}
	if n != 1 {
		t.Fatal(n)
	}
	s.Close()
	s, err = Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if got := fmt.Sprint(pay(2, 100), "/", pay(1, 100), "/", pay(3, 200)); got != "replayed/stale/conflict" {
		t.Fatal(got)
	}
	if got, _ := s.Pay(p.Command{ID: "other", Token: 2, Cents: 500}); got.Code != "invalid" {
		t.Fatal(got)
	}
}

func TestLedgerCrash(t *testing.T) {
	key := []byte("test-key")
	c := p.Command{ID: "x", Cents: 500, Token: 1, Proof: p.Sign(key, "ticket", "x", 500, 1)}
	if point := os.Getenv("LQ_LEDGER_PHASE"); point != "" {
		db, err := Open(os.Getenv("LQ_LEDGER_TMP"), key)
		if err != nil {
			t.Fatal(err)
		}
		db.testHook = func(where string) {
			if where == point {
				os.Exit(86)
			}
		}
		db.Pay(c)
		t.Fatal("cut never ran")
	}
	for _, point := range []string{"reserved", "debited", "committed"} {
		t.Run(point, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "ledger.db")
			proc := exec.Command(os.Args[0], "-test.run=^TestLedgerCrash$")
			proc.Env = append(os.Environ(), "LQ_LEDGER_PHASE="+point, "LQ_LEDGER_TMP="+file)
			var exit *exec.ExitError
			if !errors.As(proc.Run(), &exit) || exit.ExitCode() != 86 {
				t.Fatal("missing child crash")
			}
			db, err := Open(file, key)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			result, err := db.Pay(c)
			if err != nil {
				t.Fatal(err)
			}
			want := "charged"
			if point == "committed" {
				want = "replayed"
			}
			if result.Code != want {
				t.Fatal(result.Code)
			}
			var n int
			if err = db.db.QueryRow("SELECT COUNT(*) FROM debits").Scan(&n); err != nil || n != 1 {
				t.Fatal(err, n)
			}
		})
	}
}
