// Check complete, non-overlapping single-order scenarios from one clock domain.
package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/anishathalye/porcupine"
	"leasequeue/internal/history"
	p "leasequeue/internal/protocol"
)

type pair struct {
	Run          string
	Client       int
	Input        p.Command
	Output       p.Reply
	Call, Return int64
}

func main() {
	key := []byte(os.Getenv("LQ_KEY"))
	if len(key) == 0 {
		log.Fatal("set LQ_KEY to the experiment key")
	}
	m := history.Model(key)
	var ops []porcupine.Operation
	var active string
	seen := map[string]bool{}
	var total, completed, negative int
	var latest, lower int64
	finish := func() {
		if len(ops) == 0 {
			return
		}
		if got := porcupine.CheckOperationsTimeout(m, ops, 5*time.Second); got != porcupine.Ok {
			log.Fatalf("%s: %s", active, got)
		}
		completed++
		// Negative control: turn an observed retry into a second charge.
		for i, op := range ops {
			r := op.Output.(p.Reply)
			if r.Code == "replayed" {
				r.Code = "charged"
				ops[i].Output = r
				if porcupine.CheckOperationsTimeout(m, ops, 5*time.Second) != porcupine.Illegal {
					log.Fatal("missed injected double charge")
				}
				negative++
				break
			}
		}
		ops = nil
	}
	sc := bufio.NewScanner(os.Stdin)
	for sc.Scan() {
		var r pair
		if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
			log.Fatal(err)
		}
		if r.Run == "" || r.Call > r.Return || r.Output.Code == "" || (r.Input.Op != "tick" && r.Input.ID != r.Run) {
			log.Fatal("malformed history")
		}
		if active != r.Run {
			finish()
			if seen[r.Run] {
				log.Fatal("scenario reused")
			}
			active = r.Run
			seen[active] = true
			lower = latest
		}
		if r.Call <= lower {
			log.Fatal("overlapping scenarios")
		}
		if r.Return > latest {
			latest = r.Return
		}
		ops = append(ops, porcupine.Operation{ClientId: r.Client, Input: r.Input, Output: r.Output, Call: r.Call, Return: r.Return})
		total++
	}
	if err := sc.Err(); err != nil {
		log.Fatal(err)
	}
	finish()
	if total == 0 || negative != completed {
		log.Fatal("need at least one retry in every history")
	}
	fmt.Printf("Porcupine: %d/%d linearizable histories, %d operations, %d injected double charges rejected\n", completed, len(seen), total, negative)
}
