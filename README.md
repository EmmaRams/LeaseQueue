# LeaseQueue

A worker charges an order, loses its lease, and wakes up after another worker takes over. Can both workers charge the same order?

Two experiments explore that problem: a Go service with a durable queue, fencing tokens, a separate mock payment ledger and three-node Raft replication; and a [Python recovery lab](v3/README.md) with an atomic transactional outbox, deterministic fault injection and journal compaction.

## Run the Go service

Linux, Go 1.23, a C compiler and Python 3.12.

```sh
go test ./...
go build -o leasequeue ./cmd/leasequeue
export LQ_KEY=leasequeue-experiment-only
./leasequeue -mode local -file queue.wal -listen 127.0.0.1:8100 -tick 1s
```

In a second terminal, set the same experiment key and run the mock payment provider:

```sh
export LQ_KEY=leasequeue-experiment-only
./leasequeue -mode pay -file ledger.db -listen 127.0.0.1:8200
```

Submit an order and consume it:

```sh
curl -s -X POST http://127.0.0.1:8100/op -d '{"op":"put","id":"order-1","cents":5000}'
python worker.py --limit 1
```

For Raft, start three processes with distinct WAL files, voter IDs 1 through 3 and the same ordered peer list (for example 127.0.0.1:8100,127.0.0.1:8101,127.0.0.1:8102). Set each process's -listen to its corresponding address and use -mode raft. The worker accepts a comma-separated --queues list. This is a fixed-membership research prototype, not production payment infrastructure.

## Replay a failure

```sh
cd v3
python -m unittest -v
python simulate.py --seed 8812
python simulate.py --seed 8812 --mutant
```

The final command deliberately violates the outbox invariant and must fail. The original benchmark CSVs are included in v3; regenerate them with the benchmark scripts on Linux. Results depend on hardware and workload.

All payments are simulated. The Go/Raft service and Python recovery lab use different on-disk formats and payment protocols.

See [the experimental results, reproduction commands and limitations](docs/EXPERIMENTS.md). Use a private lab only; the HTTP API is unauthenticated.
