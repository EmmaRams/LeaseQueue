# Deterministic recovery lab

A single-writer queue for Linux. The CLI and simulator share the same state transitions, byte encoder and recovery parser. All payments are simulated.

## Replay the bug

Run from this directory with Python 3.12:

```sh
python -m unittest -v
python simulate.py --seed 8812 --trace my-trace.jsonl
python simulate.py --seed 8812 --mutant
python simulate.py --seed 8812 --count 1000
```

The mutant deliberately publishes completion without an outbox record. Seed 8812 reaches that transition for order tea, attempt 2, at simulated time 38. The invariant fails immediately. The correct implementation passes the same schedule.

RandomSchedule owns the event order and simulated clock. Worker pauses, storage failures, lost payment replies, corruption and cold reopens interleave with lease actions. The simulator checks durable completion, one intent per completed order, unique debits, retained submitted IDs and a maximum of five attempts. After faults cease, retries drain to sent or dead. It models actions and storage faults, not actual OS scheduling, power loss or Raft traffic.

## Payment gap

```sh
store=$(mktemp -d)
python queue_cli.py "$store" submit job-91 --cents 5000
python queue_cli.py "$store" work
python queue_cli.py "$store" dispatch
python queue_cli.py "$store" dispatch
python queue_cli.py "$store" compact
```

Completion writes a checksummed frame containing done and pending. The ledger reserves the permanent order ID and appends a debit in one SQLite transaction. If its response disappears, retry reconciles the previously paid ID. Expired jobs use exponential backoff and deterministic jitter; the fifth failure moves an order to dead. The CLI takes a filesystem lock per invocation.

Checkpoints replace the file after syncing the replacement, then sync the directory. Recovery discards incomplete trailing appends and rejects damaged full records. Complete suffix deletion is not detectable by the checksums. Permanent deduplication IDs still grow with distinct orders.

Implementation and original experimental results produced with AI assistance.
