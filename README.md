# LeaseQueue

A worker charges an order, loses its lease, and wakes up after another worker takes over. Can both workers charge the same order?

The [Python recovery lab](v3/README.md) explores atomic completion and payment intent, durable journals, deterministic fault injection, retry backoff and idempotent payments.

```sh
cd v3
python -m unittest -v
python simulate.py --seed 8812
```

Use Python 3.12 on Linux. All payments are simulated.
