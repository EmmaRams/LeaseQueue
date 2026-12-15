"""Crash at append boundaries, reopen the same WAL and reconcile the ledger."""
import argparse
import collections
import http.client
import json
import random
import tempfile
from pathlib import Path
from lab import Process, ack, audit, expect, pay


def run(d, n, seed):
    rng = random.Random(seed)
    path, db = d/'q.wal', d/'pay.db'
    outcomes = collections.Counter()
    with Process(db, 'pay') as service:
        p = service.client
        # Anchor is definitely acknowledged before the first cut.
        with Process(path) as node:
            q = node.client
            expect(q('put', id='anchor', cents=25), 'queued')
            receipt = expect(pay(p, 'anchor', q('take', id='anchor', ttl=1)), 'charged')
            expect(ack(q, 'anchor', receipt), 'ok')
        previous = 'anchor'
        for i in range(n):
            job = f'id-{i}'
            # Crash at a random append phase of PUT, TAKE, ACK, or a
            # following GET (the ACK was definitely observed in case 4).
            cut = rng.randint(1, 12)
            with Process(path, cut=cut) as node:
                q = node.client
                try:
                    expect(q('put', id=job, cents=25), 'queued')
                    lease = expect(q('take', id=job, ttl=1), 'leased')
                    paid = expect(pay(p, job, lease), 'charged')
                    expect(ack(q, job, paid), 'ok')
                    expect(q('get', id=job), 'done')
                    raise AssertionError('injection did not fire')
                except (ConnectionError, http.client.RemoteDisconnected):
                    code = node.proc.wait(timeout=3)
                    assert code == 91 + (cut - 1) % 3, code
                    outcomes[('before_write', 'discard_dirty', 'after_sync')[code-91]] += 1
            with Process(path) as node:
                q = node.client
                expect(q('get', id=previous), 'done')
                expect(q('get', id='anchor'), 'done')
                # Recovery should include precisely the synced prefix.
                state = expect(q('get', id=job), ['missing','ready','active','done','done'][cut//3])
                if state['code'] == 'missing':
                    expect(q('put', id=job, cents=25), 'queued')
                if state['code'] != 'done':
                    q('tick')
                    new = expect(q('take', id=job, ttl=2), 'leased')
                    paid = expect(pay(p, job, new), 'replayed' if cut>=7 else 'charged')
                    expect(ack(q, job, paid), 'ok')
                expect(q('get', id=job), 'done')
                previous = job
                audit(db, i + 2, 25)
        with Process(path) as node:
            for i in range(n):
                expect(node.client('get', id=f'id-{i}'), 'done')
            expect(node.client('get', id='anchor'), 'done')
        print(json.dumps(dict(seed=seed, crashes=n, phases=outcomes, orders=n+1,
                              lost_acks=0, duplicate_charges=0, done=n+1)))


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('-n', type=int, default=300)
    parser.add_argument('--seed', type=int, default=7621)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        run(Path(tmp), args.n, args.seed)
