"""Pause a worker at two different boundaries. Never sleep to guess its state."""
import argparse
import json
import os
import signal
import sys
import tempfile
from pathlib import Path
from lab import Process, Client, pay, ack, expect, audit


def worker(qaddr, paddr):
    q, p = Client(qaddr), Client(paddr, '/pay')
    for i, job in enumerate(sys.stdin):
        job = job.strip()
        first = expect(q('take', id=job, ttl=1), 'leased')
        if i % 2:
            old = expect(pay(p, job, first), 'charged')
        os.kill(os.getpid(), signal.SIGSTOP)
        if i % 2:
            expect(ack(q, job, old), 'stale')
        elif i % 4 == 2:
            # Counterexample from TLC: A arrives first at the ledger even
            # though B already holds the current lease in the queue.
            old = expect(pay(p, job, first), 'charged')
            expect(ack(q, job, old), 'stale')
        else:
            expect(pay(p, job, first), 'stale')
        print('stale', flush=True)


def run(d, n):
    db = d / 'payments.db'
    with Process(d/'queue.wal') as server, Process(db, 'pay') as ledger:
        q, p = server.client, ledger.client
        import subprocess
        a = subprocess.Popen([sys.executable, __file__, '--worker', server.addr, ledger.addr],
                             stdout=subprocess.PIPE, stdin=subprocess.PIPE, text=True)
        b_first = already_paid = late_a = 0
        try:
            for i in range(n):
                job = f'order-{i}'
                expect(q('put', id=job, cents=10000), 'queued')
                print(job, file=a.stdin, flush=True)
                pid, status = os.waitpid(a.pid, os.WUNTRACED)
                assert pid == a.pid and os.WIFSTOPPED(status) and os.WSTOPSIG(status) == signal.SIGSTOP
                expect(q('tick'), 'tick')
                b = expect(q('take', id=job, ttl=1), 'leased')
                assert b['token'] == 2
                if i % 4 == 2:
                    os.kill(a.pid, signal.SIGCONT)
                    assert a.stdout.readline().strip() == 'stale'
                paid = expect(pay(p, job, b), 'replayed' if i % 4 else 'charged')
                b_first += i % 4 == 0
                already_paid += i % 2
                late_a += i % 4 == 2
                expect(ack(q, job, paid), 'ok')
                if i % 4 != 2:
                    os.kill(a.pid, signal.SIGCONT)
                    assert a.stdout.readline().strip() == 'stale'
                expect(q('get', id=job), 'done')
            a.stdin.close()
            assert a.wait(timeout=5) == 0
        finally:
            if a.poll() is None:
                a.kill()
                a.wait()
        audit(db, n, 10000)
        print(json.dumps(dict(pause_cycles=n, b_first=b_first, a_paid_before_pause=already_paid,
                              a_paid_after_reassignment=late_a,
                              orders=n, total_cents=n*10000, stale_rejections=n,
                              charges=n, duplicate_charges=0, completed=n)))


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--worker', nargs=2)
    parser.add_argument('-n', type=int, default=10000)
    args = parser.parse_args()
    if args.worker:
        worker(*args.worker)
    else:
        with tempfile.TemporaryDirectory() as directory:
            run(Path(directory), args.n)
