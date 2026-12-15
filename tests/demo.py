"""Replay the counterexample and the fix in a few seconds."""
from pathlib import Path
import json
import sqlite3
import subprocess
import sys
import tempfile
from lab import ROOT, Process, audit, expect, pay, ack


def demo(folder):
    print('One $100 order. Two valid leases. Who gets to charge it?')
    with Process(folder/'jobs') as queue, Process(folder/'ledger', 'pay') as payments:
        q, p = queue.client, payments.client
        order = 'invoice-7'
        expect(q('put', id=order, cents=10000), 'queued')
        a = expect(q('next', ttl=1), 'leased')
        expect(q('tick'), 'tick')
        b = expect(q('next', ttl=2), 'leased')
        print(f"1. A gets token {a['token']}, pauses, then B gets token {b['token']}.")
        print('2. A resumes and reaches the payment service before B.')
        # Side-by-side negative control, driven by the actual issued tokens.
        debits, high = [], 0
        for worker, ticket in [('A', a), ('B', b)]:
            if ticket['token'] > high:
                high = ticket['token']
                debits.append(ticket['cents'])
            paid = expect(pay(p, order, ticket), 'charged' if worker == 'A' else 'replayed')
            status = expect(ack(q, order, paid), 'stale' if worker == 'A' else 'ok')
            print(f"   {worker}   payment={paid['code']:<10} acknowledgment={status['code']}")
        expect(q('get', id=order), 'done')
        audit(folder/'ledger', 1, 10000)
        with sqlite3.connect(folder/'ledger') as c:
            total = c.execute('SELECT sum(cents) FROM debits').fetchone()[0]
        print(f'3. Fencing only: ${sum(debits)/100:.2f}. Stable ID + atomic debit: ${total/100:.2f}.')
        # Exercise the actual worker CLI, including a lost ACK after payment.
        expect(q('put', id='lost-response', cents=10000), 'queued')
        ticket = q('next', ttl=1)
        expect(pay(p, 'lost-response', ticket), 'charged')
        q('tick')
        data = subprocess.check_output([sys.executable, ROOT/'worker.py',
                                        '--queues', queue.addr, '--payments', payments.addr,
                                        '--limit', '1'], timeout=6)
        assert json.loads(data)['payment'] == 'replayed'
        expect(q('get', id='lost-response'), 'done')
        audit(folder/'ledger', 2, 10000)
        print('4. A second order lost its acknowledgment. The worker recovered it without charging again.')


if __name__ == '__main__':
    with tempfile.TemporaryDirectory() as tmp:
        demo(Path(tmp))
