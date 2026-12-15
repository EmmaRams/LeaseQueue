"""Capture all invocations and responses in each scenario on a single clock."""
import argparse
import concurrent.futures
import gzip
import json
import tempfile
import threading
import time
from pathlib import Path
from lab import Client, Process, expect


def capture(qaddr, paddr, file, n, prefix, failover=None):
    with gzip.open(file, 'wt') as log, concurrent.futures.ThreadPoolExecutor(8) as pool:
        lock = threading.Lock()
        for i in range(n):
            job = f'{prefix}-{i}'

            def call(index, op, **kwargs):
                addr, route = (paddr, '/pay') if op == 'pay' else (qaddr, '/op')
                client = Client(addr, route)
                cmd = dict(op=op, **kwargs)
                if op != 'tick':
                    cmd['id'] = job
                start = time.monotonic_ns()
                result = client(**cmd)
                end = time.monotonic_ns()
                client.connection.close()
                with lock:
                    print(json.dumps(dict(run=job, client=index, call=start,
                                          Return=end, input=cmd, output=result)), file=log)
                return result

            def wave(commands):
                gate = threading.Barrier(len(commands), timeout=5)

                def invoke(item):
                    k, (op, fields) = item
                    gate.wait()
                    return call(k, op, **fields)
                return list(pool.map(invoke, enumerate(commands)))

            def ticket(lease):
                return {k: lease[k] for k in ('token', 'proof', 'cents')}

            def proof(paid):
                return {k: paid[k] for k in ('token', 'proof')}

            wave([('put', dict(cents=750))]*4 + [('get', {})]*2)
            first = next(x for x in wave([('take', dict(ttl=1))]*8) if x['code'] == 'leased')
            expect(call(0, 'ack', **proof(first)), 'unpaid')
            if i % 2:
                expect(call(1, 'pay', **ticket(first)), 'charged')
            if failover and i == 0:
                qaddr = failover()
            wave([('tick', {}), ('get', {}), ('put', dict(cents=10))])
            second = expect(call(0, 'take', ttl=3), 'leased')
            results = wave([('pay', ticket(first))]*3 + [('pay', ticket(second))]*4)
            paid = results[-1]
            wave([('ack', proof(paid))]*3 + [('get', {})]*2 +
                 [('take', dict(ttl=1)), ('tick', {})])
            expect(call(0, 'get'), 'done')
    return qaddr


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('-n', type=int, default=100)
    parser.add_argument('--out', default='results/local.jsonl.gz')
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        with Process(Path(tmp)/'q', flags=('-batch','8')) as q, Process(Path(tmp)/'db', 'pay') as p:
            capture(q.addr, p.addr, args.out, args.n, 'local')
