"""Queue consumer. Never creates an order ID, changes the amount or signs receipts."""
import argparse
import http.client
import json
import sys
import time


def post(addr, route, **body):
    client = http.client.HTTPConnection(addr, timeout=4)
    try:
        client.request('POST', route, json.dumps(body), {'Content-Type': 'application/json'})
        response = client.getresponse()
        if response.status != 200:
            raise OSError(f'{addr} HTTP {response.status}')
        return json.loads(response.read())
    finally:
        client.close()


class Worker:
    def __init__(self, queues, payments, ttl):
        self.queues = queues
        self.payments = payments
        self.ttl = ttl
        self.leader = 0

    def queue(self, **body):
        try:
            return post(self.queues[self.leader], '/op', **body)
        except (OSError, http.client.HTTPException):
            # An ambiguous take may leave a lease behind. It will expire.
            self.leader = (self.leader + 1) % len(self.queues)
            raise

    def step(self):
        lease = self.queue(op='next', ttl=self.ttl)
        if lease['code'] == 'empty':
            return None
        if lease['code'] != 'leased':
            raise ValueError(lease['code'])
        job = lease['id']
        paid = post(self.payments, '/pay', id=job, cents=lease['cents'],
                    token=lease['token'], proof=lease['proof'])
        if paid['code'] == 'stale':
            return None
        if paid['code'] not in ('charged', 'replayed'):
            raise ValueError(f'{job}: {paid["code"]}')
        result = self.queue(op='ack', id=job, token=paid['token'], proof=paid['proof'])
        if result['code'] in ('expired', 'stale'):
            return None
        if result['code'] != 'ok':
            raise ValueError(result['code'])
        return dict(id=job, payment=paid['code'], token=paid['token'])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--queues', default='127.0.0.1:8100', help='comma-separated voters')
    parser.add_argument('--payments', default='127.0.0.1:8200')
    parser.add_argument('--ttl', type=int, default=10)
    parser.add_argument('--limit', type=int, default=0, help='0 keeps polling')
    args = parser.parse_args()
    worker = Worker(args.queues.split(','), args.payments, args.ttl)
    completed = 0
    while not args.limit or completed < args.limit:
        try:
            result = worker.step()
            if result:
                print(json.dumps(result), flush=True)
                completed += 1
            else:
                time.sleep(.2)
        except (OSError, http.client.HTTPException) as exc:
            print(f'Retry after transport error: {exc}', file=sys.stderr)
            time.sleep(.25)


if __name__ == '__main__':
    main()
