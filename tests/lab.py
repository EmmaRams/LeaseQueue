"""Isolated experiments. All addresses default to ephemeral loopback ports."""
import contextlib
import http.client
import json
import os
import pathlib
import sqlite3
import subprocess
import time

if not __debug__:
    raise RuntimeError('Run without -O so that all assertions are active')

ROOT = pathlib.Path(__file__).resolve().parents[1]
BINARY = os.environ.get('LQ_BINARY', ROOT / 'bin/leasequeue')
KEY = 'leasequeue-experiment-only'


class Client:
    def __init__(self, addr, route='/op'):
        self.addr, self.route = addr, route
        self.connection = http.client.HTTPConnection(addr, timeout=5)

    def __call__(self, op='', **args):
        data = json.dumps(dict(op=op, **args))
        self.connection.request("POST", self.route, data)
        response = self.connection.getresponse()
        body = response.read()
        if response.status != 200:
            raise RuntimeError((self.addr, response.status, body))
        return json.loads(body)


class Process:
    def __init__(self, path, mode="local", listen="127.0.0.1:0", flags=(), cut=None):
        env = dict(os.environ, LQ_KEY=KEY, GOMAXPROCS='3')
        if cut:
            env.update(LD_PRELOAD=str(ROOT / "bin/cut.so"), LQ_CUT=str(cut))
        self.proc = subprocess.Popen(
            [BINARY, "-listen", listen, "-mode", mode,
             "-file", path, *flags], stdout=subprocess.PIPE, text=True, env=env)
        self.addr = self.proc.stdout.readline().strip()
        if not self.addr:
            raise RuntimeError(f'{mode} exited on startup: {self.proc.wait()}')
        self.client = Client(self.addr, '/pay' if mode == 'pay' else '/op')

    def stop(self):
        if self.proc.poll() is None:
            self.proc.kill()
        self.proc.wait(timeout=5)
        self.proc.stdout.close()
        self.client.connection.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.stop()


def expect(reply, code):
    if reply['code'] != code:
        raise AssertionError((reply, code))
    return reply


def pay(payments, job, lease):
    return payments(id=job, **{k: lease[k] for k in ('cents', 'token', 'proof')})


def ack(queue, job, paid):
    return queue('ack', id=job, token=paid['token'], proof=paid['proof'])


def audit(db, n, cents):
    with contextlib.closing(sqlite3.connect(db)) as c:
        report = c.execute("SELECT count(*),sum(cents),count(distinct id) FROM debits").fetchone()
        assert report == (n, n * cents, n), report
        assert c.execute("SELECT count(*) FROM charges").fetchone() == (n,)
        assert c.execute("""SELECT count(*) FROM debits d JOIN charges c
                            ON d.id=c.id AND d.cents=c.cents AND d.token=c.first_token"""
                         ).fetchone() == (n,)
        assert c.execute('PRAGMA integrity_check').fetchone() == ('ok',)
