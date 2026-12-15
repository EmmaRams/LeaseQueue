"""Single-writer journal with atomic replacement checkpoints. Python 3.12+."""
import hashlib
import json
import os
import struct
import time
import zlib
from pathlib import Path
from fcntl import flock, LOCK_EX, LOCK_NB


def frame(obj):
    data = json.dumps(obj, separators=(',', ':'), sort_keys=True).encode()
    header = struct.pack('>II', len(data), zlib.crc32(data))
    return header + struct.pack('>I', zlib.crc32(header)) + data


class FileDisk:
    def __init__(self, path):
        self.path = Path(path)
        self.lock = open(str(path)+'.lock', 'ab')
        flock(self.lock, LOCK_EX | LOCK_NB)
        if not self.path.exists():
            self.replace(b'')

    def read(self):
        return self.path.read_bytes()

    def append(self, data):
        with self.path.open('ab') as file:
            file.write(data)
            file.flush()
            os.fsync(file.fileno())

    def replace(self, data):
        tmp = self.path.with_suffix('.tmp-checkpoint')
        with tmp.open('wb') as file:
            file.write(data)
            file.flush()
            os.fsync(file.fileno())
        os.replace(tmp, self.path)
        fd = os.open(self.path.parent, os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


class Engine:
    def __init__(self, disk, clock=time.time, checkpoint_every=0):
        self.disk, self.clock = disk, clock
        self.jobs = {}
        self.updates = 0
        self.checkpoint_every = checkpoint_every
        data = disk.read()
        pos = 0
        while pos < len(data):
            header = data[pos:pos+12]
            if len(header) < 12:
                disk.replace(data[:pos])
                break
            size, crc, check = struct.unpack('>III', header)
            if zlib.crc32(header[:8]) != check:
                raise ValueError('damaged header')
            body = data[pos+12:pos+12+size]
            if len(body) < size:
                disk.replace(data[:pos])
                break
            if len(body) != size or zlib.crc32(body) != crc:
                raise ValueError('damaged frame')
            self.apply(*json.loads(body))
            pos += size + 12

    def apply(self, op, key, value):
        if op == 'snapshot':
            self.jobs = value
            self.updates = 0
        else:
            self.jobs[key] = value
            self.updates += 1

    def write(self, key, row):
        self.disk.append(frame(['put', key, row]))
        self.apply('put', key, row)
        if self.checkpoint_every and self.updates >= self.checkpoint_every:
            self.checkpoint()

    def submit(self, key, cents):
        if type(cents) is not int or cents <= 0:
            raise ValueError('invalid cents')
        if key in self.jobs:
            if self.jobs[key]['cents'] != cents:
                raise ValueError('conflicting amount')
            return
        self.write(key, dict(cents=cents, attempt=0, status='ready', due=0, outbox=None))

    def lease(self, key):
        j = self.jobs[key]
        if j['status'] not in ('ready','leased') or j['due'] > self.clock():
            return
        if j['status'] == 'leased':
            self.fail(key,j['attempt'])
            return
        n = j['attempt'] + 1
        self.write(key, dict(j, status='leased', attempt=n, due=self.clock()+3))
        return n

    def fail(self, key, token):
        j = self.jobs[key]
        if j['status'] != 'leased' or token != j['attempt']:
            return
        jitter = int.from_bytes(hashlib.sha256(f'{key}/{token}'.encode()).digest()[:2])/65536
        self.write(key, dict(j, status='dead' if token>=5 else 'ready',
                             due=self.clock()+2**(token-1)*(1+jitter)))

    def complete(self, key, token):
        j = self.jobs[key]
        if j['status'] == 'leased' and token == j['attempt'] and self.clock() < j['due']:
            self.write(key, dict(j,status='done',outbox='pending'))

    def dispatch(self, key, provider):
        j = self.jobs[key]
        if j['outbox'] == 'pending':
            provider(key,j['cents'])
            self.write(key, dict(j,outbox='sent'))

    def checkpoint(self):
        self.disk.replace(frame(['snapshot','',self.jobs]))
        self.updates = 0
