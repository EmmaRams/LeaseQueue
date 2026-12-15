"""Three separate Raft processes and a separate payment service on loopback."""
import argparse
import contextlib
import http.client
import json
import socket
import tempfile
import time
from pathlib import Path
from lab import Process, pay, ack, expect, audit
from histories import capture


def ports():
    with contextlib.ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in range(3)]
        for s in sockets:
            s.bind(('127.0.0.1', 0))
        return [f'127.0.0.1:{s.getsockname()[1]}' for s in sockets]


class Cluster:
    def __init__(self, root):
        self.root = root
        self.addrs = ports()
        self.nodes = {}
        self.markers = [root/f'isolate{i}' for i in range(3)]

    def start(self, i, cut=None):
        self.nodes[i] = Process(self.root/f'node{i}', mode='raft', listen=self.addrs[i],
                                flags=('-peers', ','.join(self.addrs), '-id', str(i+1),
                                       '-isolate-file', self.markers[i]), cut=cut)

    def stop(self, i):
        self.nodes.pop(i).stop()

    def __enter__(self):
        try:
            for i in range(3):
                self.start(i)
            return self
        except BaseException:
            self.close()
            raise

    def close(self):
        for i in list(self.nodes):
            self.stop(i)

    def __exit__(self, *exc):
        self.close()

    def status(self, i):
        c = http.client.HTTPConnection(self.addrs[i], timeout=1)
        try:
            c.request('GET', '/status')
            return json.loads(c.getresponse().read())
        finally:
            c.close()

    def leader(self, exclude=()):
        end = time.monotonic() + 10
        while time.monotonic() < end:
            ids = [i for i in self.nodes if i not in exclude]
            views = [self.status(i) for i in ids]
            for i in ids:
                if sum(v['Leader'] == i+1 for v in views) >= 2 and self.status(i)['Leader'] == i+1:
                    return i
            time.sleep(.04)
        raise AssertionError(('no majority leader', views))

    def converge(self):
        end = time.monotonic() + 10
        while time.monotonic() < end:
            views = [self.status(i) for i in range(3)]
            if len({(v['Applied'], v['Digest']) for v in views}) == 1:
                return views[0]['Applied']
            time.sleep(.04)
        raise AssertionError(('prefix divergence', views))


def run(d, out, n):
    with Cluster(d) as group, Process(d/'ledger', 'pay') as store:
        leader = group.leader()
        original = leader
        q, p = group.nodes[leader].client, store.client
        expect(q('put', id='alpha', cents=750), 'queued')
        a = expect(q('take', id='alpha', ttl=1), 'leased')
        old_receipt = expect(pay(p, 'alpha', a), 'charged')
        group.converge()
        # A has already paid. Stop Raft traffic in *both* directions but
        # keep the old leader reachable by clients.
        group.markers[leader].touch()
        try:
            q('put', id='minority', cents=750)
        except RuntimeError as e:
            assert e.args[0][1] == 503
        else:
            raise AssertionError('isolated leader acknowledged an uncommitted proposal')
        leader = group.leader(exclude=[original])
        q = group.nodes[leader].client
        expect(q('get', id='minority'), 'missing')
        expect(q('tick'), 'tick')
        b = expect(q('take', id='alpha', ttl=3), 'leased')
        assert b['token'] == 2
        new_receipt = expect(pay(p, 'alpha', b), 'replayed')
        expect(ack(q, 'alpha', old_receipt), 'stale')
        expect(ack(q, 'alpha', new_receipt), 'ok')
        group.markers[original].unlink()
        group.converge()

        def failover():
            # Kill the current leader between completed operations in a
            # recorded history. Complete the rest through the elected peer.
            group.stop(leader)
            replacement = group.leader()
            group.start(leader)
            group.converge()
            return group.addrs[replacement]

        new_addr = capture(group.addrs[leader], store.addr, out, n, 'raft', failover)
        leader = group.addrs.index(new_addr)
        q = group.nodes[leader].client
        group.converge()

        # Force before-write, lost-write and lost-reply crashes on a follower
        # receiving the leader's next entry. Verify catch-up after each.
        victim = (leader+1) % 3
        for phase in (1, 2, 3):
            group.stop(victim)
            group.start(victim, cut=phase)
            expect(q('get', id='alpha'), 'done')
            assert group.nodes[victim].proc.wait(timeout=5) == 90 + phase
            group.stop(victim)
            group.start(victim)
            group.converge()

        # All processes restart from their own on-disk state.
        group.close()
        for i in range(3):
            group.start(i)
        q = group.nodes[group.leader()].client
        expect(q('get', id='minority'), 'missing')
        expect(q('get', id='alpha'), 'done')
        for i in range(n):
            expect(q('get', id=f'raft-{i}'), 'done')
        last = group.converge()
        audit(d/'ledger', n+1, 750)
        print(json.dumps(dict(voters=3, minority_write_acknowledged=False,
                              minority_write_visible_after_restart=False,
                              leader_kills=1, follower_cuts=3, all_restarted=True,
                              final_log_index=last, identical_committed_digests=True,
                              completed=n+1, duplicate_charges=0)))


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('-n', type=int, default=20)
    parser.add_argument('--out', default='results/raft.jsonl.gz')
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        run(Path(tmp), args.out, args.n)
