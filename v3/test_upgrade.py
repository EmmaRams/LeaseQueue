import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from engine import FileDisk,Engine
from simulate import Disk, scenario
from queue_cli import dispatch_to_mock
import sqlite3


class Verification(unittest.TestCase):
    def test_seed_cross_process(self):
        def run(broken):
            return subprocess.run([sys.executable,'simulate.py','--seed','8812']+
                                  (['--mutant'] if broken else []),capture_output=True)
        first,second=run(False),run(False)
        self.assertEqual(first.returncode,0)
        self.assertEqual(first.stdout,second.stdout)
        a,b=run(True),run(True)
        self.assertNotEqual(a.returncode,0)
        self.assertEqual(a.stderr.splitlines()[-1],b.stderr.splitlines()[-1])
        self.assertIn(b'AssertionError: (8812',a.stderr)

    def test_complete_frame_every_byte(self):
        d=Disk()
        q=Engine(d,lambda:0)
        q.submit('x',50)
        self.assertEqual(q.lease('x'),1)
        prefix=d.data
        q.complete('x',1)
        final=d.data
        for length in range(len(prefix),len(final)+1):
            d.data=final[:length]
            j=Engine(d,lambda:0).jobs['x']
            self.assertEqual((j['status'],j['outbox']),('done','pending') if length==len(final) else ('leased',None))
            self.assertIn(d.data,(prefix,final))

    def test_dead_letter(self):
        now=0
        q=Engine(Disk(),lambda:now)
        q.submit('poison',1)
        for token in range(1,6):
            self.assertEqual(q.lease('poison'),token)
            now+=4
            q.lease('poison')  # abandoned by its worker
            self.assertIsNone(q.lease('poison'))
            self.assertGreaterEqual(q.jobs['poison']['due']-now,2**(token-1))
            now+=40
        self.assertEqual(q.jobs['poison']['status'],'dead')
        self.assertIsNone(q.lease('poison'))
        self.assertIsNone(q.jobs['poison']['outbox'])

    def test_provider_commit_before_sent(self):
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)
            q=Engine(FileDisk(path/'jobs'),lambda:0,checkpoint_every=3)
            q.submit('x',5000)
            q.complete('x',q.lease('x'))
            self.assertEqual(q.updates,0)
            # Mimic a process exit after the provider commits, before a sent frame.
            original=q.write
            def lost(*args): raise ConnectionError('response lost')
            q.write=lost
            with self.assertRaises(ConnectionError):dispatch_to_mock(q,path/'payments')
            q.disk.lock.close()
            q=Engine(FileDisk(path/'jobs'),lambda:0)
            self.assertEqual(q.jobs['x']['outbox'],'pending')
            dispatch_to_mock(q,path/'payments')
            self.assertEqual(q.jobs['x']['outbox'],'sent')
            with sqlite3.connect(path/'payments') as db:
                self.assertEqual(db.execute('select count(*),sum(cents) from debits').fetchone(),(1,5000))
            q.disk.lock.close()
