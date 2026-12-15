"""Local executable. Each invocation acquires the same single-writer file lock."""
import argparse
import json
import sqlite3
from pathlib import Path
from engine import Engine, FileDisk


def dispatch_to_mock(e,db):
    with sqlite3.connect(db) as ledger:
        ledger.execute('create table if not exists reservations(id text primary key,cents integer)')
        ledger.execute('create table if not exists debits(id text,cents integer)')
        def pay(key,cents):
            with ledger:
                inserted=ledger.execute('insert or ignore into reservations values(?,?)',(key,cents)).rowcount
                if inserted:
                    ledger.execute('insert into debits values(?,?)',(key,cents))
                elif ledger.execute('select cents from reservations where id=?',(key,)).fetchone()!=(cents,):
                    raise ValueError('payment ID conflict')
        for key in e.jobs:
            e.dispatch(key,pay)


if __name__=='__main__':
    ap=argparse.ArgumentParser()
    ap.add_argument('store',type=Path)
    ap.add_argument('op',choices=['submit','work','dispatch','status','compact','dead'])
    ap.add_argument('key',nargs='?')
    ap.add_argument('--cents',type=int,default=5000)
    ap.add_argument('--fail',action='store_true')
    a=ap.parse_args()
    a.store.mkdir(exist_ok=True)
    e=Engine(FileDisk(a.store/'queue.wal'),checkpoint_every=4096)
    if a.op=='submit':
        if not a.key: ap.error('submit needs an order ID')
        e.submit(a.key,a.cents)
    if a.op=='work':
        for key in e.jobs:
            token=e.lease(key)
            if token:
                (e.fail if a.fail else e.complete)(key,token)
                break
    if a.op=='dispatch':dispatch_to_mock(e,a.store/'mock.db')
    if a.op=='compact':e.checkpoint()
    print(json.dumps({k:v for k,v in e.jobs.items() if a.op!='dead' or v['status']=='dead'},indent=2))
