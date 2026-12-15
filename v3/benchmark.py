"""Single client; one durable enqueue, claim and complete+intent per job."""
import csv
import importlib.util
import math
import json
import sys
import os
from pathlib import Path
import socket
import signal
import subprocess
import tempfile
import time
import psycopg
import redis
from engine import Engine, FileDisk

PG = Path(importlib.util.find_spec('pgserver').origin).parent/'pginstall/bin'
REDIS = Path(importlib.util.find_spec('redislite').origin).parent/'bin/redis-server'


def measure(fn,n):
    samples=[]
    start=time.perf_counter()
    for i in range(n):
        t=time.perf_counter()
        fn(i)
        samples.append((time.perf_counter()-t)*1000)
    return [n/(time.perf_counter()-start),sorted(samples)[math.ceil(n*.99)-1]]


def local(d,n):
    def start(port):
        proc=subprocess.Popen([sys.executable,'tcp_server.py',d/'jobs',str(port)],stdout=subprocess.PIPE,text=True)
        port=int(proc.stdout.readline())
        conn=socket.create_connection(('127.0.0.1',port))
        reader=conn.makefile('rb')
        def call(op,arg):
            conn.sendall(json.dumps([op,arg]).encode()+b'\n')
            return json.loads(reader.readline())
        return proc,conn,reader,call,port
    proc,conn,reader,call,port=start(0)
    try:
        def job(i):
            call('put',str(i))
            ticket=call('claim',None)
            assert ticket[0]==str(i)
            call('complete',ticket)
        rate=measure(job,n)
        proc.kill();proc.wait();reader.close();conn.close()
        t=time.perf_counter()
        proc,conn,reader,call,_=start(port)
        assert call('count',None)==n
        return rate+[(time.perf_counter()-t)*1000]
    finally:
        proc.kill();proc.wait();reader.close();conn.close()


def server(d,n,kind):
    pg=kind=='postgres'
    with socket.socket() as s:
        s.bind(('127.0.0.1',0))
        port=s.getsockname()[1]
    if pg:
        subprocess.run([PG/'initdb','-D',d/'db','-A','trust','--no-locale'],check=True,stdout=subprocess.DEVNULL)
        cmd=[PG/'postgres','-D',d/'db','-p',str(port),'-c','unix_socket_directories=','-c','listen_addresses=127.0.0.1','-c','synchronous_commit=on']
    else:
        cmd=[REDIS,'--port',str(port),'--bind','127.0.0.1','--dir',d,'--appendonly','yes','--appendfsync','always','--save','']
    log=open(d/'server.log','ab')
    def start():
        proc=subprocess.Popen(cmd,stdout=log,stderr=log,start_new_session=True)
        for _ in range(1000):
            if proc.poll() is not None: raise RuntimeError((d/'server.log').read_text()[-2000:])
            try:
                if pg: return proc,psycopg.connect(host='127.0.0.1',port=port,dbname='postgres',autocommit=True)
                c=redis.Redis(host='127.0.0.1',port=port,protocol=2)
                c.ping()
                return proc,c
            except (psycopg.OperationalError,redis.ConnectionError):
                time.sleep(.002)
        proc.kill()
        proc.wait()
        raise RuntimeError('startup timeout')
    proc,c=start()
    try:
        if pg:
            c.execute("create table jobs(id int primary key,cents int,state text,intent boolean)")
            c.execute("create index ready on jobs(id) where state='ready'")
            def job(i):
                c.execute("insert into jobs values(%s,50,'ready',false)",(i,))
                row=c.execute("""update jobs set state='active' where id=(
                  select id from jobs where state='ready' order by id for update skip locked limit 1)
                  returning id""").fetchone()
                assert row==(i,)
                c.execute("update jobs set state='done',intent=true where id=%s",(i,))
        else:
            c.xgroup_create('jobs','g','0',mkstream=True)
            def job(i):
                c.xadd('jobs',{'key':i,'cents':50})
                msg=c.xreadgroup('g','consumer',{'jobs':'>'},count=1)[0][1][0]
                txn=c.pipeline(transaction=True)
                txn.xack('jobs','g',msg[0])
                txn.xadd('intent',msg[1])
                assert txn.execute()[0]==1
        rate=measure(job,n)
        c.close()
        # Stop the entire server process group; keep OS page cache warm.
        os.killpg(proc.pid,signal.SIGKILL)
        proc.wait(timeout=10)
        start_time=time.perf_counter()
        proc,c=start()
        count=c.execute("select count(*) from jobs where intent").fetchone()[0] if pg else c.xlen('intent')
        assert count==n
        return rate+[(time.perf_counter()-start_time)*1000]
    finally:
        c.close()
        proc.send_signal(signal.SIGINT if pg else signal.SIGTERM)
        proc.wait(timeout=10)
        log.close()


if __name__=='__main__':
    import sys
    n=int(sys.argv[1]) if len(sys.argv)>1 else 500
    with open('comparison.csv','w') as f:
        w=csv.writer(f)
        w.writerow(('trial','system','jobs','jobs_s','p99_job_ms','restart_verify_ms'))
        for trial in range(3):
            systems=['local','postgres','redis']
            for kind in systems[trial:]+systems[:trial]:
                with tempfile.TemporaryDirectory() as tmp:
                    d=Path(tmp)
                    result=local(d,n) if kind=='local' else server(d,n,kind)
                    w.writerow([trial+1,kind,n,*result]);f.flush()
