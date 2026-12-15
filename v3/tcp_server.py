"""Loopback benchmark adapter. One persistent client with one in-flight call."""
import json
import socket
import sys
from engine import FileDisk, Engine

e=Engine(FileDisk(sys.argv[1]))
with socket.socket() as listener:
    listener.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
    listener.bind(('127.0.0.1',int(sys.argv[2])))
    listener.listen()
    print(listener.getsockname()[1],flush=True)
    while True:
        conn,_=listener.accept()
        with conn, conn.makefile('rb') as reader:
            for line in reader:
                op,key=json.loads(line)
                result=True
                if op=='put':e.submit(key,50)
                elif op=='claim':
                    result=next(((k,t) for k in e.jobs if (t:=e.lease(k))),None)
                elif op=='complete':e.complete(*key)
                elif op=='count':result=sum(j['outbox']=='pending' for j in e.jobs.values())
                else:raise ValueError(op)
                conn.sendall(json.dumps(result).encode()+b'\n')
