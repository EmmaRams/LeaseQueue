"""Measure restart from real command histories; build fixtures outside timing."""
import csv
from io import BytesIO
from pathlib import Path
import statistics
import tempfile
import time
import matplotlib.pyplot as plt
from engine import Engine,FileDisk


class Buffer:
    def __init__(self):self.stream=BytesIO()
    def read(self):return self.stream.getvalue()
    def append(self,data):self.stream.write(data)


def load(d):
    times=[]
    for _ in range(7):
        start=time.perf_counter_ns()
        e=Engine(d)
        times.append((time.perf_counter_ns()-start)/1e6)
    return statistics.median(times),e


if __name__=='__main__':
    rows=[]
    for n in [64,256,1024,4096,8192]:
        with tempfile.TemporaryDirectory() as tmp:
            now=0
            source=Buffer()
            e=Engine(source,lambda:now)
            for i in range(n):
                k=str(i)
                e.submit(k,50)
                for _ in range(3):
                    e.fail(k,e.lease(k))
                    now+=30
                e.complete(k,e.lease(k))
                e.dispatch(k,lambda *_:None)
            path=Path(tmp)/'journal'
            path.write_bytes(source.read())
            disk=FileDisk(path)
            size=path.stat().st_size
            before,e=load(disk)
            frames=e.updates
            e.checkpoint()
            after,restored=load(disk)
            assert restored.jobs==e.jobs and all(j['outbox']=='sent' for j in restored.jobs.values())
            rows.append([n,frames,size,path.stat().st_size,before,after])
            disk.lock.close()
    with open('recovery.csv','w') as f:
        w=csv.writer(f);w.writerow(['orders','frames','bytes_before','bytes_after','replay_ms','snapshot_ms']);w.writerows(rows)
    fig,ax=plt.subplots(figsize=(7,4))
    for col,label in [(4,'Replay full journal'),(5,'Load compacted snapshot')]:
        ax.loglog([r[2]/1024 for r in rows],[r[col] for r in rows],marker='o',label=label)
    ax.set(xlabel='Original journal size (KiB)',ylabel='Median warm restart (ms)',title='Recovery after three failed attempts per order')
    ax.legend();ax.grid(alpha=.2);fig.tight_layout();fig.savefig('recovery.png',dpi=150)
