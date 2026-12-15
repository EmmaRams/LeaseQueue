import argparse
import hashlib
import json
import random
from engine import Engine, frame


class Crash(Exception):
    pass


class Disk:
    def __init__(self):
        self.data = b''
        self.cut = ''

    def read(self):
        return self.data

    def replace(self, data):
        if self.cut == 'before':
            raise Crash()
        self.data = data
        if self.cut == 'after':
            raise Crash()

    def append(self, data):
        self.replace(self.data + data)


class RandomSchedule:
    """Own the event order and all simulated time. A decision executes atomically."""
    def __init__(self, seed):
        self.rng = random.Random(seed)
        self.now = 0

    def clock(self):
        return self.now

    def event(self, jobs):
        self.now += self.rng.choice((0,1,1))
        return (self.rng.choice('AB'), self.rng.choice(sorted(jobs)),
                self.rng.randrange(8), self.rng.choice(['']*15+['before','after','lost_receipt']))


def scenario(seed, mutant=False, output=None):
    scheduler = RandomSchedule(seed)
    rng = scheduler.rng
    disk = Disk()
    ledger = {}
    debits = []
    clock = scheduler.clock
    engine = Engine(disk,clock)
    for key in ('book','tea','poison'):
        engine.submit(key,50)
    tasks = []
    trace = []
    paused_until = skew = 0

    def provider(key,amount):
        if key not in ledger:
            ledger[key] = amount
            debits.append(key)
        if disk.cut == 'lost_receipt':
            raise Crash()

    completed = set()
    def check():
        assert completed <= {k for k,j in engine.jobs.items() if j["status"]=="done"}
        assert set(engine.jobs)=={"book","tea","poison"}
        assert len(set(debits)) == len(debits)
        for k,j in engine.jobs.items():
            assert (j['status']=='done') == (j['outbox'] in ('pending','sent')), (seed,now,k,j)
            assert j['outbox']!='sent' or ledger[k]==j['cents']
            if j["status"]=="done": completed.add(k)
            assert j['attempt']<=5
            assert j['status']!='dead' or j['attempt']==5
    for step in range(450):
        worker,k,action,disk.cut=scheduler.event(engine.jobs)
        now=scheduler.clock()
        if step==8:
            paused_until=now+14
            skew=2
        event = [step,now,worker,k,action,disk.cut,paused_until,skew]
        trace.append(event)
        if output: print(json.dumps(event),file=output,flush=True)
        if step==8:
            corrupt=Disk()
            offset=3*32
            corrupt.data=disk.data[:offset]+bytes([disk.data[offset]^1])+disk.data[offset+1:]
            try: Engine(corrupt,clock)
            except ValueError: pass
            else: raise AssertionError('sector 3 corruption accepted')
        try:
            if action<3 and (worker=='A' or now>=paused_until):
                token=engine.lease(k)
                if token:
                    tasks.append((worker,k,token,now+(skew if worker=='B' else 0)+1))
            elif action==3 and tasks:
                i=rng.randrange(len(tasks))
                who,k,token,wake=tasks[i]
                if (who=='A' or now>=paused_until) and now+(skew if who=='B' else 0)>=wake:
                    tasks.pop(i)
                    if k=='poison':
                        engine.fail(k,token)
                    elif mutant and engine.jobs[k]['status']=='leased' and token==engine.jobs[k]['attempt'] and now<engine.jobs[k]['due']:
                        engine.write(k,dict(engine.jobs[k],status='done'))
                    else:
                        engine.complete(k,token)
            elif action==4:
                engine.dispatch(k,provider)
            elif action==5:
                engine.checkpoint()
            elif action==6:
                engine=Engine(disk,clock)
            elif action==7 and len(disk.data)>64:
                # Inject a corrupt sector into one read; retain the original medium.
                fault=Disk()
                pos=rng.randrange(1,len(disk.data)//32)*32
                fault.data=disk.data[:pos]+bytes([disk.data[pos]^1])+disk.data[pos+1:]
                try:
                    Engine(fault,clock)
                except (ValueError,UnicodeError):
                    pass
                else:
                    raise AssertionError(('undetected corruption',seed,pos))
        except Crash:
            engine=Engine(disk,clock)
        check()
    # Remove injected faults and retry until terminal.
    disk.cut=''
    for _ in range(80):
        scheduler.now+=40
        for k in engine.jobs:
            token=engine.lease(k)
            if token:
                (engine.fail if k=='poison' else engine.complete)(k,token)
            engine.dispatch(k,provider)
        check()
    assert engine.jobs['poison']['status']=='dead'
    assert all(j['status']=='dead' or j['outbox']=='sent' for j in engine.jobs.values())
    return hashlib.sha256(frame([trace,engine.jobs,debits])).hexdigest()


if __name__=='__main__':
    ap=argparse.ArgumentParser()
    ap.add_argument('--seed',type=int,default=8812)
    ap.add_argument('--count',type=int,default=1)
    ap.add_argument('--trace',type=argparse.FileType('w'))
    ap.add_argument('--mutant',action='store_true')
    args=ap.parse_args()
    for seed in range(args.seed,args.seed+args.count):
        print(seed,scenario(seed,args.mutant,args.trace))
