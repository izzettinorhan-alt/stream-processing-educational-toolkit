"""Deterministic timer, retention and aligned checkpoint models."""
from dataclasses import dataclass

class TimerBook:
    """One timer per (domain,key,label). Explicit independent integer clocks."""
    def __init__(self):
        self.clocks={"event":None,"processing":None}
        self.pending={}
    def register(self,domain,key,label,deadline):
        if domain not in self.clocks or type(deadline) is not int:
            raise ValueError("domain and integer deadline required")
        now=self.clocks[domain]
        if now is not None and deadline<now:
            raise ValueError("deadline precedes clock")
        self.pending[(domain,key,label)]=deadline
    def cancel(self,domain,key,label):
        return self.pending.pop((domain,key,label),None)
    def advance(self,domain,now):
        if domain not in self.clocks or type(now) is not int:
            raise ValueError("domain and integer clock required")
        before=self.clocks[domain]
        if before is not None and now<before:
            raise ValueError("nondecreasing clock required")
        self.clocks[domain]=now
        due=sorted((deadline,key,label)
                   for (d,key,label),deadline in self.pending.items()
                   if d==domain and deadline<=now)
        for _,key,label in due:
            del self.pending[(domain,key,label)]
        return due

class TTLStore:
    """Integer-time fixed write TTL. Exact expiry; optional entry count cap."""
    def __init__(self,ttl,capacity):
        if type(ttl) is not int or ttl<=0 or type(capacity) is not int or capacity<=0:
            raise ValueError("positive integer ttl and capacity required")
        self.ttl,self.capacity=ttl,capacity
        self.now=None
        self.entries={}
    def advance(self,now):
        if type(now) is not int or (self.now is not None and now<self.now):
            raise ValueError("nondecreasing integer time required")
        self.now=now
        expired=tuple(sorted(k for k,(_,expiry) in self.entries.items() if expiry<=now))
        for key in expired:
            del self.entries[key]
        return expired
    def put(self,key,value,now):
        self.advance(now)
        if key not in self.entries and len(self.entries)>=self.capacity:
            return False
        self.entries[key]=(value,now+self.ttl)
        return True
    def get(self,key,now):
        self.advance(now)
        entry=self.entries.get(key)
        return None if entry is None else entry[0]

@dataclass(frozen=True)
class Snapshot:
    checkpoint:int
    total:int
    next_positions:tuple

class AlignedSum:
    """One checkpoint epoch at a time; FIFO per-channel arrivals.
    Input records are signed integer contributions with contiguous offsets.
    No durable persistence or external effects.
    """
    def __init__(self,channels,checkpoint=1):
        channels=tuple(channels)
        if not channels or len(set(channels))!=len(channels):
            raise ValueError("unique nonempty channels required")
        self.channels=channels
        self.checkpoint=checkpoint
        self.total=0
        self.received=dict.fromkeys(channels,0)
        self.processed=dict.fromkeys(channels,0)
        self.barriers={}
        self.buffer=[]
        self.latest=None
    def record(self,channel,offset,value):
        if channel not in self.received:
            raise ValueError("unknown channel")
        if type(offset) is not int or offset!=self.received[channel] or type(value) is not int:
            raise ValueError("contiguous offset and integer value required")
        self.received[channel]+=1
        if channel in self.barriers:
            self.buffer.append((channel,offset,value))
        else:
            self._apply(channel,offset,value)
    def _apply(self,channel,offset,value):
        if self.processed[channel]!=offset:
            raise ValueError("processing order violation")
        self.total+=value
        self.processed[channel]+=1
    def barrier(self,channel,checkpoint):
        if channel not in self.received or checkpoint!=self.checkpoint or channel in self.barriers:
            raise ValueError("unknown channel, checkpoint or repeated barrier")
        self.barriers[channel]=self.received[channel]
        if len(self.barriers)!=len(self.channels):
            return None
        assert self.processed==self.barriers
        snap=Snapshot(checkpoint,self.total,tuple(sorted(self.barriers.items())))
        self.latest=snap
        self.barriers.clear()
        self.checkpoint+=1
        for item in self.buffer:
            self._apply(*item)
        self.buffer.clear()
        return snap
    @classmethod
    def restore(cls,snapshot):
        positions=dict(snapshot.next_positions)
        obj=cls(tuple(positions),snapshot.checkpoint+1)
        obj.total=snapshot.total
        obj.received=positions.copy()
        obj.processed=positions.copy()
        return obj

def demo():
    t=TimerBook()
    t.register("event","north","close",60)
    t.register("processing","north","heartbeat",10)
    print("processing 10:",t.advance("processing",10))
    print("event 59:",t.advance("event",59))
    print("event 60:",t.advance("event",60))
    cache=TTLStore(10,2)
    cache.put("a",7,0);cache.put("b",9,1)
    print("capacity:",cache.put("c",11,2))
    print("expired at 10:",cache.advance(10))
    print("admit after expiry:",cache.put("c",11,10))
    op=AlignedSum(("A","B"))
    op.record("A",0,10);op.barrier("A",1)
    op.record("A",1,100)
    op.record("B",0,20)
    snap=op.barrier("B",1)
    op.record("B",1,200)
    print("snapshot:",snap)
    print("live total:",op.total)
    restored=AlignedSum.restore(snap)
    restored.record("A",1,100);restored.record("B",1,200)
    print("restored + replay:",restored.total)

if __name__=="__main__":
    demo()
