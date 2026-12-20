"""Exact integer moments and explicit per-device lifecycle teaching models."""
from dataclasses import dataclass
from fractions import Fraction
from math import fsum
from streamlab import Ledger, window_start

@dataclass(frozen=True)
class Moments:
    n: int = 0
    total: int = 0
    squares: int = 0

    def add(self, value):
        if type(value) is not int:
            raise ValueError("integer measurement required")
        return Moments(self.n+1,self.total+value,self.squares+value*value)

    def merge(self, other):
        return Moments(self.n+other.n,self.total+other.total,
                       self.squares+other.squares)

    def mean(self):
        return None if not self.n else Fraction(self.total,self.n)

    def population_variance(self):
        if not self.n:
            return None
        return Fraction(self.n*self.squares-self.total*self.total,self.n*self.n)

def moments(values):
    out=Moments()
    for value in values:
        out=out.add(value)
    return out

def grouped_moments(events,width=60):
    window_start(0,width)
    ledger=Ledger()
    for event in events:
        ledger.ingest(event)
    groups={}
    for event in ledger.accepted.values():
        key=(event.key,window_start(event.event_time,width))
        groups[key]=groups.get(key,Moments()).add(event.energy_wh)
    return groups

@dataclass(frozen=True)
class DeviceState:
    generation: int
    last_sequence: int=0
    status: str="off"

class DeviceTracker:
    """Single-process contract: explicit provisioning, ordered transitions.
    Retains generation fences indefinitely; last-sequence retry only.
    """
    def __init__(self):
        self.active={}
        self.generations={}

    def provision(self,key,generation):
        if not isinstance(key,str) or not key:
            raise ValueError("nonempty string key required")
        if type(generation) is not int or generation<=0:
            raise ValueError("positive integer generation required")
        if key in self.active:
            raise ValueError("retire active generation first")
        if generation<=self.generations.get(key,0):
            raise ValueError("generation must increase")
        self.generations[key]=generation
        self.active[key]=DeviceState(generation)

    def retire(self,key,generation):
        if type(generation) is not int:
            raise ValueError("integer generation required")
        old=self.active.get(key)
        if old is None or old.generation!=generation:
            raise ValueError("retirement must match active generation")
        del self.active[key]

    def observe(self,key,generation,sequence,status):
        if type(generation) is not int or generation<=0:
            raise ValueError("positive integer generation required")
        if type(sequence) is not int or sequence<=0:
            raise ValueError("positive integer sequence required")
        if status not in ("on","off"):
            raise ValueError("unknown status")
        old=self.active.get(key)
        if old is None:
            return "retired" if generation<=self.generations.get(key,0) else "unprovisioned"
        if generation<old.generation:
            return "stale_generation"
        if generation>old.generation:
            return "unprovisioned"
        if sequence<old.last_sequence:
            return "stale_sequence"
        if sequence==old.last_sequence:
            if status!=old.status:
                raise ValueError("latest sequence conflict")
            return "duplicate"
        if sequence!=old.last_sequence+1:
            return "gap"
        if status==old.status:
            return "invalid_transition"
        self.active[key]=DeviceState(generation,sequence,status)
        return "accepted"

def naive_float_sum(values):
    total=0.0
    for value in values:
        total+=value
    return total

def demo():
    a,b=moments([10,20]),moments([90])
    merged=a.merge(b)
    print("merged count, sum:",merged.n,merged.total)
    print("exact mean, population variance:",merged.mean(),merged.population_variance())
    x=[1e16,1.0,-1e16]
    print("naive, fsum:",naive_float_sum(x),fsum(x))
    tracker=DeviceTracker()
    tracker.provision("pump-a",1)
    print("seq 1:",tracker.observe("pump-a",1,1,"on"))
    print("seq 3:",tracker.observe("pump-a",1,3,"on"))
    print("seq 2:",tracker.observe("pump-a",1,2,"off"))
    print("seq 3 retry:",tracker.observe("pump-a",1,3,"on"))
    tracker.retire("pump-a",1)
    tracker.provision("pump-a",2)
    print("old generation:",tracker.observe("pump-a",1,4,"off"))
    print("new state:",tracker.active["pump-a"])

if __name__=="__main__":
    demo()
