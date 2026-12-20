"""Finite operational queue and correctness oracles, not engine metrics."""
from collections import Counter
from dataclasses import dataclass


@dataclass(frozen=True)
class Step:
    arrived: int
    admitted: int
    drained: int
    source_wait: int
    buffer: int
    delivered: int


class CreditPipeline:
    """One discrete tick: drain previous buffer, then admit subject to credit."""
    def __init__(self, capacity):
        if type(capacity) is not int or capacity <= 0:
            raise ValueError("positive integer capacity required")
        self.capacity = capacity
        self.source_wait = self.buffer = self.delivered = self.offered = 0

    def tick(self, arrivals, upstream, downstream):
        if any(type(x) is not int or x < 0 for x in (arrivals, upstream, downstream)):
            raise ValueError("nonnegative integer rates required")
        self.offered += arrivals
        self.source_wait += arrivals
        drained = min(self.buffer, downstream)
        self.buffer -= drained
        self.delivered += drained
        admitted = min(self.source_wait, upstream, self.capacity - self.buffer)
        self.source_wait -= admitted
        self.buffer += admitted
        assert self.offered == self.source_wait + self.buffer + self.delivered
        return Step(arrivals, admitted, drained, self.source_wait, self.buffer, self.delivered)


def catchup_ticks(backlog, arrival, service):
    """Constant net capacity, ticks rounded upward; None if cannot clear."""
    if any(type(x) is not int or x < 0 for x in (backlog, arrival, service)):
        raise ValueError("nonnegative integers required")
    if backlog == 0:
        return 0
    net = service - arrival
    return None if net <= 0 else (backlog + net - 1)//net


@dataclass(frozen=True)
class Fact:
    id: str
    key: str
    amount: int


def reconcile(expected, observed):
    """Multiset comparison by immutable identity and payload; no dedup hiding."""
    e = Counter(expected)
    o = Counter(observed)
    return e - o, o - e


def balances(facts):
    result = Counter()
    for fact in facts:
        result[fact.key] += fact.amount
    return dict(result)


def counter_delta(previous, current):
    """Reject counter resets instead of fabricating a negative rate."""
    if min(previous, current) < 0:
        raise ValueError("negative counter")
    return None if current < previous else current - previous


def demo():
    p = CreditPipeline(6)
    for t in range(1, 7):
        state = p.tick(5 if t <= 3 else 0, 5, 2 if t <= 3 else 5)
        print(t, state)
    print("catchup ticks:", catchup_ticks(17, 3, 5))
    expected = [Fact("e1","north",20), Fact("e2","north",20)]
    observed = [Fact("e1","north",20), Fact("e1","north",20)]
    print("balances:", balances(expected), balances(observed))
    print("missing, excess:", reconcile(expected, observed))
    print("counter reset:", counter_delta(100, 4))


if __name__ == "__main__":
    demo()
