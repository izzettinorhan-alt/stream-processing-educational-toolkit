"""Finite, deterministic stream semantics experiments for chapters 3 and 4."""
from collections import Counter
from zlib import crc32
from streamlab import Event, Ledger, FIXTURE, window_start

class IncrementalTotals:
    """Emit a replacement value after each distinct accepted observation."""
    def __init__(self, width=60):
        window_start(0, width)
        self.width = width
        self.ledger = Ledger()
        self.totals = {}

    def ingest(self, event):
        if not self.ledger.ingest(event):
            return None
        key = (event.key, window_start(event.event_time, self.width))
        self.totals[key] = self.totals.get(key, 0) + event.energy_wh
        return key, self.totals[key]

def worker_for(key, workers):
    """A reproducible lab routing function, not an engine partitioner."""
    if type(workers) is not int or workers <= 0:
        raise ValueError("workers must be a positive integer")
    return crc32(key.encode("utf-8")) % workers

def work_distribution(events, workers, shards=1):
    """Count accepted records assigned to each simulated worker."""
    if type(shards) is not int or shards <= 0:
        raise ValueError("shards must be a positive integer")
    worker_for("", workers)
    ledger = Ledger()
    for event in events:
        ledger.ingest(event)
    loads = [0] * workers
    for event in ledger.accepted.values():
        route = route_key(event, shards)
        loads[worker_for(route, workers)] += 1
    return loads

def route_key(event, shards):
    if shards == 1:
        return event.key
    shard = worker_for(event.event_id, shards)
    return f"{len(event.key)}:{event.key}:{shard}"

def partitioned_totals(events, workers, shards=1, width=60):
    """Deduplicate globally, then aggregate additive shards and merge."""
    if type(shards) is not int or shards <= 0:
        raise ValueError("shards must be a positive integer")
    worker_for("", workers)
    window_start(0, width)
    ledger = Ledger()
    for event in events:
        ledger.ingest(event)
    partials = [Counter() for _ in range(workers)]
    for event in ledger.accepted.values():
        route = route_key(event, shards)
        group = (event.key, window_start(event.event_time, width))
        partials[worker_for(route, workers)][group] += event.energy_wh
    merged = Counter()
    for partial in partials:
        merged.update(partial)
    return dict(merged)

def skew_fixture():
    return tuple(Event(f"n{i}", "north", i % 60, i, 1)
                 for i in range(90)) + tuple(
        Event(f"s{i}", "south", i, 100 + i, 1) for i in range(10))

def demo():
    model = IncrementalTotals()
    for event in FIXTURE:
        print("update:", model.ingest(event))
    events = skew_fixture()
    print("unsharded load:", work_distribution(events, 4))
    print("8-shard load:", work_distribution(events, 4, 8))
    print("merged totals:", sorted(partitioned_totals(events, 4, 8).items()))

if __name__ == "__main__":
    demo()
