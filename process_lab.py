"""Finite keyed alarm and reference-completeness models, not Flink."""
from dataclasses import dataclass
from joins import Observation, TemporalTable


@dataclass(frozen=True)
class Alarm:
    key: str
    deadline: int


class SilenceMonitor:
    """One event-time deadline per key; advance is explicit and inclusive.

    Late records at or before the current watermark are rejected.
    Input values are assumed validated and event identities deduplicated.
    """
    def __init__(self, gap):
        if gap <= 0:
            raise ValueError("positive gap required")
        self.gap = gap
        self.watermark = None
        self.latest = {}
        self.deadlines = {}

    def observe(self, key, stamp):
        if self.watermark is not None and stamp <= self.watermark:
            return False
        before = self.latest.get(key)
        if before is None or stamp > before:
            self.latest[key] = stamp
            self.deadlines[key] = stamp + self.gap
        return True

    def advance(self, watermark):
        if self.watermark is not None and watermark < self.watermark:
            raise ValueError("watermark regression")
        self.watermark = watermark
        due = sorted((t, k) for k, t in self.deadlines.items()
                     if t <= watermark)
        for _, k in due:
            del self.deadlines[k]
            del self.latest[k]
        return [Alarm(k, t) for t, k in due]


class ReferenceGate:
    """Hold observations until reference completeness reaches their time.

    Inclusive reference watermark; late versions rejected. Retains full
    reference history. Finite entry cap on pending observations only.
    """
    def __init__(self, capacity):
        if capacity <= 0:
            raise ValueError("positive capacity required")
        self.capacity = capacity
        self.watermark = None
        self.table = TemporalTable()
        self.pending = []

    def version(self, key, effective, value):
        if self.watermark is not None and effective <= self.watermark:
            return False
        self.table.update(key, effective, value)
        return True

    def observe(self, event):
        if self.watermark is not None and event.time <= self.watermark:
            return [self.table.enrich(event)]
        if len(self.pending) >= self.capacity:
            raise OverflowError("pending reference gate full")
        self.pending.append(event)
        return []

    def advance(self, watermark):
        if self.watermark is not None and watermark < self.watermark:
            raise ValueError("watermark regression")
        self.watermark = watermark
        ready = sorted((e for e in self.pending if e.time <= watermark),
                       key=lambda e: (e.time, e.id))
        self.pending = [e for e in self.pending if e.time > watermark]
        return [self.table.enrich(e) for e in ready]


def demo():
    m = SilenceMonitor(10)
    m.observe("pump-A", 10)
    m.observe("pump-A", 15)
    m.observe("pump-B", 10)
    print("watermark 20:", m.advance(20))
    print("watermark 25:", m.advance(25))
    print("late observation:", m.observe("pump-A", 15))
    g = ReferenceGate(10)
    g.version("pump-A", 0, "north")
    print("buffer:", g.observe(Observation("e1", "pump-A", 12, 20)))
    g.version("pump-A", 15, "south")
    g.version("pump-A", 11, "west")
    print("release at 12:", g.advance(12))
    print("late correction accepted:", g.version("pump-A", 10, "east"))
    print("release at 20:", g.observe(Observation("e2", "pump-A", 20, 30)),
          g.advance(20))


if __name__ == "__main__":
    demo()
