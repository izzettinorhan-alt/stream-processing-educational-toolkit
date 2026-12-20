"""Deterministic clocks and exclusive event-time frontier teaching model."""
from dataclasses import dataclass

@dataclass(frozen=True)
class TimedObservation:
    event: int
    arrival: int
    processing: int

    def __post_init__(self):
        if any(type(x) is not int
               for x in (self.event, self.arrival, self.processing)):
            raise ValueError("timestamps must be integer seconds")
        if self.processing < self.arrival:
            raise ValueError("processing must not precede arrival in this model")

    def delays(self):
        return (self.arrival - self.event,
                self.processing - self.arrival,
                self.processing - self.event)

class Frontier:
    """Exclusive frontier F: timestamps < F are behind progress.
    Explicit processing-time ticks, finite model, no window cleanup or durability.
    """
    def __init__(self, partitions, disorder, idle_after=None, start=0):
        partitions = tuple(partitions)
        if not partitions or len(set(partitions)) != len(partitions):
            raise ValueError("partition IDs must be nonempty and unique")
        if type(disorder) is not int or disorder < 0:
            raise ValueError("disorder must be a nonnegative integer")
        if idle_after is not None and (type(idle_after) is not int or idle_after <= 0):
            raise ValueError("idle timeout must be positive or None")
        if type(start) is not int:
            raise ValueError("start must be integer")
        self.disorder, self.idle_after = disorder, idle_after
        self.now = start
        self.maximum = dict.fromkeys(partitions)
        self.last_activity = dict.fromkeys(partitions, start)
        self.current = None

    def _check_time(self, now):
        if type(now) is not int or now < self.now:
            raise ValueError("processing time must be nondecreasing integer seconds")

    def active(self):
        return tuple(p for p, last in self.last_activity.items()
                     if self.idle_after is None or self.now-last < self.idle_after)

    def _advance(self):
        active = self.active()
        if not active or any(self.maximum[p] is None for p in active):
            return self.current
        candidate = min(self.maximum[p] - self.disorder for p in active)
        if self.current is None or candidate > self.current:
            self.current = candidate
        return self.current

    def tick(self, now):
        self._check_time(now)
        self.now = now
        return self._advance()

    def observe(self, partition, timestamp, now):
        if partition not in self.maximum:
            raise ValueError("unknown partition")
        if type(timestamp) is not int:
            raise ValueError("timestamp must be integer seconds")
        self._check_time(now)
        # An arrival precedes timer expiration at the same logical instant.
        before = self.current
        behind = before is not None and timestamp < before
        self.now = now
        self.last_activity[partition] = now
        old = self.maximum[partition]
        self.maximum[partition] = timestamp if old is None else max(old, timestamp)
        return behind, self._advance()

def demo():
    observation = TimedObservation(50, 80, 92)
    print("delays (transport, queue, total):", observation.delays())
    frontier = Frontier(("A","B"), disorder=10, idle_after=10)
    print("A at 1:", frontier.observe("A",100,1))
    print("B at 2:", frontier.observe("B",40,2))
    print("A at 10:", frontier.observe("A",130,10))
    print("tick at 12:", frontier.tick(12), frontier.active())
    print("B resumes at 13:", frontier.observe("B",70,13))
    print("A at 14:", frontier.observe("A",140,14))
    print("B catches up at 15:", frontier.observe("B",150,15))

if __name__ == "__main__":
    demo()
