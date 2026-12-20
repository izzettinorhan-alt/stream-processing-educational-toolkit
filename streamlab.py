"""Original deterministic teaching model; not Kafka Streams or Flink."""
from dataclasses import dataclass, field

@dataclass(frozen=True)
class Event:
    event_id: str
    key: str
    event_time: int
    arrival_time: int
    energy_wh: int

    def __post_init__(self):
        if not self.event_id or not self.key:
            raise ValueError("identity and key are required")
        if type(self.event_time) is not int or type(self.arrival_time) is not int:
            raise ValueError("timestamps must be integer seconds")
        if type(self.energy_wh) is not int or self.energy_wh < 0:
            raise ValueError("energy must be nonnegative integer Wh")

def window_start(timestamp: int, width: int) -> int:
    if type(width) is not int or width <= 0:
        raise ValueError("width must be a positive integer")
    return timestamp // width * width

def aggregate(events, width=60, clock="event"):
    if clock not in ("event", "arrival"):
        raise ValueError("unknown clock")
    totals = {}
    for event in events:
        t = event.event_time if clock == "event" else event.arrival_time
        k = (event.key, window_start(t, width))
        totals[k] = totals.get(k, 0) + event.energy_wh
    return totals

@dataclass
class Ledger:
    """In-memory identity filter; unbounded memory, no durability."""
    accepted: dict = field(default_factory=dict)

    def ingest(self, event):
        prior = self.accepted.get(event.event_id)
        if prior is not None:
            # Arrival timestamp may differ on retry, but logical payload must not.
            identity = lambda e: (e.key, e.event_time, e.energy_wh)
            if identity(prior) != identity(event):
                raise ValueError("event identity conflict")
            return False
        self.accepted[event.event_id] = event
        return True

    def totals(self, width=60):
        return aggregate(self.accepted.values(), width)

FIXTURE = (
    Event("a", "north", 12, 15, 120),
    Event("b", "north", 63, 65, 70),
    Event("c", "north", 50, 80, 30),
    Event("a", "north", 12, 81, 120),
)

def demo():
    ledger = Ledger()
    for e in FIXTURE:
        ledger.ingest(e)
    print("raw event buckets:", sorted(aggregate(FIXTURE).items()))
    print("raw arrival buckets:", sorted(aggregate(FIXTURE, clock="arrival").items()))
    print("deduplicated:", sorted(ledger.totals().items()))

if __name__ == "__main__":
    demo()
