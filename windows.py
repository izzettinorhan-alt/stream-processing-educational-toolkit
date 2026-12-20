"""Finite window membership, session merge and revisable output models."""
from dataclasses import dataclass
from streamlab import Event, Ledger, window_start

def hopping_starts(t, width, step):
    """All aligned half-open fixed windows containing integer timestamp t."""
    if type(t) is not int:
        raise ValueError("integer timestamp required")
    if type(width) is not int or width <= 0:
        raise ValueError("positive integer width required")
    if type(step) is not int or step <= 0:
        raise ValueError("positive integer step required")
    s = window_start(t, step)
    result = []
    while s + width > t:
        result.append(s)
        s -= step
    return tuple(reversed(result))

def hopping_totals(events, width, step):
    hopping_starts(0, width, step)
    ledger = Ledger()
    for event in events:
        ledger.ingest(event)
    totals = {}
    for event in ledger.accepted.values():
        for start in hopping_starts(event.event_time, width, step):
            key = (event.key, start)
            totals[key] = totals.get(key, 0) + event.energy_wh
    return totals

def sessions(events, gap):
    """Reference recomputation; consecutive timestamps <= gap stay together.
    Output key (district, first timestamp, last timestamp + gap).
    End denotes inactivity deadline, not a membership interval.
    """
    if type(gap) is not int or gap <= 0:
        raise ValueError("positive integer gap required")
    ledger = Ledger()
    for event in events:
        ledger.ingest(event)
    grouped = {}
    for event in ledger.accepted.values():
        grouped.setdefault(event.key, []).append(event)
    result = {}
    for district, records in grouped.items():
        first = last = None
        total = 0
        for event in sorted(records, key=lambda e: (e.event_time, e.event_id)):
            t = event.event_time
            if last is not None and t-last > gap:
                result[(district, first, last+gap)] = total
                first, total = None, 0
            if first is None:
                first = t
            last = t
            total += event.energy_wh
        result[(district, first, last+gap)] = total
    return result

def session_changes(before, after):
    """Deterministic tombstones/replacements; no atomic delivery guarantee."""
    return [(k, None) for k in sorted(before.keys()-after.keys())] + [
        (k, after[k]) for k in sorted(after)
        if k not in before or before[k] != after[k]]

@dataclass(frozen=True)
class Update:
    key: tuple
    revision: int
    value: int

class RevisableWindows:
    """Exclusive frontier; initial publication at end, expiry at end+grace.
    Finite, in-memory identity and revision model; no durable transaction.
    """
    def __init__(self, width, grace):
        window_start(0, width)
        if type(grace) is not int or grace < 0:
            raise ValueError("nonnegative integer grace required")
        self.width, self.grace = width, grace
        self.frontier = None
        self.ledger = Ledger()
        self.totals = {}
        self.versions = {}
        self.expired = []

    def _update(self, key):
        revision = self.versions.get(key, 0) + 1
        self.versions[key] = revision
        return Update(key, revision, self.totals[key])

    def observe(self, event):
        if not self.ledger.ingest(event):
            return "duplicate", None
        start = window_start(event.event_time, self.width)
        key = (event.key, start)
        end = start + self.width
        if self.frontier is not None and self.frontier >= end+self.grace:
            self.expired.append(event)
            return "expired", None
        self.totals[key] = self.totals.get(key,0) + event.energy_wh
        if self.frontier is not None and self.frontier >= end:
            return "revision", self._update(key)
        return "accepted", None

    def advance(self, frontier):
        if type(frontier) is not int or (
            self.frontier is not None and frontier < self.frontier
        ):
            raise ValueError("frontier must be a nondecreasing integer")
        self.frontier = frontier
        updates = []
        for key in sorted(self.totals):
            end = key[1] + self.width
            if frontier >= end and key not in self.versions:
                updates.append(self._update(key))
            if frontier >= end+self.grace:
                del self.totals[key]
                del self.versions[key]
        return updates

class RevisionSink:
    """In-memory replacement sink, validates equal revision payloads."""
    def __init__(self):
        self.latest = {}
    def apply(self, update):
        old = self.latest.get(update.key)
        if old is not None:
            if update.revision < old.revision:
                return False
            if update.revision == old.revision:
                if update.value != old.value:
                    raise ValueError("revision payload conflict")
                return False
        self.latest[update.key] = update
        return True

def demo():
    events=(Event("a","north",10,10,20),Event("b","north",30,30,40))
    bridge=Event("c","north",20,40,10)
    print("membership at 45:", hopping_starts(45,60,30))
    before=sessions(events,10)
    after=sessions(events+(bridge,),10)
    print("sessions before:",sorted(before.items()))
    print("sessions after:",sorted(after.items()))
    print("session changes:",session_changes(before,after))
    model=RevisableWindows(60,20)
    print("observe:",model.observe(events[0]))
    print("frontier 60:",model.advance(60))
    print("late within grace:",model.observe(events[1]))
    print("frontier 80:",model.advance(80))
    print("after expiry:",model.observe(bridge))

if __name__=="__main__":
    demo()
