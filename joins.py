"""Deterministic join semantics lab; not a Kafka Streams emulator."""
from dataclasses import dataclass
from hashlib import sha256


def route(key: str, partitions: int) -> int:
    """Stable teaching partitioner (not Kafka's default)."""
    if partitions < 1:
        raise ValueError("partitions must be positive")
    return int.from_bytes(sha256(key.encode()).digest()[:8], "big") % partitions


@dataclass(frozen=True)
class Observation:
    id: str
    key: str
    time: int
    value: int


class LocalTable:
    def __init__(self):
        self.rows: dict[str, str] = {}

    def update(self, key: str, value: str | None):
        if value is None:
            self.rows.pop(key, None)
        else:
            self.rows[key] = value

    def enrich(self, event: Observation):
        return event.id, self.rows.get(event.key)


class TemporalTable:
    """Explicit versioned reference history; no implicit pruning."""
    def __init__(self):
        self.rows: dict[str, dict[int, str | None]] = {}

    def update(self, key: str, effective: int, value: str | None):
        versions = self.rows.setdefault(key, {})
        if effective in versions and versions[effective] != value:
            raise ValueError("conflicting version")
        versions[effective] = value

    def enrich(self, event: Observation):
        versions = self.rows.get(event.key, {})
        eligible = [t for t in versions if t <= event.time]
        return event.id, versions[max(eligible)] if eligible else None


class IntervalJoin:
    """Inner join with explicit, exclusive completeness frontiers.

    A side frontier F promises no future accepted record with time < F.
    Inclusive relation: left.time-before <= right.time <= left.time+after.
    """
    def __init__(self, before: int, after: int):
        if min(before, after) < 0:
            raise ValueError("negative bound")
        self.before, self.after = before, after
        self.frontier = {"left": None, "right": None}
        self.buffers = {"left": [], "right": []}

    def push(self, side: str, event: Observation):
        other = {"left": "right", "right": "left"}[side]
        f = self.frontier[side]
        if f is not None and event.time < f:
            raise ValueError("event behind frontier")
        matches = []
        for peer in self.buffers[other]:
            l, r = (event, peer) if side == "left" else (peer, event)
            if l.key == r.key and l.time-self.before <= r.time <= l.time+self.after:
                matches.append((l.id, r.id))
        self.buffers[side].append(event)
        self._prune()
        return matches

    def advance(self, side: str, frontier: int):
        prev = self.frontier[side]
        if prev is not None and frontier < prev:
            raise ValueError("frontier regression")
        self.frontier[side] = frontier
        self._prune()

    def _prune(self):
        for side, opposite, distance in (
            ("left", "right", self.after),
            ("right", "left", self.before),
        ):
            f = self.frontier[opposite]
            if f is not None:
                self.buffers[side] = [
                    e for e in self.buffers[side] if e.time + distance >= f
                ]


if __name__ == "__main__":
    e = Observation("energy-1", "pump-A", 12, 20)
    latest, historical = LocalTable(), TemporalTable()
    latest.update(e.key, "north")
    historical.update(e.key, 0, "north")
    latest.update(e.key, "south")
    historical.update(e.key, 15, "south")
    print("latest:", latest.enrich(e), "temporal:", historical.enrich(e))
    j = IntervalJoin(2, 3)
    j.push("right", Observation("repair-1", e.key, 10, 1))
    j.push("right", Observation("repair-2", e.key, 15, 1))
    print("pairs:", j.push("left", e))
    j.advance("right", 15)
    print("left at frontier 15:", len(j.buffers["left"]))
    j.advance("right", 16)
    print("left at frontier 16:", len(j.buffers["left"]))
