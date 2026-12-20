"""Discrete, finite teaching model; not Apache Flink."""
from hashlib import sha256
from dataclasses import dataclass


def key_group(key: str, maximum: int) -> int:
    if maximum <= 0:
        raise ValueError("maximum parallelism must be positive")
    return int.from_bytes(sha256(key.encode()).digest()[:8], "big") % maximum


def owner(group: int, maximum: int, parallelism: int) -> int:
    if not 1 <= parallelism <= maximum or not 0 <= group < maximum:
        raise ValueError("invalid group assignment")
    return group * parallelism // maximum


@dataclass(frozen=True)
class Result:
    key: str
    start: int
    total: int
    revision: int


class WatermarkWindows:
    """Integer milliseconds with inclusive watermark and periodic emission.

    All input IDs are unique by fixture contract. No runtime, persistence,
    automatic idleness or native Flink watermark generator is implemented.
    """
    def __init__(self, channels, width, disorder, allowed):
        channels = tuple(channels)
        if not channels or len(set(channels)) != len(channels):
            raise ValueError("channels must be unique and nonempty")
        if width <= 0 or min(disorder, allowed) < 0:
            raise ValueError("invalid time parameters")
        self.width, self.disorder, self.allowed = width, disorder, allowed
        self.maximum = dict.fromkeys(channels)
        self.idle = set()
        self.watermark = None
        self.totals = {}
        self.revisions = {}

    def _max_ts(self, k):
        return k[1] + self.width - 1

    def _emit(self, k):
        rev = self.revisions.get(k, 0) + 1
        self.revisions[k] = rev
        return Result(*k, self.totals[k], rev)

    def record(self, channel, key, stamp, value):
        if channel not in self.maximum or stamp < 0:
            raise ValueError("invalid record")
        self.idle.discard(channel)
        old = self.maximum[channel]
        self.maximum[channel] = stamp if old is None else max(old, stamp)
        k = (key, stamp // self.width * self.width)
        w = self.watermark
        if w is not None and w >= self._max_ts(k) + self.allowed:
            return False, []
        self.totals[k] = self.totals.get(k, 0) + value
        if w is not None and w >= self._max_ts(k):
            return True, [self._emit(k)]
        return True, []

    def set_idle(self, channel):
        if channel not in self.maximum:
            raise ValueError("unknown channel")
        self.idle.add(channel)

    def pulse(self):
        active = [m for c, m in self.maximum.items() if c not in self.idle]
        if not active or any(m is None for m in active):
            return []
        candidate = min(active) - self.disorder - 1
        if self.watermark is not None and candidate <= self.watermark:
            return []
        self.watermark = candidate
        out = []
        for k in sorted(self.totals):
            if candidate >= self._max_ts(k) and k not in self.revisions:
                out.append(self._emit(k))
        for k in list(self.totals):
            if candidate >= self._max_ts(k) + self.allowed:
                del self.totals[k]
                self.revisions.pop(k, None)
        return out


def demo():
    w = WatermarkWindows(("A", "B"), 10000, 2000, 3000)
    w.record("A", "north", 2000, 20)
    w.record("B", "north", 8000, 35)
    w.record("A", "north", 15000, 1)
    print("blocked:", w.pulse(), w.watermark)
    # Use separate example for initial firing and correction before cleanup.
    v = WatermarkWindows(("A", "B"), 10000, 2000, 3000)
    v.record("A", "north", 2000, 20)
    v.record("B", "north", 8000, 35)
    v.record("A", "north", 12000, 1)
    v.set_idle("B")
    print("initial:", v.pulse(), v.watermark)
    print("resumed:", v.record("B", "north", 9000, 5))
    v.record("A", "north", 15000, 1)
    v.record("B", "north", 15000, 1)
    print("cleanup:", v.pulse(), v.watermark, ("north", 0) in v.totals)
    print("too late:", v.record("B", "north", 9500, 99))
    print("groups 0..7 at p=3:", [owner(g, 8, 3) for g in range(8)])


if __name__ == "__main__":
    demo()
