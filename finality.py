"""Finite teaching models of window finality and committed state recovery."""
from dataclasses import dataclass


class CapacityExceeded(RuntimeError):
    pass


class FinalWindows:
    """One synthetic task, nonnegative integer timestamps, no deduplication.

    Atomic rejection on capacity exhaustion; no emitted provisional results.
    """
    def __init__(self, width: int, grace: int, capacity: int):
        if width <= 0 or grace < 0 or capacity <= 0:
            raise ValueError("invalid configuration")
        self.width, self.grace, self.capacity = width, grace, capacity
        self.time = -1
        self.pending: dict[tuple[str, int], int] = {}

    def ingest(self, key: str, stamp: int, value: int):
        if stamp < 0:
            raise ValueError("negative timestamp")
        now = max(self.time, stamp)
        start = stamp // self.width * self.width
        boundary = lambda k: k[1] + self.width + self.grace
        ready = sorted((k, v) for k, v in self.pending.items()
                       if now >= boundary(k))
        remaining = {k: v for k, v in self.pending.items()
                     if now < boundary(k)}
        k = (key, start)
        accepted = now < boundary(k)
        if accepted:
            remaining[k] = remaining.get(k, 0) + value
        if len(remaining) > self.capacity:
            raise CapacityExceeded("final-result buffer full")
        self.pending, self.time = remaining, now
        return accepted, ready


@dataclass(frozen=True)
class Change:
    key: str
    value: int | None


@dataclass(frozen=True)
class Commit:
    next_position: int
    changes: tuple[Change, ...]
    outputs: tuple[tuple[str, int], ...]


def restore(commits: list[Commit]):
    """Recover committed replacement state and outputs in order.

    Finite batch fixture; positions strictly increase, may be sparse.
    Output history is deliberately retained rather than compacted.
    """
    position = 0
    state = {}
    output = []
    for commit in commits:
        if commit.next_position <= position:
            raise ValueError("non-increasing committed position")
        for change in commit.changes:
            if change.value is None:
                state.pop(change.key, None)
            else:
                state[change.key] = change.value
        output.extend(commit.outputs)
        position = commit.next_position
    return position, state, output


def demo():
    w = FinalWindows(10, 3, 10)
    for t, v in [(2, 20), (10, 1), (8, 35), (13, 2), (9, 99)]:
        print(t, w.ingest("north", t, v))
    committed = [
        Commit(3, (Change("north", 20),), (("north", 20),)),
        Commit(7, (Change("north", 55),), (("north", 55),)),
    ]
    print("committed recovery:", restore(committed))
    print("uncommitted candidate excluded:",
          restore(committed)[0] == 7)


if __name__ == "__main__":
    demo()
