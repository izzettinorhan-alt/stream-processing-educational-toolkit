import itertools
import unittest
from joins import IntervalJoin, LocalTable, Observation, TemporalTable, route


def obs(i, t, key="p"):
    return Observation(i, key, t, 1)


class JoinTests(unittest.TestCase):
    def test_route_deterministic(self):
        self.assertEqual(route("pump-A", 4), route("pump-A", 4))

    def test_route_range(self):
        for n in range(1, 12):
            self.assertTrue(0 <= route("pump-A", n) < n)

    def test_route_invalid(self):
        with self.assertRaises(ValueError):
            route("p", 0)

    def test_latest_replaces(self):
        table = LocalTable()
        table.update("p", "north")
        table.update("p", "south")
        self.assertEqual(table.enrich(obs("x", 1)), ("x", "south"))

    def test_latest_delete(self):
        table = LocalTable()
        table.update("p", "north")
        table.update("p", None)
        self.assertEqual(table.enrich(obs("x", 1)), ("x", None))

    def test_latest_missing(self):
        self.assertEqual(LocalTable().enrich(obs("x", 1)), ("x", None))

    def test_temporal_out_of_order(self):
        table = TemporalTable()
        table.update("p", 15, "south")
        table.update("p", 0, "north")
        self.assertEqual(table.enrich(obs("x", 12)), ("x", "north"))

    def test_temporal_equal(self):
        table = TemporalTable()
        table.update("p", 15, "south")
        self.assertEqual(table.enrich(obs("x", 15)), ("x", "south"))

    def test_temporal_no_prior(self):
        table = TemporalTable()
        table.update("p", 15, "south")
        self.assertEqual(table.enrich(obs("x", 14)), ("x", None))

    def test_temporal_tombstone(self):
        table = TemporalTable()
        table.update("p", 0, "north")
        table.update("p", 15, None)
        self.assertEqual(table.enrich(obs("x", 16)), ("x", None))

    def test_temporal_conflict(self):
        table = TemporalTable()
        table.update("p", 0, "north")
        with self.assertRaises(ValueError):
            table.update("p", 0, "south")

    def test_temporal_retry(self):
        table = TemporalTable()
        table.update("p", 0, "north")
        table.update("p", 0, "north")
        self.assertEqual(table.enrich(obs("x", 0)), ("x", "north"))

    def test_interval_bounds(self):
        j = IntervalJoin(2, 3)
        for t in (9, 10, 15, 16):
            j.push("right", obs(str(t), t))
        self.assertEqual(j.push("left", obs("l", 12)), [("l", "10"), ("l", "15")])

    def test_key_isolation(self):
        j = IntervalJoin(2, 3)
        j.push("left", obs("l", 12))
        self.assertEqual(j.push("right", obs("r", 12, "other")), [])

    def test_zero_bounds(self):
        j = IntervalJoin(0, 0)
        j.push("left", obs("l", 12))
        self.assertEqual(j.push("right", obs("r", 12)), [("l", "r")])

    def test_frontier_reject(self):
        j = IntervalJoin(2, 3)
        j.advance("left", 12)
        with self.assertRaises(ValueError):
            j.push("left", obs("l", 11))

    def test_frontier_equal_accept(self):
        j = IntervalJoin(2, 3)
        j.advance("left", 12)
        self.assertEqual(j.push("left", obs("l", 12)), [])

    def test_prune_left(self):
        j = IntervalJoin(2, 3)
        j.push("left", obs("l", 12))
        j.advance("right", 15)
        self.assertEqual(len(j.buffers["left"]), 1)
        j.advance("right", 16)
        self.assertEqual(len(j.buffers["left"]), 0)

    def test_prune_right(self):
        j = IntervalJoin(2, 3)
        j.push("right", obs("r", 12))
        j.advance("left", 14)
        self.assertEqual(len(j.buffers["right"]), 1)
        j.advance("left", 15)
        self.assertEqual(len(j.buffers["right"]), 0)

    def test_regression(self):
        j = IntervalJoin(2, 3)
        j.advance("right", 12)
        with self.assertRaises(ValueError):
            j.advance("right", 11)

    def test_negative_bound(self):
        with self.assertRaises(ValueError):
            IntervalJoin(-1, 0)

    def test_permutations(self):
        events = [("left", obs("l", 12)), ("right", obs("a", 10)),
                  ("right", obs("b", 15)), ("right", obs("c", 16))]
        for order in itertools.permutations(events):
            j = IntervalJoin(2, 3)
            result = []
            for side, event in order:
                result.extend(j.push(side, event))
            self.assertEqual(sorted(result), [("l", "a"), ("l", "b")])
