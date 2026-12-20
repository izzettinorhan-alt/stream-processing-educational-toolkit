import unittest
from finality import CapacityExceeded, Change, Commit, FinalWindows, restore


class FinalityTests(unittest.TestCase):
    def test_invalid_config(self):
        for args in [(0, 0, 1), (1, -1, 1), (1, 0, 0)]:
            with self.assertRaises(ValueError):
                FinalWindows(*args)

    def test_negative_time(self):
        with self.assertRaises(ValueError):
            FinalWindows(10, 3, 1).ingest("a", -1, 1)

    def test_no_provisional(self):
        self.assertEqual(FinalWindows(10, 3, 2).ingest("a", 2, 20), (True, []))

    def test_grace_before_boundary(self):
        w = FinalWindows(10, 3, 2)
        w.ingest("a", 12, 1)
        self.assertEqual(w.ingest("a", 9, 7), (True, []))

    def test_exact_close(self):
        w = FinalWindows(10, 3, 2)
        w.ingest("a", 2, 20)
        self.assertEqual(w.ingest("a", 13, 1), (True, [(("a", 0), 20)]))

    def test_late_reject(self):
        w = FinalWindows(10, 3, 2)
        w.ingest("a", 13, 1)
        self.assertEqual(w.ingest("a", 9, 99), (False, []))

    def test_zero_grace(self):
        w = FinalWindows(10, 0, 2)
        w.ingest("a", 9, 4)
        self.assertEqual(w.ingest("a", 10, 1), (True, [(("a", 0), 4)]))

    def test_window_membership(self):
        w = FinalWindows(10, 3, 2)
        w.ingest("a", 9, 1)
        w.ingest("a", 10, 2)
        self.assertEqual(w.pending, {("a", 0): 1, ("a", 10): 2})

    def test_time_monotonic(self):
        w = FinalWindows(10, 3, 2)
        w.ingest("a", 12, 1)
        w.ingest("a", 10, 1)
        self.assertEqual(w.time, 12)

    def test_repeated_key_capacity(self):
        w = FinalWindows(10, 3, 1)
        w.ingest("a", 1, 2)
        w.ingest("a", 2, 3)
        self.assertEqual(w.pending, {("a", 0): 5})

    def test_overflow_atomic(self):
        w = FinalWindows(10, 3, 1)
        w.ingest("a", 1, 2)
        with self.assertRaises(CapacityExceeded):
            w.ingest("b", 2, 3)
        self.assertEqual((w.time, w.pending), (1, {("a", 0): 2}))

    def test_capacity_released(self):
        w = FinalWindows(10, 3, 1)
        w.ingest("a", 1, 2)
        self.assertEqual(w.ingest("b", 13, 3), (True, [(("a", 0), 2)]))

    def test_multiple_close(self):
        w = FinalWindows(10, 3, 3)
        w.ingest("b", 1, 1)
        w.ingest("a", 1, 2)
        self.assertEqual(w.ingest("c", 13, 3)[1], [(("a", 0), 2), (("b", 0), 1)])

    def test_no_reemit(self):
        w = FinalWindows(10, 3, 2)
        w.ingest("a", 1, 1)
        w.ingest("a", 13, 1)
        self.assertEqual(w.ingest("a", 14, 1)[1], [])

    def test_late_contribution(self):
        w = FinalWindows(10, 3, 2)
        for t, v in [(2, 20), (10, 1), (8, 35)]:
            w.ingest("a", t, v)
        self.assertEqual(w.ingest("a", 13, 2)[1], [(("a", 0), 55)])

    def test_restore_empty(self):
        self.assertEqual(restore([]), (0, {}, []))

    def test_restore_replace(self):
        commits = [Commit(3, (Change("a", 20),), (("a", 20),)),
                   Commit(7, (Change("a", 55),), (("a", 55),))]
        self.assertEqual(restore(commits), (7, {"a": 55}, [("a", 20), ("a", 55)]))

    def test_restore_tombstone(self):
        self.assertEqual(restore([Commit(1, (Change("a", 1),), ()),
                                  Commit(2, (Change("a", None),), ())]),
                         (2, {}, []))

    def test_restore_missing_tombstone(self):
        self.assertEqual(restore([Commit(1, (Change("a", None),), ())]), (1, {}, []))

    def test_restore_regression(self):
        with self.assertRaises(ValueError):
            restore([Commit(2, (), ()), Commit(1, (), ())])

    def test_restore_equal_position(self):
        with self.assertRaises(ValueError):
            restore([Commit(2, (), ()), Commit(2, (), ())])

    def test_restore_uncommitted_excluded(self):
        committed = [Commit(3, (Change("a", 20),), (("a", 20),))]
        candidate = Commit(7, (Change("a", 55),), (("a", 55),))
        self.assertNotEqual(restore(committed), restore(committed + [candidate]))
        self.assertEqual(restore(committed), (3, {"a": 20}, [("a", 20)]))
