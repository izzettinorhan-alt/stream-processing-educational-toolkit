import unittest
from streamlab import Event, Ledger, FIXTURE, aggregate, window_start

class StreamLabTests(unittest.TestCase):
    def test_half_open_boundary(self):
        self.assertEqual([window_start(t,60) for t in (0,59,60,119,120)], [0,0,60,60,120])
    def test_negative_time(self):
        self.assertEqual(window_start(-1,60), -60)
    def test_invalid_width(self):
        with self.assertRaises(ValueError): window_start(0,0)
    def test_raw_event_buckets(self):
        self.assertEqual(aggregate(FIXTURE), {("north",0):270,("north",60):70})
    def test_raw_arrival_buckets(self):
        self.assertEqual(aggregate(FIXTURE, clock="arrival"), {("north",0):120,("north",60):220})
    def test_identity_replay(self):
        ledger = Ledger()
        self.assertTrue(ledger.ingest(FIXTURE[0]))
        self.assertFalse(ledger.ingest(FIXTURE[3]))
        self.assertEqual(ledger.totals(), {("north",0):120})
    def test_correct_totals(self):
        ledger = Ledger()
        for e in FIXTURE: ledger.ingest(e)
        self.assertEqual(ledger.totals(), {("north",0):150,("north",60):70})
    def test_conflict(self):
        ledger = Ledger()
        ledger.ingest(FIXTURE[0])
        with self.assertRaises(ValueError):
            ledger.ingest(Event("a","north",12,90,999))
    def test_order_independent_event_sum(self):
        self.assertEqual(aggregate(FIXTURE), aggregate(reversed(FIXTURE)))
    def test_key_separation(self):
        self.assertEqual(aggregate([Event("x","south",12,15,5),FIXTURE[0]]),{("south",0):5,("north",0):120})
    def test_invalid_energy(self):
        with self.assertRaises(ValueError): Event("x","north",12,13,-1)
    def test_unknown_clock(self):
        with self.assertRaises(ValueError): aggregate(FIXTURE,clock="unknown")

if __name__ == "__main__":
    unittest.main()
