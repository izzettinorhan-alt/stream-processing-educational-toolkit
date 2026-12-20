import unittest
from streamlab import Event, Ledger, FIXTURE
from dataflow import (IncrementalTotals, worker_for, work_distribution,
                      partitioned_totals, skew_fixture)

class IncrementalTests(unittest.TestCase):
    def test_update_trace(self):
        model = IncrementalTotals()
        self.assertEqual([model.ingest(e) for e in FIXTURE],
                         [(("north",0),120), (("north",60),70),
                          (("north",0),150), None])
    def test_prefix_equality(self):
        model, ledger = IncrementalTotals(), Ledger()
        for event in FIXTURE:
            model.ingest(event)
            ledger.ingest(event)
            self.assertEqual(model.totals, ledger.totals())
    def test_conflict_no_update(self):
        model = IncrementalTotals()
        model.ingest(FIXTURE[0])
        with self.assertRaises(ValueError):
            model.ingest(Event("a","north",12,90,999))
        self.assertEqual(model.totals,{("north",0):120})
    def test_bad_width(self):
        with self.assertRaises(ValueError): IncrementalTotals(0)

class PartitionTests(unittest.TestCase):
    def test_stable_routing(self):
        self.assertEqual(worker_for("north",4), worker_for("north",4))
        self.assertIn(worker_for("north",4),range(4))
    def test_invalid_workers(self):
        with self.assertRaises(ValueError): worker_for("north",0)
    def test_invalid_shards(self):
        with self.assertRaises(ValueError): work_distribution([],4,0)
    def test_conservation_of_work(self):
        self.assertEqual(sum(work_distribution(skew_fixture(),4,8)),100)
    def test_skew_bound(self):
        self.assertGreaterEqual(max(work_distribution(skew_fixture(),4)),90)
    def test_shard_distributes_this_fixture(self):
        self.assertLess(max(work_distribution(skew_fixture(),4,8)),90)
    def test_partitioned_matches_oracle(self):
        events = skew_fixture() + (skew_fixture()[0],)
        ledger = Ledger()
        for event in events: ledger.ingest(event)
        for workers in (1,2,4,7):
            for shards in (1,2,8):
                with self.subTest(workers=workers,shards=shards):
                    self.assertEqual(partitioned_totals(events,workers,shards),
                                     ledger.totals())
    def test_conflict_rejected(self):
        with self.assertRaises(ValueError):
            partitioned_totals([FIXTURE[0],Event("a","south",12,99,120)],4,8)
    def test_empty(self):
        self.assertEqual(partitioned_totals([],4,8),{})
        self.assertEqual(work_distribution([],4,8),[0,0,0,0])
    def test_zero_energy_group(self):
        self.assertEqual(partitioned_totals([Event("z","north",0,1,0)],4,8),
                         {("north",0):0})
    def test_partitioned_windows_and_duplicates(self):
        self.assertEqual(partitioned_totals(FIXTURE,4,8),
                         {("north",0):150,("north",60):70})

if __name__ == "__main__":
    unittest.main()
