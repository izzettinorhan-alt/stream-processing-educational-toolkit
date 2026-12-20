import unittest
from eventtime import TimedObservation, Frontier

class ClockTests(unittest.TestCase):
    def test_delay_decomposition(self):
        self.assertEqual(TimedObservation(50,80,92).delays(),(30,12,42))
    def test_clock_skew(self):
        self.assertEqual(TimedObservation(100,90,95).delays(),(-10,5,-5))
    def test_queue_direction(self):
        with self.assertRaises(ValueError): TimedObservation(0,3,2)
    def test_seconds_required(self):
        with self.assertRaises(ValueError): TimedObservation(0.1,3,4)

class FrontierTests(unittest.TestCase):
    def test_empty_partitions(self):
        with self.assertRaises(ValueError): Frontier((),10)
    def test_duplicate_partitions(self):
        with self.assertRaises(ValueError): Frontier(("A","A"),10)
    def test_invalid_disorder(self):
        with self.assertRaises(ValueError): Frontier(("A",),-1)
    def test_invalid_idle(self):
        with self.assertRaises(ValueError): Frontier(("A",),10,0)
    def test_unseen_active_blocks(self):
        f=Frontier(("A","B"),10)
        self.assertEqual(f.observe("A",100,1),(False,None))
    def test_minimum(self):
        f=Frontier(("A","B"),10)
        f.observe("A",100,1)
        self.assertEqual(f.observe("B",40,2),(False,30))
        self.assertEqual(f.observe("A",130,10),(False,30))
    def test_no_idle_without_timeout(self):
        f=Frontier(("A","B"),10)
        f.observe("A",100,1)
        f.observe("B",40,2)
        self.assertEqual(f.tick(1000),30)
    def test_idle_and_resume_trace(self):
        f=Frontier(("A","B"),10,10)
        self.assertEqual(f.observe("A",100,1),(False,None))
        self.assertEqual(f.observe("B",40,2),(False,30))
        self.assertEqual(f.observe("A",130,10),(False,30))
        self.assertEqual(f.tick(12),120)
        self.assertEqual(f.active(),("A",))
        self.assertEqual(f.observe("B",70,13),(True,120))
        self.assertEqual(f.observe("A",140,14),(False,120))
        self.assertEqual(f.observe("B",150,15),(False,130))
    def test_exclusive_boundary(self):
        f=Frontier(("A",),10)
        f.observe("A",100,1)
        self.assertEqual(f.observe("A",90,2),(False,90))
        self.assertEqual(f.observe("A",89,3),(True,90))
    def test_all_idle_holds(self):
        f=Frontier(("A",),10,5)
        f.observe("A",100,1)
        self.assertEqual(f.tick(6),90)
        self.assertEqual(f.active(),())
    def test_initial_idle_releases(self):
        f=Frontier(("A","B"),10,10)
        f.observe("A",100,8)
        self.assertEqual(f.tick(10),90)
    def test_no_progress_without_observation(self):
        f=Frontier(("A",),10,5)
        self.assertIsNone(f.tick(100))
    def test_time_regression(self):
        f=Frontier(("A",),10)
        f.tick(2)
        with self.assertRaises(ValueError): f.observe("A",100,1)
        self.assertIsNone(f.current)
    def test_unknown_partition(self):
        f=Frontier(("A",),10)
        with self.assertRaises(ValueError): f.observe("B",100,1)
    def test_old_timestamp_does_not_reset_max(self):
        f=Frontier(("A",),10)
        f.observe("A",100,1)
        self.assertEqual(f.observe("A",20,2),(True,90))
        self.assertEqual(f.maximum["A"],100)

if __name__ == "__main__":
    unittest.main()
