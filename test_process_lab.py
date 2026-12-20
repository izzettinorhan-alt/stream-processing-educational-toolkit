import unittest
from process_lab import Alarm, ReferenceGate, SilenceMonitor
from joins import Observation


class SilenceTests(unittest.TestCase):
    def test_invalid_gap(self):
        with self.assertRaises(ValueError):
            SilenceMonitor(0)

    def test_exact_deadline(self):
        m = SilenceMonitor(10)
        m.observe("a", 10)
        self.assertEqual(m.advance(19), [])
        self.assertEqual(m.advance(20), [Alarm("a",20)])

    def test_replacement(self):
        m = SilenceMonitor(10)
        m.observe("a",10)
        m.observe("a",15)
        self.assertEqual(m.advance(20),[])
        self.assertEqual(m.advance(25),[Alarm("a",25)])

    def test_older_does_not_shorten(self):
        m = SilenceMonitor(10)
        m.observe("a",15)
        m.observe("a",12)
        self.assertEqual(m.deadlines["a"],25)

    def test_same_time(self):
        m = SilenceMonitor(10)
        m.observe("a",10)
        m.observe("a",10)
        self.assertEqual(m.advance(20),[Alarm("a",20)])

    def test_key_isolation(self):
        m = SilenceMonitor(10)
        m.observe("a",10)
        m.observe("b",12)
        self.assertEqual(m.advance(20),[Alarm("a",20)])
        self.assertEqual(m.advance(22),[Alarm("b",22)])

    def test_no_repeat(self):
        m = SilenceMonitor(10)
        m.observe("a",10)
        m.advance(20)
        self.assertEqual(m.advance(30),[])

    def test_rearm(self):
        m = SilenceMonitor(10)
        m.observe("a",10)
        m.advance(20)
        m.observe("a",21)
        self.assertEqual(m.advance(31),[Alarm("a",31)])

    def test_late_rejection(self):
        m = SilenceMonitor(10)
        m.advance(20)
        self.assertFalse(m.observe("a",20))
        self.assertEqual(m.deadlines,{})

    def test_regression(self):
        m = SilenceMonitor(10)
        m.advance(20)
        with self.assertRaises(ValueError):
            m.advance(19)

    def test_equal_deadlines_different_keys(self):
        m = SilenceMonitor(10)
        m.observe("b",10)
        m.observe("a",10)
        self.assertEqual(m.advance(20),[Alarm("a",20),Alarm("b",20)])


def event(i,t,key="p"):
    return Observation(i,key,t,1)


class GateTests(unittest.TestCase):
    def test_invalid_capacity(self):
        with self.assertRaises(ValueError):
            ReferenceGate(0)

    def test_wait_then_release(self):
        g = ReferenceGate(2)
        g.version("p",0,"north")
        self.assertEqual(g.observe(event("e",12)),[])
        self.assertEqual(g.advance(11),[])
        self.assertEqual(g.advance(12),[("e","north")])

    def test_late_in_order_version(self):
        g = ReferenceGate(2)
        g.version("p",0,"north")
        g.observe(event("e",12))
        g.version("p",15,"south")
        g.version("p",11,"west")
        self.assertEqual(g.advance(12),[("e","west")])

    def test_future_version_not_used(self):
        g = ReferenceGate(2)
        g.version("p",15,"south")
        g.observe(event("e",12))
        self.assertEqual(g.advance(12),[("e",None)])

    def test_late_version_rejected(self):
        g = ReferenceGate(2)
        g.advance(12)
        self.assertFalse(g.version("p",12,"north"))

    def test_version_after_watermark(self):
        g = ReferenceGate(2)
        g.advance(12)
        self.assertTrue(g.version("p",13,"south"))

    def test_immediate_old_probe(self):
        g = ReferenceGate(2)
        g.version("p",0,"north")
        g.advance(12)
        self.assertEqual(g.observe(event("e",10)),[("e","north")])

    def test_capacity_atomic(self):
        g = ReferenceGate(1)
        g.observe(event("e",12))
        with self.assertRaises(OverflowError):
            g.observe(event("f",13))
        self.assertEqual(g.pending,[event("e",12)])

    def test_capacity_freed(self):
        g = ReferenceGate(1)
        g.observe(event("e",12))
        g.advance(12)
        self.assertEqual(g.observe(event("f",13)),[])

    def test_tombstone(self):
        g = ReferenceGate(2)
        g.version("p",0,"north")
        g.version("p",10,None)
        g.observe(event("e",12))
        self.assertEqual(g.advance(12),[("e",None)])

    def test_conflict(self):
        g = ReferenceGate(2)
        g.version("p",10,"north")
        with self.assertRaises(ValueError):
            g.version("p",10,"south")

    def test_regression(self):
        g = ReferenceGate(2)
        g.advance(10)
        with self.assertRaises(ValueError):
            g.advance(9)

    def test_multiple_order(self):
        g = ReferenceGate(3)
        g.version("p",0,"north")
        g.observe(event("b",12))
        g.observe(event("a",12))
        g.observe(event("c",13))
        self.assertEqual(g.advance(12),[("a","north"),("b","north")])
        self.assertEqual(g.advance(13),[("c","north")])

    def test_other_key(self):
        g = ReferenceGate(2)
        g.version("p",0,"north")
        g.observe(event("e",12,"other"))
        self.assertEqual(g.advance(12),[("e",None)])
