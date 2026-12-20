import unittest
from flink_lab import WatermarkWindows, Result, key_group, owner


class FlinkLabTests(unittest.TestCase):
    def test_stable_group(self):
        self.assertEqual(key_group("north", 8), key_group("north", 8))

    def test_group_range(self):
        self.assertTrue(all(0 <= key_group(str(k), 8) < 8 for k in range(100)))

    def test_invalid_max(self):
        with self.assertRaises(ValueError):
            key_group("north", 0)

    def test_owner(self):
        self.assertEqual([owner(g, 8, 3) for g in range(8)], [0,0,0,1,1,1,2,2])

    def test_invalid_owner(self):
        for args in [(8,8,3),(0,8,9),(0,8,0)]:
            with self.assertRaises(ValueError):
                owner(*args)

    def test_rescale(self):
        self.assertEqual([owner(g, 8, 2) for g in range(8)], [0]*4+[1]*4)

    def model(self):
        return WatermarkWindows(("A","B"), 10, 2, 3)

    def test_invalid_channels(self):
        with self.assertRaises(ValueError):
            WatermarkWindows(("A","A"), 10, 2, 3)

    def test_invalid_width(self):
        with self.assertRaises(ValueError):
            WatermarkWindows(("A",), 0, 2, 3)

    def test_unknown_channel(self):
        with self.assertRaises(ValueError):
            self.model().record("C","n",1,1)

    def test_unknown_idle(self):
        with self.assertRaises(ValueError):
            self.model().set_idle("C")

    def test_no_initial_watermark(self):
        w = self.model()
        w.record("A","n",12,1)
        self.assertEqual(w.pulse(), [])
        self.assertIsNone(w.watermark)

    def test_periodic_only(self):
        w = self.model()
        w.record("A","n",12,1)
        w.record("B","n",12,1)
        self.assertIsNone(w.watermark)
        w.pulse()
        self.assertEqual(w.watermark,9)

    def test_minimum(self):
        w = self.model()
        w.record("A","n",20,1)
        w.record("B","n",8,1)
        w.pulse()
        self.assertEqual(w.watermark,5)

    def test_idle_exclusion(self):
        w = self.model()
        w.record("A","n",12,1)
        w.set_idle("B")
        w.pulse()
        self.assertEqual(w.watermark,9)

    def test_all_idle_no_advance(self):
        w = self.model()
        w.set_idle("A")
        w.set_idle("B")
        self.assertEqual(w.pulse(),[])
        self.assertIsNone(w.watermark)

    def test_reactivation_no_regression(self):
        w = self.model()
        w.record("A","n",12,1)
        w.set_idle("B")
        w.pulse()
        w.record("B","n",3,1)
        w.pulse()
        self.assertEqual(w.watermark,9)

    def test_initial(self):
        w = self.model()
        w.record("A","n",2,20)
        w.record("B","n",8,35)
        w.record("A","n",12,1)
        w.set_idle("B")
        self.assertEqual(w.pulse(),[Result("n",0,55,1)])

    def test_late_revision(self):
        w = self.model()
        w.record("A","n",2,20)
        w.record("A","n",12,1)
        w.set_idle("B")
        w.pulse()
        self.assertEqual(w.record("B","n",9,5),(True,[Result("n",0,25,2)]))

    def test_cleanup_at_exact_boundary(self):
        w = self.model()
        w.record("A","n",2,20)
        w.record("A","n",15,1)
        w.set_idle("B")
        self.assertEqual(w.pulse(),[Result("n",0,20,1)])
        self.assertEqual(w.watermark,12)
        self.assertNotIn(("n",0),w.totals)
        self.assertEqual(w.record("B","n",9,5),(False,[]))

    def test_no_duplicate_pulse(self):
        w = self.model()
        w.record("A","n",2,20)
        w.record("A","n",12,1)
        w.set_idle("B")
        w.pulse()
        self.assertEqual(w.pulse(),[])

    def test_zero_allowed(self):
        w = WatermarkWindows(("A",),10,2,0)
        w.record("A","n",2,20)
        w.record("A","n",12,1)
        self.assertEqual(w.pulse(),[Result("n",0,20,1)])
        self.assertEqual(w.record("A","n",9,3),(False,[]))

    def test_late_first_fire(self):
        w = self.model()
        w.record("A","n",12,1)
        w.set_idle("B")
        w.pulse()
        self.assertEqual(w.record("B","n",9,3),(True,[Result("n",0,3,1)]))

    def test_late_relative_to_watermark_still_open(self):
        w = self.model()
        w.record("A","n",15,1)
        w.set_idle("B")
        w.pulse()
        self.assertEqual(w.record("B","n",11,3),(True,[]))
