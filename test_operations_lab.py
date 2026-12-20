import itertools
import unittest
from operations_lab import CreditPipeline, Fact, balances, catchup_ticks, counter_delta, reconcile


class PipelineTests(unittest.TestCase):
    def test_bad_capacity(self):
        for c in (0,-1,True):
            with self.assertRaises(ValueError):
                CreditPipeline(c)

    def test_invalid_rate(self):
        p = CreditPipeline(6)
        for rates in [(-1,1,1),(1,1.5,1),(1,1,False)]:
            with self.assertRaises(ValueError):
                p.tick(*rates)
        self.assertEqual(p.offered,0)

    def test_first_step(self):
        p = CreditPipeline(6)
        s = p.tick(5,5,2)
        self.assertEqual((s.admitted,s.drained,s.buffer),(5,0,5))

    def test_credit_limit(self):
        p = CreditPipeline(6)
        p.tick(5,5,2)
        s = p.tick(5,5,2)
        self.assertEqual((s.admitted,s.source_wait,s.buffer),(3,2,6))

    def test_sink_stall(self):
        p = CreditPipeline(6)
        p.tick(6,6,0)
        s = p.tick(5,5,0)
        self.assertEqual((s.admitted,s.source_wait,s.buffer),(0,5,6))

    def test_upstream_limit(self):
        s = CreditPipeline(6).tick(10,3,10)
        self.assertEqual((s.admitted,s.source_wait),(3,7))

    def test_no_loss_recovery(self):
        p = CreditPipeline(6)
        for _ in range(3):
            p.tick(5,5,2)
        for _ in range(3):
            p.tick(0,5,5)
        self.assertEqual((p.source_wait,p.buffer,p.delivered),(0,0,15))

    def test_conservation_exhaustive(self):
        for steps in itertools.product(range(3), repeat=6):
            p = CreditPipeline(2)
            for i in range(0,6,3):
                p.tick(*steps[i:i+3])
                self.assertLessEqual(p.buffer,2)
                self.assertEqual(p.offered,p.source_wait+p.buffer+p.delivered)

    def test_zero_work(self):
        s = CreditPipeline(6).tick(0,0,0)
        self.assertEqual(s.delivered,0)

    def test_catchup_round(self):
        self.assertEqual(catchup_ticks(17,3,5),9)

    def test_catchup_equal(self):
        self.assertIsNone(catchup_ticks(5,3,3))

    def test_catchup_overload(self):
        self.assertIsNone(catchup_ticks(5,4,3))

    def test_catchup_empty(self):
        self.assertEqual(catchup_ticks(0,4,3),0)

    def test_invalid_catchup(self):
        with self.assertRaises(ValueError):
            catchup_ticks(-1,1,2)


class ReconciliationTests(unittest.TestCase):
    def setUp(self):
        self.a = Fact("a","north",20)
        self.b = Fact("b","north",20)

    def test_exact(self):
        self.assertEqual(reconcile([self.a,self.b],[self.b,self.a]), ({},{}))

    def test_equal_total_mismatch(self):
        expected = [self.a,self.b]
        observed = [self.a,self.a]
        self.assertEqual(balances(expected),balances(observed))
        self.assertEqual(reconcile(expected,observed),({self.b:1},{self.a:1}))

    def test_missing(self):
        self.assertEqual(reconcile([self.a],[]),({self.a:1},{}))

    def test_excess(self):
        self.assertEqual(reconcile([],[self.a]),({},{self.a:1}))

    def test_changed_payload(self):
        changed = Fact("a","north",21)
        self.assertEqual(reconcile([self.a],[changed]),({self.a:1},{changed:1}))

    def test_wrong_key(self):
        wrong = Fact("a","south",20)
        self.assertEqual(reconcile([self.a],[wrong]),({self.a:1},{wrong:1}))

    def test_duplicate_contract(self):
        self.assertEqual(reconcile([self.a,self.a],[self.a,self.a]),({},{}))

    def test_counter_normal(self):
        self.assertEqual(counter_delta(100,115),15)

    def test_counter_reset(self):
        self.assertIsNone(counter_delta(100,4))

    def test_counter_equal(self):
        self.assertEqual(counter_delta(4,4),0)

    def test_counter_invalid(self):
        with self.assertRaises(ValueError):
            counter_delta(-1,4)
