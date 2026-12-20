import unittest
from fractions import Fraction
from math import fsum
from streamlab import Event,FIXTURE
from state_agg import Moments,moments,grouped_moments,DeviceTracker,DeviceState,naive_float_sum

class AggregateTests(unittest.TestCase):
    def test_empty(self):
        self.assertIsNone(Moments().mean())
        self.assertIsNone(Moments().population_variance())
    def test_mean_variance(self):
        m=moments([10,20,90])
        self.assertEqual(m.mean(),40)
        self.assertEqual(m.population_variance(),Fraction(3800,3))
    def test_singleton(self):
        self.assertEqual(moments([17]).population_variance(),0)
    def test_merge_identity(self):
        m=moments([1,2,9])
        self.assertEqual(m.merge(Moments()),m)
    def test_merge_partitions(self):
        values=[-2,10,100,4,7]
        for i in range(len(values)+1):
            self.assertEqual(moments(values[:i]).merge(moments(values[i:])),moments(values))
    def test_order_independent(self):
        self.assertEqual(moments([1,2,9]),moments([9,2,1]))
    def test_large_offset(self):
        self.assertEqual(moments([10**20,10**20+2]).population_variance(),1)
    def test_reject_non_integer(self):
        with self.assertRaises(ValueError): moments([1.2])
    def test_grouped_fixture(self):
        g=grouped_moments(FIXTURE)
        self.assertEqual(g[("north",0)],moments([120,30]))
        self.assertEqual(g[("north",60)],moments([70]))
    def test_grouped_conflict(self):
        with self.assertRaises(ValueError):
            grouped_moments([FIXTURE[0],Event("a","north",12,99,5)])
    def test_floating_cancellation(self):
        x=[1e16,1.,-1e16]
        self.assertEqual(naive_float_sum(x),0.)
        self.assertEqual(fsum(x),1.)

class DeviceTests(unittest.TestCase):
    def setUp(self):
        self.t=DeviceTracker()
        self.t.provision("a",1)
    def test_initial(self):
        self.assertEqual(self.t.active["a"],DeviceState(1))
    def test_transition_and_retry(self):
        self.assertEqual(self.t.observe("a",1,1,"on"),"accepted")
        self.assertEqual(self.t.observe("a",1,1,"on"),"duplicate")
    def test_latest_conflict(self):
        self.t.observe("a",1,1,"on")
        with self.assertRaises(ValueError): self.t.observe("a",1,1,"off")
    def test_gap_no_mutation(self):
        self.assertEqual(self.t.observe("a",1,2,"off"),"gap")
        self.assertEqual(self.t.active["a"],DeviceState(1))
    def test_invalid_transition(self):
        self.assertEqual(self.t.observe("a",1,1,"off"),"invalid_transition")
        self.assertEqual(self.t.active["a"],DeviceState(1))
    def test_gap_retry(self):
        self.t.observe("a",1,1,"on")
        self.assertEqual(self.t.observe("a",1,3,"on"),"gap")
        self.t.observe("a",1,2,"off")
        self.assertEqual(self.t.observe("a",1,3,"on"),"accepted")
    def test_stale_sequence(self):
        self.t.observe("a",1,1,"on")
        self.t.observe("a",1,2,"off")
        self.assertEqual(self.t.observe("a",1,1,"on"),"stale_sequence")
    def test_key_isolation(self):
        self.t.provision("b",1)
        self.t.observe("a",1,1,"on")
        self.assertEqual(self.t.active["b"],DeviceState(1))
    def test_provision_active(self):
        with self.assertRaises(ValueError): self.t.provision("a",2)
    def test_generation_fence(self):
        self.t.retire("a",1)
        self.assertEqual(self.t.observe("a",1,1,"on"),"retired")
        with self.assertRaises(ValueError): self.t.provision("a",1)
        self.t.provision("a",2)
        self.assertEqual(self.t.observe("a",1,1,"on"),"stale_generation")
        self.assertEqual(self.t.observe("a",2,1,"on"),"accepted")
    def test_unknown_generation(self):
        self.assertEqual(self.t.observe("a",2,1,"on"),"unprovisioned")
        self.assertEqual(self.t.observe("z",1,1,"on"),"unprovisioned")
    def test_retirement_match(self):
        with self.assertRaises(ValueError): self.t.retire("a",2)
    def test_validation(self):
        with self.assertRaises(ValueError): self.t.observe("a",1,0,"on")
        with self.assertRaises(ValueError): self.t.observe("a",1,1,"bad")

if __name__=="__main__":
    unittest.main()
