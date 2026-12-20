"""Chapter 29: compare two analytical definitions and detect altered key."""
import unittest
from streamlab import Event, aggregate
from operations_lab import Fact, reconcile

EVENTS = [Event("a","north",2,2,10), Event("b","north",8,8,20),
          Event("c","north",12,12,30), Event("d","south",4,4,5)]

class EvolutionTests(unittest.TestCase):
    def test_definition_change(self):
        old = aggregate(EVENTS, width=10)
        new = aggregate(EVENTS, width=15)
        self.assertEqual(old,{("north",0):30,("north",10):30,("south",0):5})
        self.assertEqual(new,{("north",0):60,("south",0):5})
        self.assertEqual(sum(old.values()),sum(new.values()))
        self.assertEqual(sum(new.values()),65)

    def test_equal_total_changed_key(self):
        expected = [Fact(e.event_id,e.key,e.energy_wh) for e in EVENTS]
        changed = expected[:-1]+[Fact("d","north",5)]
        self.assertEqual(sum(x.amount for x in expected),sum(x.amount for x in changed))
        missing, excess = reconcile(expected,changed)
        self.assertEqual(dict(missing),{Fact("d","south",5):1})
        self.assertEqual(dict(excess),{Fact("d","north",5):1})
