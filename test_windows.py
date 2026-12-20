import unittest
from streamlab import Event
from windows import (hopping_starts,hopping_totals,sessions,session_changes,
                     RevisableWindows,RevisionSink,Update)

def e(i,t,q=1,key="north"):
    return Event(i,key,t,t,q)

class WindowTests(unittest.TestCase):
    def test_tumbling_boundary(self):
        self.assertEqual(hopping_starts(59,60,60),(0,))
        self.assertEqual(hopping_starts(60,60,60),(60,))
    def test_hopping_overlap(self):
        self.assertEqual(hopping_starts(45,60,30),(0,30))
        self.assertEqual(hopping_starts(60,60,30),(30,60))
    def test_negative(self):
        self.assertEqual(hopping_starts(-1,60,30),(-60,-30))
    def test_gap(self):
        self.assertEqual(hopping_starts(8,5,10),())
    def test_nonmultiple(self):
        self.assertEqual(hopping_starts(8,7,3),(3,6))
    def test_bad_size(self):
        with self.assertRaises(ValueError): hopping_starts(0,0,1)
    def test_bad_step(self):
        with self.assertRaises(ValueError): hopping_starts(0,1,0)
    def test_hopping_dedup(self):
        x=e("a",45,7)
        self.assertEqual(hopping_totals([x,x],60,30),{("north",0):7,("north",30):7})
    def test_hopping_oracle(self):
        for t in range(-20,21):
            for width,step in ((7,3),(4,10),(60,30)):
                expected=tuple(s for s in range(-100,101) if s%step==0 and s<=t<s+width)
                self.assertEqual(hopping_starts(t,width,step),expected)
    def test_session_bridge(self):
        a,b,c=e("a",10,20),e("b",30,40),e("c",20,10)
        self.assertEqual(sessions([a,b],10),{("north",10,20):20,("north",30,40):40})
        self.assertEqual(sessions([a,b,c],10),{("north",10,40):70})
    def test_session_order(self):
        a,b,c=e("a",10),e("b",30),e("c",20)
        self.assertEqual(sessions([a,b,c],10),sessions([c,b,a],10))
    def test_session_isolation(self):
        self.assertEqual(len(sessions([e("a",0),e("b",0,key="south")],10)),2)
    def test_session_diff(self):
        old={("north",10,20):20,("north",30,40):40}
        new={("north",10,40):70}
        self.assertEqual(session_changes(old,new),[(("north",10,20),None),
                         (("north",30,40),None),(("north",10,40),70)])
    def test_session_invalid_gap(self):
        with self.assertRaises(ValueError): sessions([],0)

class RevisionTests(unittest.TestCase):
    def test_initial_and_late_revision(self):
        w=RevisableWindows(60,20)
        self.assertEqual(w.observe(e("a",10,20)),("accepted",None))
        self.assertEqual(w.advance(59),[])
        self.assertEqual(w.advance(60),[Update(("north",0),1,20)])
        self.assertEqual(w.observe(e("b",30,40)),("revision",Update(("north",0),2,60)))
    def test_expiration_boundary(self):
        w=RevisableWindows(60,20)
        w.observe(e("a",10))
        w.advance(79)
        self.assertEqual(w.observe(e("b",10))[0],"revision")
        w.advance(80)
        self.assertEqual(w.observe(e("c",10)),("expired",None))
        self.assertEqual(w.totals,{})
    def test_zero_grace(self):
        w=RevisableWindows(60,0)
        w.observe(e("a",10))
        self.assertEqual(w.advance(60),[Update(("north",0),1,1)])
        self.assertEqual(w.observe(e("b",20)),("expired",None))
    def test_first_late_record(self):
        w=RevisableWindows(60,20)
        w.advance(60)
        self.assertEqual(w.observe(e("a",10)),("revision",Update(("north",0),1,1)))
    def test_advance_jump(self):
        w=RevisableWindows(60,20)
        w.observe(e("a",10))
        self.assertEqual(w.advance(100),[Update(("north",0),1,1)])
        self.assertEqual(w.advance(101),[])
    def test_duplicate(self):
        w=RevisableWindows(60,20)
        a=e("a",10);w.observe(a);w.advance(60)
        self.assertEqual(w.observe(a),("duplicate",None))
    def test_behind_frontier_open_window(self):
        w=RevisableWindows(60,20);w.advance(30)
        self.assertEqual(w.observe(e("a",10)),("accepted",None))
    def test_frontier_regression(self):
        w=RevisableWindows(60,20);w.advance(20)
        with self.assertRaises(ValueError): w.advance(10)
    def test_sink_replay_and_stale(self):
        s=RevisionSink(); a=Update(("north",0),1,20);b=Update(("north",0),2,60)
        self.assertTrue(s.apply(b));self.assertFalse(s.apply(a));self.assertFalse(s.apply(b))
        self.assertEqual(s.latest[b.key],b)
    def test_sink_conflict(self):
        s=RevisionSink();s.apply(Update(("north",0),1,20))
        with self.assertRaises(ValueError): s.apply(Update(("north",0),1,21))

if __name__=="__main__":
    unittest.main()
