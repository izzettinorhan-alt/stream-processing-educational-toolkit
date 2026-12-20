import tempfile
import unittest
from pathlib import Path
from capstone import Capstone, FIXTURE, Input, LostAck, run


class CapstoneTests(unittest.TestCase):
    def setUp(self):
        self.t = tempfile.TemporaryDirectory()
        self.addCleanup(self.t.cleanup)
        self.p = Path(self.t.name)
        self.s = Capstone(self.p/"a.db")

    def test_initial(self):
        self.assertEqual(self.s.inspect(),dict(position=0,frontier=None,final=[],pending=[],statuses=[]))

    def test_full_fixture(self):
        r = run(self.p/"b.db")
        self.assertEqual(r["final"],[("north",0,55),("north",10,7),("south",0,9),("south",10,6)])
        self.assertEqual(r["statuses"],[("accepted",5),("duplicate",1),("frontier",2),("late",1)])
        self.assertEqual(r["position"],9)
        self.assertFalse(r["pending"])

    def test_all_failure_boundaries(self):
        expected = run(self.p/"clean.db")
        for i in range(len(FIXTURE)):
            for mode in ("before","after"):
                with self.subTest(i=i,mode=mode):
                    self.assertEqual(run(self.p/f"{i}-{mode}.db",i,mode),expected)

    def test_before_rollback(self):
        with self.assertRaises(LostAck):
            self.s.apply(0,FIXTURE[0],"before")
        self.assertEqual(self.s.inspect()["position"],0)
        self.assertFalse(self.s.inspect()["pending"])

    def test_after_commit(self):
        with self.assertRaises(LostAck):
            self.s.apply(0,FIXTURE[0],"after")
        self.assertEqual(self.s.inspect()["pending"],[("north",0,20)])
        self.assertEqual(self.s.apply(0,FIXTURE[0]),"replayed")

    def test_replay_conflict(self):
        self.s.apply(0,FIXTURE[0])
        with self.assertRaises(ValueError):
            self.s.apply(0,FIXTURE[1])

    def test_identity_conflict(self):
        self.s.apply(0,FIXTURE[0])
        with self.assertRaises(ValueError):
            self.s.apply(1,Input("event",2,"e1","south",20))
        self.assertEqual(self.s.inspect()["position"],1)

    def test_duplicate(self):
        self.s.apply(0,FIXTURE[0])
        self.assertEqual(self.s.apply(1,FIXTURE[0]),"duplicate")
        self.assertEqual(self.s.inspect()["pending"],[("north",0,20)])

    def test_position_gap(self):
        with self.assertRaises(ValueError):
            self.s.apply(1,FIXTURE[0])

    def test_frontier_regression(self):
        self.s.apply(0,Input("frontier",13))
        with self.assertRaises(ValueError):
            self.s.apply(1,Input("frontier",12))

    def test_exact_cleanup(self):
        self.s.apply(0,FIXTURE[0])
        self.s.apply(1,Input("frontier",12))
        self.assertFalse(self.s.inspect()["final"])
        self.s.apply(2,Input("frontier",13))
        self.assertEqual(self.s.inspect()["final"],[("north",0,20)])

    def test_late(self):
        self.s.apply(0,Input("frontier",13))
        self.assertEqual(self.s.apply(1,FIXTURE[0]),"late")
        self.assertEqual(self.s.apply(2,FIXTURE[0]),"duplicate")
        self.assertFalse(self.s.inspect()["pending"])

    def test_next_window(self):
        self.s.apply(0,Input("frontier",13))
        self.assertEqual(self.s.apply(1,FIXTURE[1]),"accepted")

    def test_same_frontier(self):
        self.s.apply(0,FIXTURE[0])
        self.s.apply(1,Input("frontier",13))
        self.s.apply(2,Input("frontier",13))
        self.assertEqual(self.s.inspect()["final"],[("north",0,20)])

    def test_bad_input(self):
        for args in (("unknown",1),("event",-1,"x","n",1),("event",1,"","n",1),("event",1,"x","n",-1),("frontier",1,"x")):
            with self.assertRaises(ValueError):
                Input(*args)

    def test_bad_position(self):
        with self.assertRaises(ValueError):
            self.s.apply(-1,FIXTURE[0])
