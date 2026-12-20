import unittest
from checkpoint_lab import TimerBook,TTLStore,AlignedSum,Snapshot

class TimerTests(unittest.TestCase):
    def test_domains_and_boundary(self):
        t=TimerBook();t.register("event","a","close",60)
        self.assertEqual(t.advance("processing",100),[])
        self.assertEqual(t.advance("event",59),[])
        self.assertEqual(t.advance("event",60),[(60,"a","close")])
    def test_once(self):
        t=TimerBook();t.register("event","a","x",1)
        self.assertEqual(len(t.advance("event",1)),1)
        self.assertEqual(t.advance("event",2),[])
    def test_replace(self):
        t=TimerBook();t.register("event","a","x",1);t.register("event","a","x",2)
        self.assertEqual(t.advance("event",1),[])
        self.assertEqual(t.advance("event",2),[(2,"a","x")])
    def test_cancel(self):
        t=TimerBook();t.register("event","a","x",1)
        self.assertEqual(t.cancel("event","a","x"),1)
        self.assertEqual(t.advance("event",1),[])
    def test_order(self):
        t=TimerBook()
        for k,d in (("b",2),("a",2),("z",1)): t.register("event",k,"x",d)
        self.assertEqual(t.advance("event",4),[(1,"z","x"),(2,"a","x"),(2,"b","x")])
    def test_regression(self):
        t=TimerBook();t.advance("event",5)
        with self.assertRaises(ValueError): t.advance("event",4)
    def test_past_deadline(self):
        t=TimerBook();t.advance("event",5)
        with self.assertRaises(ValueError): t.register("event","a","x",4)
    def test_bad_domain(self):
        t=TimerBook()
        with self.assertRaises(ValueError): t.register("bad","a","x",4)

class TTLTests(unittest.TestCase):
    def test_expiry(self):
        t=TTLStore(10,2);t.put("a",7,0)
        self.assertEqual(t.get("a",9),7)
        self.assertIsNone(t.get("a",10))
    def test_read_no_refresh(self):
        t=TTLStore(3,2);t.put("a",7,0);t.get("a",2)
        self.assertIsNone(t.get("a",3))
    def test_write_refresh(self):
        t=TTLStore(3,1);t.put("a",1,0);t.put("a",2,2)
        self.assertEqual(t.get("a",4),2)
        self.assertIsNone(t.get("a",5))
    def test_capacity_reuse(self):
        t=TTLStore(10,2);t.put("a",7,0);t.put("b",9,1)
        self.assertFalse(t.put("c",11,2))
        self.assertEqual(t.advance(10),("a",))
        self.assertTrue(t.put("c",11,10))
    def test_capacity_no_eviction(self):
        t=TTLStore(10,1);t.put("a",7,0);self.assertFalse(t.put("b",9,1))
        self.assertEqual(t.get("a",1),7)
    def test_invalid_ttl(self):
        with self.assertRaises(ValueError): TTLStore(0,1)
    def test_time_regression(self):
        t=TTLStore(10,1);t.advance(1)
        with self.assertRaises(ValueError): t.advance(0)

class SnapshotTests(unittest.TestCase):
    def test_alignment_and_replay(self):
        op=AlignedSum(("A","B"))
        op.record("A",0,10);self.assertIsNone(op.barrier("A",1))
        op.record("A",1,100);self.assertEqual(op.total,10)
        op.record("B",0,20);snap=op.barrier("B",1)
        self.assertEqual(snap,Snapshot(1,30,(("A",1),("B",1))))
        self.assertEqual(op.total,130)
        op.record("B",1,200);self.assertEqual(op.total,330)
        r=AlignedSum.restore(snap);r.record("A",1,100);r.record("B",1,200)
        self.assertEqual(r.total,op.total)
    def test_no_snapshot_until_all(self):
        op=AlignedSum(("A","B"));op.barrier("A",1)
        self.assertIsNone(op.latest)
    def test_wrong_offset(self):
        op=AlignedSum(("A",))
        with self.assertRaises(ValueError): op.record("A",2,1)
    def test_repeat_barrier(self):
        op=AlignedSum(("A","B"));op.barrier("A",1)
        with self.assertRaises(ValueError): op.barrier("A",1)
    def test_wrong_checkpoint(self):
        op=AlignedSum(("A","B"))
        with self.assertRaises(ValueError): op.barrier("A",2)
    def test_multiple_buffered_records(self):
        op=AlignedSum(("A","B"));op.barrier("A",1)
        op.record("A",0,1);op.record("A",1,2)
        snap=op.barrier("B",1)
        self.assertEqual(snap.total,0);self.assertEqual(op.total,3)
        self.assertEqual(op.processed["A"],2)
    def test_second_checkpoint(self):
        op=AlignedSum(("A",));op.record("A",0,3);op.barrier("A",1)
        op.record("A",1,5);snap=op.barrier("A",2)
        self.assertEqual(snap,Snapshot(2,8,(("A",2),)))
    def test_replay_rejects_old_offset(self):
        op=AlignedSum(("A",));op.record("A",0,3);snap=op.barrier("A",1)
        restored=AlignedSum.restore(snap)
        with self.assertRaises(ValueError): restored.record("A",0,3)
    def test_unknown_channel(self):
        op=AlignedSum(("A",))
        with self.assertRaises(ValueError): op.record("B",0,1)

if __name__=="__main__":
    unittest.main()
