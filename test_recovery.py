import json
import tempfile
import unittest
from pathlib import Path
from recovery import (write_snapshot,read_snapshot,replay_suffix,TransactionalLedger,InjectedFailure)
from checkpoint_lab import Snapshot

class SnapshotFileTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path=Path(self.tmp.name)/"snap.json"
        self.snap=Snapshot(1,30,(("A",1),("B",1)))
    def test_roundtrip(self):
        write_snapshot(self.path,self.snap)
        self.assertEqual(read_snapshot(self.path),self.snap)
    def test_replace(self):
        write_snapshot(self.path,self.snap)
        s=Snapshot(2,330,(("A",2),("B",2)))
        write_snapshot(self.path,s)
        self.assertEqual(read_snapshot(self.path),s)
    def test_corruption_rejected(self):
        write_snapshot(self.path,self.snap)
        obj=json.loads(self.path.read_text());obj["payload"]["total"]=999
        self.path.write_text(json.dumps(obj))
        with self.assertRaises(ValueError): read_snapshot(self.path)
    def test_schema_mismatch(self):
        write_snapshot(self.path,self.snap,schema=2)
        with self.assertRaises(ValueError): read_snapshot(self.path)
    def test_operator_mismatch(self):
        write_snapshot(self.path,self.snap,operator="other")
        with self.assertRaises(ValueError): read_snapshot(self.path)
    def test_missing(self):
        with self.assertRaises(FileNotFoundError): read_snapshot(self.path)
    def test_malformed(self):
        self.path.write_text("{")
        with self.assertRaises(ValueError): read_snapshot(self.path)
    def test_replay(self):
        self.assertEqual(replay_suffix(self.snap,{"A":(0,[10,100]),"B":(0,[20,200])}),330)
    def test_replay_from_trimmed(self):
        self.assertEqual(replay_suffix(self.snap,{"A":(1,[100]),"B":(1,[200])}),330)
    def test_replay_expired(self):
        with self.assertRaises(ValueError):
            replay_suffix(self.snap,{"A":(2,[100]),"B":(1,[200])})
    def test_missing_channel(self):
        with self.assertRaises(ValueError): replay_suffix(self.snap,{"A":(1,[100])})
    def test_position_beyond_log(self):
        with self.assertRaises(ValueError):
            replay_suffix(self.snap,{"A":(0,[]),"B":(0,[20,200])})

class LedgerTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path=Path(self.tmp.name)/"db.sqlite"
        self.ledger=TransactionalLedger(self.path)
    def test_accept(self):
        self.assertEqual(self.ledger.apply("A",0,"e0",10),"accepted")
        self.assertEqual(self.ledger.inspect("A"),(1,1,10))
    def test_before_commit_rolls_back(self):
        with self.assertRaises(InjectedFailure):
            self.ledger.apply("A",0,"e0",10,fail="after_effect")
        self.assertEqual(TransactionalLedger(self.path).inspect("A"),(0,0,0))
        self.ledger.apply("A",0,"e0",10)
        self.assertEqual(self.ledger.inspect("A"),(1,1,10))
    def test_after_commit_replay(self):
        with self.assertRaises(InjectedFailure):
            self.ledger.apply("A",0,"e0",10,fail="after_commit")
        restarted=TransactionalLedger(self.path)
        self.assertEqual(restarted.inspect("A"),(1,1,10))
        self.assertEqual(restarted.apply("A",0,"e0",10),"replayed")
        self.assertEqual(restarted.inspect("A"),(1,1,10))
    def test_offset_gap(self):
        with self.assertRaises(ValueError): self.ledger.apply("A",1,"e1",20)
        self.assertEqual(self.ledger.inspect("A"),(0,0,0))
    def test_receipt_conflict(self):
        self.ledger.apply("A",0,"e0",10)
        with self.assertRaises(ValueError): self.ledger.apply("A",0,"e0",99)
        self.assertEqual(self.ledger.inspect("A"),(1,1,10))
    def test_duplicate_across_offsets(self):
        self.ledger.apply("A",0,"e0",10)
        self.assertEqual(self.ledger.apply("A",1,"e0",10),"duplicate_effect")
        self.assertEqual(self.ledger.inspect("A"),(2,1,10))
    def test_conflict_across_offsets(self):
        self.ledger.apply("A",0,"e0",10)
        with self.assertRaises(ValueError): self.ledger.apply("A",1,"e0",11)
        self.assertEqual(self.ledger.inspect("A"),(1,1,10))
    def test_independent_streams_shared_effect(self):
        self.ledger.apply("A",0,"e0",10)
        self.ledger.apply("B",0,"e0",10)
        self.assertEqual(self.ledger.inspect("A"),(1,1,10))
        self.assertEqual(self.ledger.inspect("B"),(1,1,10))
    def test_second_distinct_effect(self):
        self.ledger.apply("A",0,"e0",10)
        self.ledger.apply("A",1,"e1",20)
        self.assertEqual(self.ledger.inspect("A"),(2,2,30))
    def test_invalid_offset(self):
        with self.assertRaises(ValueError): self.ledger.apply("A",-1,"e0",10)
    def test_invalid_amount(self):
        with self.assertRaises(ValueError): self.ledger.apply("A",0,"e0",1.5)
    def test_unknown_failpoint(self):
        with self.assertRaises(ValueError): self.ledger.apply("A",0,"e0",1,fail="x")

if __name__=="__main__":
    unittest.main()
