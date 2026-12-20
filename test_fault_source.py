import tempfile
import unittest
from pathlib import Path
from fault_source import run_crash_case,LogRecord,SparseLog

class CrashTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path=Path(self.tmp.name)/"case.db"
    def test_kill_before_commit(self):
        self.assertEqual(run_crash_case(self.path,"before_commit"),
                         (-9,(0,0,0),"accepted",(1,1,10)))
    def test_kill_after_commit(self):
        self.assertEqual(run_crash_case(self.path,"after_commit"),
                         (-9,(1,1,10),"replayed",(1,1,10)))
    def test_fresh_path_required(self):
        self.path.touch()
        with self.assertRaises(ValueError): run_crash_case(self.path,"before_commit")
    def test_unknown_phase(self):
        with self.assertRaises(ValueError): run_crash_case(self.path,"bad")

class SparseTests(unittest.TestCase):
    def setUp(self):
        self.log=SparseLog(3,13,[LogRecord(3,"north",10),
          LogRecord(5,"north",999,"aborted"),LogRecord(6,"north",0,"control"),
          LogRecord(7,"north",20,"committed"),LogRecord(9,"north",40,"open"),
          LogRecord(11,"north",50)])
    def test_committed(self):
        records,p=self.log.poll(3,10)
        self.assertEqual([r.offset for r in records],[3,7])
        self.assertEqual(p,9)
    def test_uncommitted(self):
        records,p=self.log.poll(3,10,"uncommitted")
        self.assertEqual([r.offset for r in records],[3,5,7,9,11])
        self.assertEqual(p,13)
    def test_stable_end(self):
        self.assertEqual(self.log.stable_end,9)
        self.assertEqual(self.log.poll(9,10),((),9))
    def test_position_after_stable(self):
        self.assertEqual(self.log.poll(11,10),((),11))
    def test_gap_seek(self):
        records,p=self.log.poll(4,10)
        self.assertEqual([r.offset for r in records],[7])
        self.assertEqual(p,9)
    def test_limit_preserves_next(self):
        records,p=self.log.poll(3,1)
        self.assertEqual(([r.offset for r in records],p),([3],4))
        records,p=self.log.poll(p,1)
        self.assertEqual(([r.offset for r in records],p),([7],8))
        self.assertEqual(self.log.poll(p,1),((),9))
    def test_beginning_unavailable(self):
        with self.assertRaises(ValueError): self.log.poll(2,10)
    def test_beyond_end(self):
        with self.assertRaises(ValueError): self.log.poll(14,10)
    def test_end(self):
        self.assertEqual(self.log.poll(13,10,"uncommitted"),((),13))
    def test_visibility_no_open(self):
        log=SparseLog(0,5,[LogRecord(0,"a",1,"aborted"),LogRecord(3,"a",3)])
        batch,p=log.poll(0,10)
        self.assertEqual(([r.offset for r in batch],p),([3],5))
    def test_uncommitted_control_not_data(self):
        log=SparseLog(0,2,[LogRecord(0,"a",0,"control")])
        self.assertEqual(log.poll(0,1,"uncommitted"),((),2))
    def test_empty_log(self):
        self.assertEqual(SparseLog(5,5,[]).poll(5,1),((),5))
    def test_duplicate_offsets(self):
        with self.assertRaises(ValueError): SparseLog(0,2,[LogRecord(1,"a",1),LogRecord(1,"b",2)])
    def test_bad_rec_offset(self):
        with self.assertRaises(ValueError): SparseLog(0,2,[LogRecord(2,"a",1)])
    def test_bad_range(self):
        with self.assertRaises(ValueError): SparseLog(3,2,[])
    def test_bad_class(self):
        with self.assertRaises(ValueError): SparseLog(0,2,[LogRecord(1,"a",1,"bad")])
    def test_bad_isolation(self):
        with self.assertRaises(ValueError): self.log.poll(3,1,"bad")
    def test_bad_limit(self):
        with self.assertRaises(ValueError): self.log.poll(3,0)
    def test_first_open_blocks_later_commits(self):
        log=SparseLog(0,5,[LogRecord(1,"a",1,"open"),LogRecord(4,"a",4,"committed")])
        self.assertEqual(log.poll(0,10),((),1))
    def test_no_records_after_compaction(self):
        self.assertEqual(SparseLog(0,5,[]).poll(0,10),((),5))

if __name__=="__main__":
    unittest.main()
