import tempfile
import unittest
from pathlib import Path
from epoch_lab import EpochStore


class EpochTests(unittest.TestCase):
    def setUp(self):
        self.t = tempfile.TemporaryDirectory()
        self.addCleanup(self.t.cleanup)
        self.p = Path(self.t.name)/"epoch.db"
        self.s = EpochStore(self.p)

    def test_initial(self):
        self.assertEqual(self.s.state(),(0,0,0))
        self.assertEqual(self.s.visible(),[])

    def test_prepare_invisible(self):
        self.s.prepare(1,[(0,20)])
        self.assertEqual(self.s.state(),(0,0,0))
        self.assertEqual(self.s.visible(),[])

    def test_prepare_aborted(self):
        self.s.prepare(1,[(0,20)])
        self.assertEqual(EpochStore(self.p).recover(),(0,0,0))

    def test_retry_after_abort(self):
        self.s.prepare(1,[(0,20)])
        self.s.recover()
        self.s.prepare(1,[(0,20)])
        self.s.complete(1)
        self.s.publish(1)
        self.assertEqual(self.s.visible(),[(1,20)])

    def test_decision_durable(self):
        self.s.prepare(1,[(0,20)])
        self.s.complete(1)
        self.assertEqual(EpochStore(self.p).state(),(1,1,20))
        self.assertEqual(self.s.visible(),[])

    def test_recover_committed(self):
        self.s.prepare(1,[(0,20)])
        self.s.complete(1)
        self.assertEqual(EpochStore(self.p).recover(),(1,1,20))
        self.assertEqual(self.s.visible(),[(1,20)])

    def test_recovery_idempotent(self):
        self.s.prepare(1,[(0,20)])
        self.s.complete(1)
        for _ in range(3):
            EpochStore(self.p).recover()
        self.assertEqual(self.s.visible(),[(1,20)])

    def test_publication_idempotent(self):
        self.s.prepare(1,[(0,20)])
        self.s.complete(1)
        self.s.publish(1)
        self.s.publish(1)
        self.assertEqual(self.s.visible(),[(1,20)])

    def test_two_epochs(self):
        for e, batch in [(1,[(0,20)]),(2,[(1,35)])]:
            self.s.prepare(e,batch)
            self.s.complete(e)
            self.s.publish(e)
        self.assertEqual(self.s.state(),(2,2,55))
        self.assertEqual(self.s.visible(),[(1,20),(2,55)])

    def test_later_abort_preserves_earlier(self):
        self.s.prepare(1,[(0,20)])
        self.s.complete(1)
        self.s.publish(1)
        self.s.prepare(2,[(1,35)])
        self.assertEqual(self.s.recover(),(1,1,20))
        self.assertEqual(self.s.visible(),[(1,20)])

    def test_unknown_decision(self):
        with self.assertRaises(ValueError):
            self.s.complete(1)

    def test_unknown_publish(self):
        with self.assertRaises(ValueError):
            self.s.publish(1)

    def test_publish_pending_rejected(self):
        self.s.prepare(1,[(0,20)])
        with self.assertRaises(ValueError):
            self.s.publish(1)

    def test_pending_blocks_prepare(self):
        self.s.prepare(1,[(0,20)])
        with self.assertRaises(ValueError):
            self.s.prepare(2,[(1,35)])

    def test_unpublished_blocks_prepare(self):
        self.s.prepare(1,[(0,20)])
        self.s.complete(1)
        with self.assertRaises(ValueError):
            self.s.prepare(2,[(1,35)])

    def test_duplicate_epoch_rejected(self):
        self.s.prepare(1,[(0,20)])
        self.s.complete(1)
        self.s.publish(1)
        with self.assertRaises(ValueError):
            self.s.prepare(1,[(1,35)])

    def test_sparse_source_rejected(self):
        with self.assertRaises(ValueError):
            self.s.prepare(1,[(1,20)])
        self.assertEqual(self.s.state(),(0,0,0))

    def test_partial_batch_rejected(self):
        with self.assertRaises(ValueError):
            self.s.prepare(1,[(0,20),(2,35)])
        self.s.prepare(1,[(0,20)])
        self.s.complete(1)
        self.assertEqual(self.s.state(),(1,1,20))

    def test_empty_batch(self):
        self.s.prepare(1,[])
        self.s.complete(1)
        self.s.publish(1)
        self.assertEqual(self.s.state(),(1,0,0))

    def test_invalid_amount(self):
        with self.assertRaises(ValueError):
            self.s.prepare(1,[(0,2.5)])

    def test_epoch_zero_not_publishable(self):
        with self.assertRaises(ValueError):
            self.s.publish(0)

    def test_epoch_zero_not_completable(self):
        with self.assertRaises(ValueError):
            self.s.complete(0)

    def test_repeated_decision(self):
        self.s.prepare(1,[(0,20)])
        self.s.complete(1)
        self.s.complete(1)
        self.assertEqual(self.s.state(),(1,1,20))

    def test_old_decision_replay(self):
        self.s.prepare(1,[(0,20)])
        self.s.complete(1)
        self.s.publish(1)
        self.s.prepare(2,[(1,35)])
        self.s.complete(1)
        self.assertEqual(self.s.recover(),(1,1,20))
