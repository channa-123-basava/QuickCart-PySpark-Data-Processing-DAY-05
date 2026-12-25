import sys
from pathlib import Path
import tempfile
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from src.member5_checkpoint import read_state,commit_state

class CheckpointTests(unittest.TestCase):
    def test_two_batches_and_restart(self):
        with tempfile.TemporaryDirectory() as temp:
            p=Path(temp)/"watermark.json"
            s=read_state(p,"2025-06-30")
            s=commit_state(p,s,"batch1",50,"2025-06-30")
            s=read_state(p,"2025-06-30")
            self.assertEqual(s["last_successful_order_date"],"2025-06-30")
            s=commit_state(p,s,"batch2",60,"2025-12-31")
            self.assertEqual(read_state(p,"2025-06-30"),s)
            self.assertEqual(s["last_successful_order_date"],"2025-12-31")
            with self.assertRaises(ValueError):commit_state(p,s,"batch2",60,"2025-12-31")
    def test_bad_cutoff_or_batch(self):
        with tempfile.TemporaryDirectory() as temp:
            p=Path(temp)/"watermark.json"
            s=read_state(p,"2025-06-30")
            with self.assertRaises(ValueError):commit_state(p,s,"batch2",20,"2025-07-01")
            s=commit_state(p,s,"batch1",10,"2025-06-30")
            with self.assertRaises(ValueError):read_state(p,"2025-07-01")
            with self.assertRaises(ValueError):commit_state(p,s,"batch2",10,"2025-06-29")

if __name__=="__main__":unittest.main(verbosity=2)
