"""Focused tests for reproducibility, source protection and safe date conversion."""
import csv
import sys
import tempfile
import unittest
from pathlib import Path

CODE = Path(__file__).resolve().parents[1] / "CODE"
sys.path.insert(0, str(CODE))
from generate_demo_data import generate, ROOT
from member1_ingestion import install_date_compatibility, F, create_spark_session, key_metrics

class GeneratorTests(unittest.TestCase):
    def test_reproducible_demo(self):
        with tempfile.TemporaryDirectory() as tmp:
            one, two = Path(tmp)/"one", Path(tmp)/"two"
            counts = generate(one, 20, 11)
            self.assertEqual(counts["orders.csv"], 21)
            generate(two, 20, 11)
            for path in one.glob("*.csv"):
                self.assertEqual(path.read_bytes(), (two/path.name).read_bytes())
            with (one/"orders.csv").open(newline="") as f:
                rows = list(csv.DictReader(f))
            self.assertEqual(rows[0], rows[-1])  # intentional duplicate
            self.assertEqual(rows[1]["quantity"], "bad_qty")
            self.assertEqual(rows[2]["order_date"], "not-a-date")
            with self.assertRaises(FileExistsError):
                generate(one, 20, 11)

    def test_protect_shared_raw(self):
        with self.assertRaises(ValueError):
            generate(ROOT/"data/raw", 20)

class SparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        install_date_compatibility()
        cls.spark = create_spark_session(app_name="Member1Tests", master="local[2]")
    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_safe_date(self):
        from src.quality import valid_date
        data = ["2024-02-29","2025-02-29","not-a-date","2024-2-9","",None]
        df = self.spark.sql("SELECT * FROM VALUES (0,'2024-02-29'),(1,'2025-02-29'),(2,'not-a-date'),(3,'2024-2-9'),(4,''),(5,NULL) AS t(n,value)")
        results = df.select("n",valid_date("value").alias("valid")).orderBy("n").collect()
        self.assertEqual([r.valid for r in results],[True,False,False,False,False,False])

    def test_duplicate_keys(self):
        df = self.spark.sql("SELECT * FROM VALUES ('A'),('A'),('B'),(''),(NULL) AS t(id)")
        metrics = key_metrics(df, "test", "id")
        self.assertEqual(metrics["missing_key_rows"], 2)
        self.assertEqual(metrics["distinct_nonblank_keys"], 2)
        self.assertEqual(metrics["repeated_key_groups"], 1)
        self.assertEqual(metrics["extra_rows_on_repeated_keys"], 1)

if __name__ == "__main__":
    unittest.main(verbosity=2)
