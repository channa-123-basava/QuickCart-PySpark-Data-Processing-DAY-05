"""Dependency-free tests for immutable input verification."""
import hashlib
import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts.verify_team_inputs import verify


class ManifestTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name)
        self.raw = self.directory / "raw"
        self.raw.mkdir()
        self.file = self.raw / "orders.csv"
        self.file.write_bytes(b"order_id\r\nORD1\r\n")
        digest = hashlib.sha256
        self.manifest = self.directory / "manifest.json"
        self.manifest.write_text(json.dumps({"files": {"orders.csv": {
            "sha256": digest(self.file.read_bytes()).hexdigest(),
            "lf_sha256": digest(b"order_id\nORD1\n").hexdigest(),
            "data_rows": 1, "header": ["order_id"]
        }}}), encoding="utf-8")

    def test_exact_match(self):
        self.assertIn("orders.csv", verify(self.raw, self.manifest))

    def test_line_ending_conversion_only(self):
        self.file.write_bytes(b"order_id\nORD1\n")
        self.assertIn("orders.csv", verify(self.raw, self.manifest))

    def test_modified_payload(self):
        self.file.write_bytes(b"order_id\nORD2\n")
        with self.assertRaises(ValueError):
            verify(self.raw, self.manifest)

    def test_extra_csv(self):
        (self.raw / "other.csv").touch()
        with self.assertRaises(ValueError):
            verify(self.raw, self.manifest)

    def test_missing_csv(self):
        self.file.unlink()
        with self.assertRaises(ValueError):
            verify(self.raw, self.manifest)


if __name__ == "__main__":
    unittest.main(verbosity=2)
