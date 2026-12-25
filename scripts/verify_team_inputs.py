"""Verify the five approved shared input files, permitting only CRLF/LF conversion."""
from pathlib import Path
import argparse
import csv
import hashlib
import json

PROJECT_ROOT = Path(__file__).resolve().parents[1]

def verify(raw_dir, manifest=None):
    raw_dir = Path(raw_dir)
    manifest = Path(manifest) if manifest else PROJECT_ROOT / "reports" / "shared_input_manifest.json"
    expected = json.loads(manifest.read_text(encoding="utf-8"))["files"]
    present = {p.name for p in raw_dir.glob("*.csv")}
    if present != set(expected):
        raise ValueError(f"CSV names differ: missing={sorted(set(expected)-present)}, unexpected={sorted(present-set(expected))}")
    result = {}
    for name, entry in expected.items():
        path = raw_dir / name
        data = path.read_bytes()
        exact = hashlib.sha256(data).hexdigest()
        normalized = hashlib.sha256(data.replace(b"\r\n", b"\n")).hexdigest()
        with path.open(encoding="utf-8-sig", newline="") as stream:
            reader = csv.reader(stream)
            header = next(reader)
            rows = sum(1 for r in reader if r)
        if normalized != entry["lf_sha256"] or rows != entry["data_rows"] or header != entry["header"]:
            raise ValueError(f"Shared input differs: {name}; do not mix dataset versions")
        result[name] = exact
        print(f"INPUT PASS {name}: {rows:,} rows; " + ("exact SHA-256" if exact == entry["sha256"] else "SHA-256 matches after CRLF/LF normalization"))
    return result

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--raw-dir", default=str(PROJECT_ROOT / "data" / "raw"))
    args = parser.parse_args()
    verify(args.raw_dir)
