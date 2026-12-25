#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
if [[ -z "${JAVA_HOME:-}" ]]; then
  echo "JAVA_HOME is required. Set it to a Java 17 installation." >&2
  exit 1
fi
python scripts/profile_data.py --raw-dir data/raw --report-path reports/source_profile.csv --master 'local[*]'
python scripts/run_member2.py --raw-dir data/raw --cleaned-root data/cleaned --rejected-root data/rejected --reports-dir reports --master 'local[*]'
python -m pytest tests/test_quality.py tests/test_cleaning.py -q
python scripts/run_member3.py --raw-dir data/raw --cleaned-root data/cleaned --rejected-root data/rejected --data-root data --reports-dir reports --master 'local[*]'
python -m pytest tests/test_integration.py -q
