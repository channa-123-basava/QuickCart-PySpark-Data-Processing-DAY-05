# QuickCart Day 05 - Testing and Validation Report

Contributor: Nimmanapalli Ukesh Reddy

| Test | Result | Status |
|---|---|---|
| Source input integrity | 5 SHA-256 checks | PASS |
| Record reconciliation | 100250 = 99154 + 1096 | PASS |
| Integration count | 99154 records | PASS |
| Parquet read-back | Schema, count and revenue matched | PASS |
| Monthly partitions | 12 | PASS |
| Spark SQL and DataFrame validation | 10 of 10 matched | PASS |
| Performance optimization | 29.73 percent first-run reduction | PASS |
| First batch | 49583 records | PASS |
| Second batch | 49571 records | PASS |
| Independent rerun | 99154 skipped, 0 new records | PASS |
| Checkpoint tests | 2 of 2 passed | PASS |
| Full pipeline execution | Successfully completed | PASS |

## Supporting Evidence

- [Final integration reports](../reports/final_integration/)
- [Execution evidence](screenshots/member5/)
- [Checkpoint tests](../tests/test_member5_checkpoint.py)
