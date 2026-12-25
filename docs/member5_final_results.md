# QuickCart Day 05 — Final integration results

Contributor: Nimmanapalli Ukesh Reddy (Member 5)
Date: 25 December 2026

Both end-to-end executions of the integrated five-stage pipeline completed successfully on Spark 4.2.1 in Linux Docker. The following values are from the contributor's supplied CMD output, not estimated results.

| Metric | First run | Independent rerun |
|---|---:|---:|
| Raw order lines | 100250 | 100250 |
| Accepted order lines | 99154 | 99154 |
| Rejected order lines | 1096 | 1096 |
| Unique integrated order lines | 99154 | 99154 |
| Net sales (INR) | 4643579119.07 | 4643579119.07 |
| Month partitions, each validated dataset | 12 | 12 |
| DataFrame / SQL comparisons passed | 10 | 10 |
| Batch 1 new lines | 49583 | 0 |
| Batch 2 new lines | 49571 | 0 |
| Existing batch lines skipped | 0 | 99154 |
| Replay adds | 0 | 0 |
| Baseline median seconds | 0.3239 | 0.3693 |
| Broadcast median seconds | 0.2276 | 0.3494 |
| Median runtime reduction | 29.73% | 5.39% |
| Input SHA-256 verification | PASS | PASS |

Checkpoint watermark: 2025-12-31. The second invocation used the same output directory and checkpoint.
The performance advantage is workload- and environment-dependent; both benchmark outputs matched.

## Evidence
The PNGs labelled as rendered execution evidence are visualizations of supplied real CMD text, not original desktop captures. The copied pipeline log and CSVs in reports/final_integration provide machine-produced evidence. The latest CSVs reflect the second execution; the first run values in this document are supported by the contributor's supplied transcript.

See [final integration workflow](final_integration.md).
