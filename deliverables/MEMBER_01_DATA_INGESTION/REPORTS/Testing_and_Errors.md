# Testing and troubleshooting evidence

## Observed Windows issues (from user's CMD)
| Issue | Observed cause | Resolution / status |
|---|---|---|
| java not recognized | Java not available on initial PATH | Installed Temurin 17, restarted CMD, verified java/javac. |
| Spark initialization path error | Path configuration issue; exact offending variable not independently isolated | Set JAVA_HOME to installed JDK and cleared SPARK_HOME. User's Spark range 1–5 succeeded; screenshot attached. |
| PySpark 4.0.1 lacks try_to_date | AttributeError in shared quality.py | Member 1 runner adds process-local try_to_timestamp(value, lit(format)).cast("date") when the API is absent; no shared source changes are required. |
| PySpark 4.1.0 failed import | Windows Python socketserver does not expose UnixStreamServer in observed environment | Restored PySpark 4.0.1; import verified. Do not repeat upgrade on this laptop. |
| Git diff pager | Commands accidentally pasted into less | Exit with q; use git --no-pager diff when inspecting. |
| Native Hadoop/winutils warnings | Windows native Hadoop helper not available | Member 1 generates small CSV reports via Python csv rather than Spark write. No claim that later-stage Windows Parquet writing has been verified. |

## Actually executed independent checks
- Reused unchanged shared inputs at main commit 688a6f7; all normalized SHA-256 digests matched.
- Ran Spark 4.0.1 with safe-date fallback on Linux using Java 21 and Python 3.12.16. See execution.log.
- 47/47 cross-validation and integrity checks passed: 45 checks across five sources, plus raw hash recheck and CSV widths.
- Four focused tests passed: deterministic demo and intentional defects, protected shared raw path, strict date parsing including leap day, and repeated/missing key metrics. See ../TESTS/test_results.txt.
- Actual demo generated 100,001 order rows (100,000 base + one duplicate); it was not substituted for approved data.
- Windows rerun of final runner remains to be captured by the student. Environment screenshot verifies the prior Windows Spark smoke test only. Spark runtime warnings in the Linux log did not prevent completion.
