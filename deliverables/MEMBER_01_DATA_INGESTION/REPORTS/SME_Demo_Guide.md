# SME preparation — Member 1

## Two-minute demo
1. Show data/raw and the shared manifest: five inputs, 100,250 order lines.
2. Show SparkSession setup; explain local[2], PySpark vs JVM and Py4J.
3. Run CODE/member1_ingestion.py. Explain read.schema(...).option("header","true").csv(...).
4. Show source_profile.csv, business_key_profile.csv and validation_summary.csv. Explain 233,399 source records and 47/47 passed; rows with different issues may overlap.
5. Show the four tests, execution log and why the safe date conversion is needed. Explain raw files remained unchanged.
6. Show handover to Member 2. Demonstrate the optional generator separately if requested.

## Likely evaluator questions
- **What is distributed ingestion?** Spark reads and parses source files into partitioned DataFrames and processes them in parallel; local[2] uses two local worker threads, not two machines.
- **Why not infer schema?** Inference can misclassify fields and lose malformed tokens. Explicit raw string types preserve input representation; validators then convert to typed values safely.
- **What is a business key?** A field defining the intended grain. order_line_id identifies a line; order_id may occur on multiple lines. Report null and repeated keys separately.
- **What is an exact duplicate?** Identical values across every raw column. Calculate total rows minus distinct full rows; this is not the same as number of repeated key groups.
- **Why hash inputs?** To verify all team members work on the same source version and verify no accidental modifications. Normalize only line endings to permit platform differences.
- **What is lazy evaluation?** Spark transformations construct a logical plan; an action such as count or collect executes it. Avoid collecting raw data.
- **How do you detect malformed dates?** Parse with try_to_timestamp and cast to date, then compare formatted date with the original. Invalid strings become null rather than stopping processing.
- **Why does the report use Python csv?** Only five aggregated rows plus compact checks are exported; avoids dependency on Windows native Hadoop writes. Large output should use distributed storage.
- **Did you clean the raw files?** No. Preserve them, report anomalies and hand them to Member 2 to clean.
- **How would you scale?** Partition input sources, run on a cluster, manage shuffles, use distributed storage, avoid driver-side processing of large datasets.
- **What is the difference between the generated demo and approved raw data?** The independent generator proves ingestion-ready test data can be regenerated from a fixed seed. It is not the original approved dataset and must not replace it.

## Local evidence still to record
Screenshot the final Windows run showing 47/47, the tests showing OK, and the output CSVs. Add these under SCREENSHOTS, record your segment of the team video, and explain the actual work in your own words. Do not describe the Linux run as having taken place on your laptop.
