# Daily project report — Member 1

## Problem and implementation
QuickCart receives inconsistent records from five e-commerce sources. Pandas processing was reported as slow and memory constrained. Member 1 supplies reliable raw ingestion and data-quality discovery before cleaning.

1. Acquire approved shared CSVs from the team repository; compare exact filename set, header, row count and SHA-256 (normalize only CRLF to LF).
2. Start SparkSession in local[2]. PySpark sends DataFrame operations to the JVM and Spark's optimizer executes them.
3. Read five CSVs using the team's explicit StringType raw schemas and header options. Strings preserve invalid date/numeric tokens. Data-type conversion occurs later.
4. Compute row count, exact duplicate excess, distinct key count, per-column null/empty counts, invalid numeric and date counts using shared rules. A structural scan independently checks CSV row widths. A malformed date is different from a malformed CSV row.
5. Calculate business-key metrics using groupBy and count; distinguish missing keys, repeated keys and excess duplicate rows.
6. Compare 9 profiling metrics across all 5 datasets with the team's baseline. Check raw hashes unchanged and malformed-width row count zero: 47 checks total.
7. Export only the small report rows through Python csv (standard quoting); no Spark/Hadoop output writer or shared report replacement is needed for this stage.

## Actual data and results
| Source | Rows | Columns | Exact duplicate excess | Key |
|---|---:|---:|---:|---|
| Orders | 100250 | 10 | 250 | order_line_id |
| Customers | 15000 | 6 | 0 | customer_id |
| Products | 1500 | 6 | 0 | product_id |
| Payments | 58568 | 6 | 0 | payment_id |
| Deliveries | 58081 | 6 | 0 | delivery_id |
| Total | 233399 | | 250 | |

Orders: 19 missing order-line IDs; 99,981 distinct nonblank order-line IDs; 250 repeated nonblank key groups; 250 extra rows under repeated keys; 15 missing order IDs; 100 missing customer IDs; 112 missing product IDs. Reported malformed/invalid values: 143 quantities, 133 unit prices, 55 discounts, 136 order dates, 15 customer registration dates, 27 payment amounts, 33 payment dates, 25 delivery dates. Counts can overlap; do not sum them as rejected row count. Reference distinct_key_count includes an empty placeholder bucket, so 99,982 is not the same as 99,981 nonblank keys.

## Design and scale
The canonical team generator was not present in the inspected main tree. Rather than invent its provenance or replace its datasets, a separate deterministic generator creates matching headers and representative malformed rows. Its actual 100,000-line generation run is recorded in demo_generation.log. Spark reads and aggregates the approved team inputs. Explicit raw types avoid inference drift; use DecimalType and date types in later cleaned schemas. At scale partition source files, use a cluster, monitor shuffles and collect only small aggregate outputs. No performance claim comparing Spark to Pandas was measured by Member 1.

## Handover
Member 2 consumes unchanged data/raw and quality findings; Member 3 joins cleaned outputs; Member 4 derives business metrics; Member 5 handles curated storage and repeatable pipeline. The approved raw files already reside in the team repository.
