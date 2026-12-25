# Member 2 – Data Cleaning and Data Quality

## Responsibility

Member 2 reads the five original CSV files, validates every record, separates
accepted and rejected records, and creates reproducible quality reports.

## Business keys

- Orders: `order_line_id`
- Customers: `customer_id`
- Products: `product_id`
- Payments: `payment_id`
- Deliveries: `delivery_id`

Payment and delivery events are never deduplicated by `order_id`, because one
order can legitimately contain multiple events.

## Duplicate policy

1. Null or empty business keys are rejected.
2. Exact duplicate rows are identified using every original column. The first
   occurrence is accepted and later identical occurrences are rejected.
3. If the same business key has conflicting records, every record with that key
   is rejected for investigation.
4. Every original input row is counted exactly once as accepted or rejected.

## Validation

The quality module validates required keys, numeric values, dates, categories,
email format, and delivery date ordering. All malformed values are preserved
in rejected records; invalid values are never replaced with arbitrary data.

## A6 advanced checks

The quality report contains:

- Duplicate payment references, based on `payment_id`.
- Delivery dates earlier than dispatch dates.
- Transaction values above a configurable threshold.

The default high-transaction threshold is `500000`. It is an explicit
assumption for this project and can be changed with
`--high-transaction-threshold`.

## Outputs

- Clean Parquet datasets: `data/cleaned/`
- Rejected Parquet datasets: `data/rejected/`
- Source profile: `reports/source_profile.csv`
- Quality report: `reports/data_quality_report.csv`
- Rejection summary: `reports/rejection_summary.csv`
