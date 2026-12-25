# Member 1 → Member 2 handover

Use the existing five approved CSVs in `data/raw/`; do not replace them with the independent demo data. Reference checksums are in `reports/shared_input_manifest.json`. All files passed exact normalized SHA-256 and count checks.

- Source schema: schema_report.txt
- Nulls/numerics/dates/duplicate rows: source_profile.csv
- Missing and repeated business keys: business_key_profile.csv
- File integrity and structural check: source_file_integrity.csv
- Comparison of observed metrics with team baseline: validation_summary.csv

Orders have 250 exact duplicate rows and 19 missing order-line IDs. Unlike order_id, order_line_id represents the transaction-line grain. Multiple independent payment/delivery records for an order can be normal and must not be blindly deduplicated by order_id.

Member 2 should validate rows, quarantine invalid or conflicting records with a reason, and keep accepted/rejected counts for reconciliation. Member 1's role is profiling, not changing raw or cleaned team data. Any new source version requires a new manifest and downstream revalidation.
