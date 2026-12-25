# QuickCart PySpark Data Engineering Project

QuickCart is a Windows-compatible PySpark workflow for cleaning, validating,
integrating, and reconciling five e-commerce CSV datasets.

## Data files

- `data/raw/orders.csv`: order-line facts
- `data/raw/customers.csv`: customer master
- `data/raw/products.csv`: product master
- `data/raw/payments.csv`: payment events
- `data/raw/deliveries.csv`: delivery events

The raw files are read-only inputs.

## Project structure

- `src/`: Spark session, quality, cleaning, integration, reconciliation
- `scripts/`: profiling and Member 2/3 execution entry points
- `data/cleaned/`: accepted Parquet datasets
- `data/rejected/`: rejected Parquet datasets
- `data/integrated/`: integrated order-line Parquet output
- `data/exceptions/`: unmatched and missing-record exceptions
- `reports/`: profiling, quality, integration, and reconciliation CSV reports
- `tests/`: focused PySpark pytest tests
- `docs/`: Member 2 and Member 3 documentation

## Environment

- Python 3.10–3.14
- Java 17
- PySpark 3.5–4.x
- pytest

Install dependencies:

```powershell
python -m pip install -r requirements.txt
```

Set `JAVA_HOME` to a Java 17 installation before running Spark. On Windows,
Spark local writes may also require `HADOOP_HOME` and Hadoop's `winutils.exe`
and `hadoop.dll`.

## Execute

From the project root:

```powershell
python scripts\profile_data.py --raw-dir data\raw --report-path reports\source_profile.csv
python scripts\run_member2.py --raw-dir data\raw --cleaned-root data\cleaned --rejected-root data\rejected --reports-dir reports
python -m pytest tests\test_quality.py tests\test_cleaning.py -q
python scripts\run_member3.py --raw-dir data\raw --cleaned-root data\cleaned --rejected-root data\rejected --data-root data --reports-dir reports
python -m pytest tests\test_integration.py -q
```

`run_all.bat` and `run_all.sh` execute the same sequence and stop on failure.

## Member 2

Member 2 validates each source dataset, generates rejection reasons, and
separates accepted and rejected records. Orders use `order_line_id` as the
business key. Exact duplicate rows keep the first occurrence and reject later
copies. Conflicting records with the same key are rejected for investigation.
Null or empty keys are rejected.

## Member 3

Member 3 joins clean orders to customers and products with left joins.
Payments and deliveries are grouped by `order_id` before joining to prevent
row multiplication. The integration summary demonstrates the problematic
unaggregated joins and the corrected aggregated approach.

## Reconciliation

The reconciliation report verifies:

- source rows = accepted rows + rejected rows
- integrated order lines = clean order lines
- customer/product joins preserve order-line grain
- net sales is unchanged after integration

## Outputs

- `reports/source_profile.csv`
- `reports/data_quality_report.csv`
- `reports/rejection_summary.csv`
- `reports/integration_summary.csv`
- `reports/reconciliation_report.csv`
- `data/cleaned/`
- `data/rejected/`
- `data/integrated/integrated_orders/`
- `data/exceptions/`
