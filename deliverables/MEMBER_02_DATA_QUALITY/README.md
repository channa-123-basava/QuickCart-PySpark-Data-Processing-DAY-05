# QuickCart – Day 05 PySpark Hackathon

## Member 02 – Data Cleaning and Quality Validation

**Contributor:** Charan  
**Branch:** day05/charan  
**Technology:** Python, PySpark, Spark SQL, Pytest, Parquet

## Assigned Responsibilities

- Mission 2 – Data Cleaning and Quality Validation
- A6 – Advanced Data Quality Rules
- T06 – Troubleshooting Numeric and Date Conversion Failures

## Implementation

- Mandatory field and business key validation.
- Null and malformed value detection.
- Duplicate and conflicting record handling.
- Numeric range and date validation.
- Unexpected category detection.
- Separation of accepted and rejected records.
- Rejection reason generation.
- Advanced cross-record quality checks.
- Raw source integrity verification using SHA-256.
- Windows-compatible diagnostic CSV report generation.

## T06 Results

| Dataset | Malformed Values Before | After Cleaning |
|---|---:|---:|
| Orders | 194 | 0 |
| Customers | 15 | 0 |
| Products | 0 | 0 |
| Payments | 60 | 0 |
| Deliveries | 25 | 0 |
| Total | 294 | 0 |

All 294 malformed field occurrences were quarantined successfully. All 10 conversion validation checks passed.

## Testing Results

- Existing unit tests: 7/7 passed.
- T06 field validations: 10/10 passed.
- Remaining conversion failures in accepted datasets: 0.

## Design Decisions

- Original raw values are preserved for auditing.
- Exact duplicate records are handled deterministically according to the cleaning policy.
- Conflicting duplicate business keys are quarantined.
- Accepted datasets retain the existing schema for downstream integration compatibility.
- Numeric and date conversions use safe conversion functions.
- Missing and unmatched related records are preserved for downstream reconciliation.
- Small diagnostic reports use Python CSV writing to avoid Windows Hadoop filesystem issues.

## Deliverables

- CODE: Cleaning, validation and troubleshooting implementations.
- REPORTS: Data quality reports and execution logs.
- OUTPUTS: Accepted and rejected datasets and T06 evidence.
- TESTS: Unit test source files.
- ARCHITECTURE: Data quality processing workflow.
- SCREENSHOTS: Execution and validation evidence.

## Execution Commands

```bash
python -m pytest tests/test_cleaning.py tests/test_quality.py -v
python scripts/troubleshooting_t06.py
python scripts/run_member2.py --master "local[2]"

```

## Final Pipeline Execution Results

| Dataset | Input Records | Accepted Records | Rejected Records |
|---|---:|---:|---:|
| Orders | 100,250 | 99,154 | 1,096 |
| Customers | 15,000 | 14,964 | 36 |
| Products | 1,500 | 1,500 | 0 |
| Payments | 58,568 | 58,508 | 60 |
| Deliveries | 58,081 | 58,036 | 45 |
| **Total** | **233,399** | **232,162** | **1,237** |

### Final Validation

- Acceptance rate: 99.47%.
- Rejection rate: 0.53%.
- Record reconciliation: PASSED.
- Raw SHA-256 integrity verification: PASSED.
- Unit tests: 7/7 PASSED.
- T06 field validations: 10/10 PASSED.
- Malformed field occurrences quarantined: 294.
- Remaining tested malformed field values in accepted datasets: 0.
- Cleaned datasets generated: 5.
- Rejected datasets generated: 5.
- Parquet files generated: 12.

### Technical Challenges and Solutions

**Windows Hadoop filesystem issue:** Parquet writing initially failed because HADOOP_HOME and winutils.exe were unavailable. The issue was resolved by reusing the existing Windows-compatible create_spark() function from src/common.py and the team's pure-Java filesystem shim.

**CSV report generation:** Python's built-in CSV writer was used for small diagnostic reports to avoid Hadoop filesystem dependencies.

**Downstream compatibility:** The accepted dataset schema was preserved because the integration module already performs safe numeric and date conversions.

### Final Status

Mission 2, A6 report generation and T06 troubleshooting were executed successfully. All input records are accounted for, and the original source datasets remain unchanged.

## Conclusion

The implementation identifies and quarantines invalid source values while preserving valid records for downstream integration and analytics. T06 validation confirms that no tested conversion-induced malformed values remain in the accepted datasets.