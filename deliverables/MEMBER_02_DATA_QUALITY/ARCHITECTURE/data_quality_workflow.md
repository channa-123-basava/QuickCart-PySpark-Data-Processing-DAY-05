# Member 02 – Data Quality Architecture

```mermaid
flowchart TD
    A[Five Raw CSV Datasets] --> B[PySpark DataFrames]
    B --> C[Schema and Business Rule Validation]
    C --> D[Duplicate Detection]
    D --> E{Quality Validation}
    E -->|Valid| F[Cleaned Parquet Datasets]
    E -->|Invalid| G[Rejected Parquet Datasets]
    G --> H[Rejection Reason Summary]
    B --> I[A6 Advanced Quality Checks]
    I --> J[Data Quality Report]
    B --> K[T06 Safe Type Conversion]
    K --> L[Before and After Evidence]
    F --> M[Member 3 Integration]
    G --> N[Audit and Reconciliation]
```