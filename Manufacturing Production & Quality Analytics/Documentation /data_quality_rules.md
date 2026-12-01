## Data Quality Rules

Data quality is maintained across all three layers of the Medallion Architecture.

### Bronze Layer
- Preserve raw manufacturing production and quality data.
- Capture ingestion timestamps and source file information.
- Identify duplicate and malformed records.
- Maintain raw data for traceability and auditing.

### Silver Layer
- Remove leading and trailing whitespace.
- Standardize text columns and categorical values.
- Validate production IDs, machine IDs, product IDs, and production dates.
- Identify duplicate production records.
- Validate production and defect quantities.
- Ensure defect quantity does not exceed production quantity.
- Validate shift names and quality status values.
- Identify negative downtime and invalid operational measurements.
- Flag missing and invalid records.

### Gold Layer
- Calculate accurate production and defect totals.
- Calculate rejection and defect rates.
- Validate machine efficiency and utilization metrics.
- Reconcile daily production totals with Silver data.
- Generate trusted business-ready analytical tables.

### Data Quality Approach
- Bronze preserves the original source data.
- Silver performs cleaning, validation, and data quality checks.
- Gold contains trusted, aggregated data for reporting and business insights.
- Invalid records are flagged or quarantined instead of silently deleted.
- Data quality metrics are used to monitor pipeline reliability.
