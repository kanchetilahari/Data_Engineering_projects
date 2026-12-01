# Data Quality Rules

This document describes the data-quality (DQ) rules applied in the Manufacturing Production & Quality Analytics pipeline, how each issue is treated, and where it is enforced.

> **Principle:** Raw manufacturing data is preserved in the Bronze layer. Data issues are identified, standardized, flagged, or rejected according to documented rules. Gold tables contain aggregated data for trusted manufacturing analytics.

## 1. Known Issues in the Source Data

The project uses four CSV files:

- `machines.csv`
- `production.csv`
- `quality_inspections.csv`
- `machine_downtime.csv`

These datasets may contain the following data-quality issues.

| # | Issue | Example |
|---|---|---|
| 1 | Leading/trailing whitespace | `" Machine 01 "` instead of `"Machine 01"` |
| 2 | Inconsistent text formatting | Mixed uppercase and lowercase factory names |
| 3 | Missing identifiers | Null or blank machine_id |
| 4 | Duplicate records | Repeated production_id |
| 5 | Invalid dates | Incorrect installation or production dates |
| 6 | Invalid timestamps | Incorrect production start or end time |
| 7 | Negative production quantities | units_produced less than zero |
| 8 | Invalid production duration | production_end earlier than production_start |
| 9 | Invalid quality quantities | defective_units greater than inspected_units |
| 10 | Quality quantity mismatch | inspected_units not equal to good_units + defective_units |
| 11 | Invalid downtime duration | Negative downtime_minutes |
| 12 | Invalid maintenance values | Unrecognized Boolean values |

## 2. Rules by Layer

### Bronze: Preserve Raw Data

The Bronze layer stores the original source records without business-level cleaning.

| Rule ID | Rule | Treatment |
|---|---|---|
| BRZ-01 | Preserve original source values | No business-level modifications |
| BRZ-02 | Ingest all four source CSV files | Load raw records |
| BRZ-03 | Maintain source record counts | Validate against source |
| BRZ-04 | Add ingestion_timestamp | Capture ingestion time |
| BRZ-05 | Add source_file_name | Maintain source traceability |
| BRZ-06 | Preserve original data for auditing | Retain raw records |
| BRZ-07 | Keep source columns as strings | Avoid premature type conversion |

### Silver: Clean, Standardize and Validate

The Silver layer applies data-cleaning and validation rules to all four datasets.

#### A. Machines Validation

| Rule ID | Dimension | Rule | Treatment |
|---|---|---|---|
| MAC-01 | Completeness | machine_id must not be empty | Reject |
| MAC-02 | Completeness | machine_name must not be empty | Reject |
| MAC-03 | Completeness | factory_id must not be empty | Reject |
| MAC-04 | Validity | installation_date must be valid | Reject |
| MAC-05 | Business validity | ideal_units_per_hour must be non-negative | Reject |
| MAC-06 | Uniqueness | machine_id must be unique | Reject duplicates |
| MAC-07 | Standardization | Trim machine and factory text fields | Fix |
| MAC-08 | Standardization | Standardize machine_name and factory_name | Fix |

#### B. Production Validation

| Rule ID | Dimension | Rule | Treatment |
|---|---|---|---|
| PRD-01 | Completeness | production_id must not be empty | Reject |
| PRD-02 | Completeness | machine_id must not be empty | Reject |
| PRD-03 | Validity | production_date must be valid | Reject |
| PRD-04 | Business validity | units_produced must be non-negative | Reject |
| PRD-05 | Business validity | ideal_units must be non-negative | Reject |
| PRD-06 | Business validity | planned_minutes must be non-negative | Reject |
| PRD-07 | Business validity | run_minutes must be non-negative | Reject |
| PRD-08 | Business validity | downtime_minutes must be non-negative | Reject |
| PRD-09 | Timestamp validation | Production timestamps must be valid | Reject |
| PRD-10 | Duration validation | production_end must be later than production_start | Reject |
| PRD-11 | Uniqueness | production_id must be unique | Reject duplicates |
| PRD-12 | Standardization | Trim and standardize product and shift fields | Fix |

#### C. Quality Inspection Validation

| Rule ID | Dimension | Rule | Treatment |
|---|---|---|---|
| QLT-01 | Completeness | inspection_id must not be empty | Reject |
| QLT-02 | Completeness | production_id must not be empty | Reject |
| QLT-03 | Validity | inspection_date must be valid | Reject |
| QLT-04 | Business validity | inspected_units must be greater than zero | Reject |
| QLT-05 | Business validity | defective_units must be non-negative | Reject |
| QLT-06 | Business validity | good_units must be non-negative | Reject |
| QLT-07 | Business validity | defective_units must not exceed inspected_units | Reject |
| QLT-08 | Reconciliation | inspected_units must equal defective_units + good_units | Reject |
| QLT-09 | Uniqueness | inspection_id must be unique | Reject duplicates |
| QLT-10 | Standardization | Trim and standardize defect_type | Fix |

#### D. Machine Downtime Validation

| Rule ID | Dimension | Rule | Treatment |
|---|---|---|---|
| DWT-01 | Completeness | downtime_id must not be empty | Reject |
| DWT-02 | Completeness | machine_id must not be empty | Reject |
| DWT-03 | Timestamp validation | downtime_start and downtime_end must be valid | Reject |
| DWT-04 | Duration validation | downtime_end must be later than downtime_start | Reject |
| DWT-05 | Business validity | downtime_minutes must be non-negative | Reject |
| DWT-06 | Boolean validation | maintenance_required must contain a recognized value | Reject |
| DWT-07 | Uniqueness | downtime_id must be unique | Reject duplicates |
| DWT-08 | Standardization | Trim and standardize downtime_reason | Fix |

### Gold: Business-Ready Data

The Gold layer contains aggregated tables used for manufacturing reporting and dashboard development.

| Rule ID | Rule | Treatment |
|---|---|---|
| GLD-01 | Daily production summaries use valid production records | Aggregate |
| GLD-02 | Machine performance uses validated production and machine data | Aggregate |
| GLD-03 | Quality analysis uses valid inspection records | Aggregate |
| GLD-04 | Downtime analysis uses valid downtime records | Aggregate |
| GLD-05 | Output vs ideal percentage handles zero denominators | Validate |
| GLD-06 | Defect rate percentage handles zero denominators | Validate |
| GLD-07 | Gold production totals are reconciled against Silver | Reconcile |
| GLD-08 | Gold quality totals are reconciled against Silver | Reconcile |
| GLD-09 | Gold downtime totals are reconciled against Silver | Reconcile |

## 3. Flag vs. Reject

| | **Flag** | **Reject / Exclude** |
|---|---|---|
| Meaning | Record is retained but marked for investigation | Record is separated from the valid dataset |
| Use when | A value requires further investigation | A record violates a defined validation rule |
| Example | An unmatched machine relationship | Negative production quantity |
| Visible in | Validation or monitoring results | Silver rejected tables |
| Reversible | Yes | Yes, because Bronze data is preserved |

**Project decision:** The current Silver implementation uses a strict validation approach. Records that fail one or more validation rules receive `record_status = 'REJECTED'` and a `validation_reason`. Valid records are stored separately.

## 4. Data Quality Validation Columns

The Silver validated staging tables maintain the following quality information.

| Column | Type | Description |
|---|---|---|
| validation_reason | String | Stores all failed validation reasons |
| record_status | String | Identifies VALID or REJECTED records |
| duplicate_count | Integer | Counts records sharing the same business key |
| rejected_timestamp | Timestamp | Records when a rejected record was processed |

The following validation conditions are also evaluated:

| Check | Description |
|---|---|
| Missing identifiers | Identifies missing machine, production, inspection, or downtime IDs |
| Invalid dates | Identifies incorrect date values |
| Invalid timestamps | Identifies incorrect timestamps |
| Negative quantities | Identifies invalid production and downtime quantities |
| Duplicate records | Identifies repeated business keys |
| Quality mismatch | Checks inspected, defective, and good units |
| Invalid maintenance flag | Identifies unrecognized Boolean values |

## 5. Pipeline Expectations

The Silver layer performs validation before records are used for Gold reporting.

Example SQL checks:

### Check missing machine identifiers

```sql
SELECT *
FROM manufacturing.default.silver_machines_rejected
WHERE validation_reason LIKE '%MISSING_MACHINE_ID%';
```

### Check invalid production quantities

```sql
SELECT *
FROM manufacturing.default.silver_production_rejected
WHERE validation_reason LIKE '%INVALID_UNITS_PRODUCED%';
```

### Check invalid quality quantities

```sql
SELECT *
FROM manufacturing.default.silver_quality_inspections_rejected
WHERE validation_reason LIKE '%QUALITY_UNITS_MISMATCH%';
```

### Check invalid downtime records

```sql
SELECT *
FROM manufacturing.default.silver_machine_downtime_rejected
WHERE validation_reason LIKE '%INVALID_DOWNTIME_MINUTES%';
```

*Note: These queries assume the table names and validation columns match the implemented pipeline.*

## 6. Investigating Rejected Records

When an invalid manufacturing record is identified:

1. Identify the affected record in the Silver rejected table.
2. Check its `validation_reason`.
3. Compare the record with the original Bronze data.
4. Investigate the machine, production, inspection, or downtime information.
5. Determine whether the issue is missing data, invalid data, or a duplicate.
6. Apply the appropriate cleaning or validation rule.
7. Rerun the pipeline and verify the results.
8. Confirm that Gold analytics are not affected by rejected records.

## 7. Data Quality Issue Summary

The following table can be completed after running the pipeline validation queries.

| Dataset | Quality Issue | Count | Treatment |
|---|---|---:|---|
| Machines | Missing identifiers | TODO | Rejected |
| Machines | Duplicate machine IDs | TODO | Rejected |
| Machines | Invalid installation dates | TODO | Rejected |
| Production | Missing production IDs | TODO | Rejected |
| Production | Duplicate production IDs | TODO | Rejected |
| Production | Invalid production quantities | TODO | Rejected |
| Quality Inspections | Invalid quality quantities | TODO | Rejected |
| Quality Inspections | Duplicate inspection IDs | TODO | Rejected |
| Machine Downtime | Invalid downtime duration | TODO | Rejected |
| Machine Downtime | Invalid maintenance values | TODO | Rejected |
| All datasets | Valid records | TODO | Retained |
| All datasets | Rejected records | TODO | Separated |

*Note: Actual counts must be obtained from the Databricks pipeline output. No record counts are assumed.*

## 8. Assumptions and Decisions

- Bronze data is preserved without business-level cleaning.
- All four CSV files are ingested using Auto Loader.
- Source columns are initially stored as strings.
- Text standardization is performed in Silver.
- Business identifiers are used for duplicate detection.
- All occurrences of duplicate business keys are rejected by the current implementation.
- Invalid dates and timestamps are rejected.
- Negative production and downtime values are rejected.
- Quality quantity mismatches are rejected.
- Unrecognized maintenance Boolean values are rejected.
- Rejected records are maintained separately for investigation.
- Gold tables are generated using valid Silver records.
- Actual data-quality counts must be verified against pipeline output.

## 9. Conclusion

Data-quality rules help maintain accurate and consistent manufacturing information.

The Bronze layer preserves the original source data, the Silver layer cleans and validates machine, production, quality inspection, and downtime records, and the Gold layer provides business-ready manufacturing analytics.

These rules improve data reliability, support production monitoring, help identify quality issues, and provide trustworthy information for Databricks AI/BI Dashboard reporting.
