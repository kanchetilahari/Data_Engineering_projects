# Data Reconciliation

This document explains the data reconciliation process applied in the Manufacturing Production & Quality Analytics pipeline. It describes how record counts, data consistency, and aggregation results are validated across the Bronze, Silver, and Gold layers.

> **Principle:** Every source record entering the pipeline should be accounted for. Data reconciliation helps identify missing records, duplicate records, rejected records, and differences between processing layers.

## 1. Introduction

Data reconciliation is the process of comparing data between different layers of a data pipeline to ensure that records are processed correctly.

In this project, reconciliation is performed across three layers of the Medallion Architecture:

- Bronze Layer – Raw manufacturing data.
- Silver Layer – Cleaned and validated manufacturing data.
- Gold Layer – Aggregated manufacturing data for analytics and reporting.

The reconciliation process covers all four source datasets:

- Machines
- Production
- Quality Inspections
- Machine Downtime

## 2. Source Data Overview

The project uses four CSV files.

| Description | Details |
|---|---|
| Dataset 1 | machines.csv |
| Dataset 2 | production.csv |
| Dataset 3 | quality_inspections.csv |
| Dataset 4 | machine_downtime.csv |
| Source Format | CSV |
| Total Source Files | 4 |
| Processing Platform | Azure Databricks |
| Storage Format | Delta Lake |
| Architecture | Medallion Architecture |

*Note: Actual source record counts should be obtained by profiling the four CSV files.*

## 3. Reconciliation Across Layers

### 3.1 Bronze Layer Reconciliation

The Bronze layer stores the original manufacturing records.

**Validation checks:**

- Verify that all four CSV files are loaded.
- Compare source CSV record counts with Bronze table counts.
- Check whether any records are missing during ingestion.
- Confirm that original source values are preserved.
- Verify ingestion_timestamp and source_file_name.

**Bronze tables:**

- `bronze_machines`
- `bronze_production`
- `bronze_quality_inspections`
- `bronze_machine_downtime`

### 3.2 Silver Layer Reconciliation

The Silver layer cleans and validates the Bronze records.

**Validation checks:**

- Verify valid machine records.
- Verify valid production records.
- Verify valid quality inspection records.
- Verify valid downtime records.
- Check rejected records.
- Check duplicate business keys.
- Validate missing and invalid values.
- Compare Bronze and Silver record counts.

**Silver valid tables:**

- `silver_machines`
- `silver_production`
- `silver_quality_inspections`
- `silver_machine_downtime`

**Silver rejected tables:**

- `silver_machines_rejected`
- `silver_production_rejected`
- `silver_quality_inspections_rejected`
- `silver_machine_downtime_rejected`

### 3.3 Gold Layer Reconciliation

The Gold layer contains summarized manufacturing data for business analysis.

**Validation checks:**

- Verify daily production totals.
- Compare machine-level production totals.
- Validate defective and good unit totals.
- Check defect rate calculations.
- Compare machine downtime totals.
- Validate Gold aggregation results against Silver data.

**Gold tables:**

- `gold_daily_production`
- `gold_machine_performance`
- `gold_quality_analysis`
- `gold_downtime_analysis`

## 4. Record Count Reconciliation

The following tables show how records are compared across the three layers.

| Layer | Table | Record Count |
|---|---|---:|
| Bronze | bronze_machines | Actual count |
| Bronze | bronze_production | Actual count |
| Bronze | bronze_quality_inspections | Actual count |
| Bronze | bronze_machine_downtime | Actual count |
| Silver | silver_machines | Actual count |
| Silver | silver_production | Actual count |
| Silver | silver_quality_inspections | Actual count |
| Silver | silver_machine_downtime | Actual count |

Rejected records are maintained separately in the corresponding Silver rejected tables.

**Important:** Actual record counts must be collected from Databricks after the pipeline execution. No sample counts are treated as confirmed project results.

## 5. Reconciliation Formula

The basic reconciliation formula is:

**Bronze Records = Silver Valid Records + Silver Rejected Records**

For each dataset:

1. Machines:

   Bronze Machines = Valid Machines + Rejected Machines

2. Production:

   Bronze Production = Valid Production + Rejected Production

3. Quality Inspections:

   Bronze Inspections = Valid Inspections + Rejected Inspections

4. Machine Downtime:

   Bronze Downtime = Valid Downtime + Rejected Downtime

If the counts do not match, investigate filtering, duplicate handling, or records missing during processing.

## 6. SQL Validation Queries

### 6.1 Machines Reconciliation

```sql
SELECT
    (SELECT COUNT(*)
     FROM manufacturing.default.bronze_machines)
        AS bronze_records,

    (SELECT COUNT(*)
     FROM manufacturing.default.silver_machines)
        AS valid_records,

    (SELECT COUNT(*)
     FROM manufacturing.default.silver_machines_rejected)
        AS rejected_records;
```

### 6.2 Production Reconciliation

```sql
SELECT
    (SELECT COUNT(*)
     FROM manufacturing.default.bronze_production)
        AS bronze_records,

    (SELECT COUNT(*)
     FROM manufacturing.default.silver_production)
        AS valid_records,

    (SELECT COUNT(*)
     FROM manufacturing.default.silver_production_rejected)
        AS rejected_records;
```

### 6.3 Quality Inspection Reconciliation

```sql
SELECT
    (SELECT COUNT(*)
     FROM manufacturing.default.bronze_quality_inspections)
        AS bronze_records,

    (SELECT COUNT(*)
     FROM manufacturing.default.silver_quality_inspections)
        AS valid_records,

    (SELECT COUNT(*)
     FROM manufacturing.default.silver_quality_inspections_rejected)
        AS rejected_records;
```

### 6.4 Machine Downtime Reconciliation

```sql
SELECT
    (SELECT COUNT(*)
     FROM manufacturing.default.bronze_machine_downtime)
        AS bronze_records,

    (SELECT COUNT(*)
     FROM manufacturing.default.silver_machine_downtime)
        AS valid_records,

    (SELECT COUNT(*)
     FROM manufacturing.default.silver_machine_downtime_rejected)
        AS rejected_records;
```

*Note: These queries assume the Bronze, Silver valid, and Silver rejected tables are all published in `manufacturing.default`.*

## 7. Gold Layer Reconciliation

Gold tables are checked against Silver data to ensure that aggregations are correct.

### 7.1 Daily Production Reconciliation

Compare the total production units in Silver with Gold.

**Silver query:**

```sql
SELECT
    SUM(units_produced) AS silver_total_production
FROM manufacturing.default.silver_production;
```

**Gold query:**

```sql
SELECT
    SUM(total_units_produced) AS gold_total_production
FROM manufacturing.default.gold_daily_production;
```

Expected result: Both totals should match.

### 7.2 Machine Performance Reconciliation

```sql
SELECT
    SUM(units_produced) AS silver_machine_output
FROM manufacturing.default.silver_production;
```

```sql
SELECT
    SUM(total_units_produced) AS gold_machine_output
FROM manufacturing.default.gold_machine_performance;
```

Expected result: Machine-level production totals should match Silver production totals.

### 7.3 Quality Reconciliation

**Silver query:**

```sql
SELECT
    SUM(inspected_units) AS silver_inspected_units,
    SUM(defective_units) AS silver_defective_units,
    SUM(good_units) AS silver_good_units
FROM manufacturing.default.silver_quality_inspections;
```

**Gold query:**

```sql
SELECT
    SUM(total_inspected_units) AS gold_inspected_units,
    SUM(total_defective_units) AS gold_defective_units,
    SUM(total_good_units) AS gold_good_units
FROM manufacturing.default.gold_quality_analysis;
```

Expected result:

- Inspected units should match.
- Defective units should match.
- Good units should match.

### 7.4 Downtime Reconciliation

**Silver query:**

```sql
SELECT
    SUM(downtime_minutes) AS silver_downtime_minutes
FROM manufacturing.default.silver_machine_downtime;
```

**Gold query:**

```sql
SELECT
    SUM(total_downtime_minutes) AS gold_downtime_minutes
FROM manufacturing.default.gold_downtime_analysis;
```

Expected result: Total downtime minutes should match.

## 8. Reconciliation Issue Tracking

| Issue | Expected Result | Status |
|---|---|---|
| Machines Bronze count | Match source CSV | Verify |
| Production Bronze count | Match source CSV | Verify |
| Quality Bronze count | Match source CSV | Verify |
| Downtime Bronze count | Match source CSV | Verify |
| Silver valid records | Meet validation rules | Verify |
| Silver rejected records | Include rejection reasons | Verify |
| Bronze vs Silver counts | Fully accounted for | Verify |
| Gold production totals | Match Silver | Verify |
| Gold machine output | Match Silver | Verify |
| Gold quality totals | Match Silver | Verify |
| Gold downtime totals | Match Silver | Verify |
| Dashboard KPI totals | Match Gold tables | Verify |

## 9. Best Practices

1. Always compare source CSV counts with Bronze table counts.
2. Maintain separate valid and rejected datasets.
3. Document all filtering and exclusion conditions.
4. Validate business keys before joining datasets.
5. Check for unmatched machine and production relationships.
6. Validate aggregate totals before dashboard creation.
7. Investigate unexplained record-count differences.
8. Repeat reconciliation after pipeline updates.
9. Include rejected tables in the reconciliation process.
10. Run validation checks after successful Workflow execution.

## 10. Conclusion

Data reconciliation ensures that manufacturing records are correctly processed throughout the Medallion Architecture.

By validating source data, Bronze ingestion, Silver cleansing, and Gold aggregations, this project improves data consistency and supports reliable production, machine performance, quality, and downtime reporting.

The reconciliation process also helps identify missing records, duplicate records, and aggregation differences before the data is used in Databricks AI/BI Dashboard reporting.
