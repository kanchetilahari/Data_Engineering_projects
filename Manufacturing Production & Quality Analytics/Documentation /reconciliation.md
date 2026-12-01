# Data Reconciliation

This document explains the data reconciliation process applied in the Manufacturing Production & Quality Analytics pipeline. It describes how record counts, data consistency, and aggregation results are validated across the Bronze, Silver, and Gold layers.

> **Principle:** Every record entering the pipeline should be accounted for. Data reconciliation helps identify missing records, duplicate records, rejected records, and differences between processing layers.

## 1. Introduction

Data reconciliation is the process of comparing data between different layers of a data pipeline to ensure that records are processed correctly.

In this project, reconciliation is performed across three layers of the Medallion Architecture:

- Bronze Layer – Raw manufacturing production and quality data.
- Silver Layer – Cleaned and validated manufacturing records.
- Gold Layer – Aggregated data for production analytics and quality reporting.

## 2. Source Data Overview

The project uses manufacturing production and quality data as its source.

| Description | Details |
|---|---|
| Dataset Name | Manufacturing Production & Quality Dataset |
| Source Format | CSV |
| Total Source Records | To be verified |
| Total Columns | To be verified |
| Processing Platform | Azure Databricks |
| Processing Engine | PySpark |
| Storage Format | Delta Lake |
| Architecture | Medallion Architecture |

## 3. Reconciliation Across Layers

### 3.1 Bronze Layer Reconciliation

The Bronze layer stores the raw manufacturing production and quality records.

**Validation checks:**
- Verify that all source records are loaded.
- Compare the source CSV record count with the Bronze table count.
- Check whether any records are missing during ingestion.
- Confirm that raw production and quality records are preserved.
- Validate ingestion metadata and source file information.

**Bronze tables:**
- `bronze_production`
- `bronze_quality`

### 3.2 Silver Layer Reconciliation

The Silver layer cleans and validates manufacturing records from Bronze.

**Validation checks:**
- Verify clean production records.
- Verify rejected production records.
- Check duplicate production records.
- Validate missing and invalid values.
- Check production and defect quantities.
- Validate machine information and production dates.
- Compare Bronze and Silver record counts.

**Silver tables:**
- `silver_production_clean`
- `silver_production_rejected`
- `silver_quality_clean`
- `silver_quality_rejected`

### 3.3 Gold Layer Reconciliation

The Gold layer contains summarized data for manufacturing business analysis.

**Validation checks:**
- Verify daily production totals.
- Compare machine-wise production counts.
- Validate product-level production summaries.
- Check quality and defect summaries.
- Compare shift-wise production results.
- Validate machine downtime summaries.
- Compare Gold aggregation results with cleaned Silver data.

**Gold tables:**
- `gold_daily_production`
- `gold_machine_summary`
- `gold_product_summary`
- `gold_quality_summary`
- `gold_shift_summary`
- `gold_downtime_summary`
- `gold_data_quality`

## 4. Record Count Reconciliation

The following table describes the expected record-count validation across the project pipeline.

| Layer | Table | Expected Records |
|---|---|---:|
| Bronze | bronze_production | To be verified |
| Bronze | bronze_quality | To be verified |
| Silver | silver_production_clean | To be verified |
| Silver | silver_production_rejected | To be verified |
| Silver | silver_quality_clean | To be verified |
| Silver | silver_quality_rejected | To be verified |

**Important:** Actual record counts must be collected from the source files and Databricks tables after pipeline execution. Clean and rejected records should account for all records entering the relevant validation process, with any additional exclusions separately documented.

## 5. Reconciliation Formula

The basic reconciliation formula is:

**Total Bronze Records = Silver Clean Records + Silver Rejected Records + Other Accounted Records**

For production data:

**Bronze Production Count = Silver Clean Production Count + Silver Rejected Production Count + Other Accounted Records**

For quality data:

**Bronze Quality Count = Silver Clean Quality Count + Silver Rejected Quality Count + Other Accounted Records**

Other accounted records may include duplicates, records filtered under documented business rules, or records that could not be processed.

Every excluded record should have a documented reason.

## 6. SQL Validation Queries

### 6.1 Check Bronze Production Record Count

```sql
SELECT COUNT(*) AS bronze_production_count
FROM manufacturing_catalog.production.bronze_production;
```

### 6.2 Check Silver Clean Production Record Count

```sql
SELECT COUNT(*) AS clean_production_count
FROM manufacturing_catalog.production.silver_production_clean;
```

### 6.3 Check Silver Rejected Production Record Count

```sql
SELECT COUNT(*) AS rejected_production_count
FROM manufacturing_catalog.production.silver_production_rejected;
```

### 6.4 Compare Silver Production Record Counts

```sql
SELECT
    (SELECT COUNT(*)
     FROM manufacturing_catalog.production.silver_production_clean)
        AS clean_records,

    (SELECT COUNT(*)
     FROM manufacturing_catalog.production.silver_production_rejected)
        AS rejected_records;
```

### 6.5 Check Bronze Quality Record Count

```sql
SELECT COUNT(*) AS bronze_quality_count
FROM manufacturing_catalog.production.bronze_quality;
```

### 6.6 Compare Silver Quality Record Counts

```sql
SELECT
    (SELECT COUNT(*)
     FROM manufacturing_catalog.production.silver_quality_clean)
        AS clean_quality_records,

    (SELECT COUNT(*)
     FROM manufacturing_catalog.production.silver_quality_rejected)
        AS rejected_quality_records;
```

*Note: These queries assume the tables are accessible in the specified catalog and schema. Replace names according to your actual Databricks implementation.*

## 7. Gold Layer Reconciliation

Gold tables are checked against Silver data to ensure that aggregations are accurate.

| Gold Table | Reconciliation Check |
|---|---|
| gold_daily_production | Compare daily production totals with Silver records |
| gold_machine_summary | Validate machine-wise production quantities |
| gold_product_summary | Compare product-level production totals |
| gold_quality_summary | Validate total defects, passed and failed quantities |
| gold_shift_summary | Compare shift-wise production totals |
| gold_downtime_summary | Validate machine downtime aggregations |
| gold_data_quality | Verify data quality counts |

### Important Validation Points

- Gold production totals should match the corresponding clean Silver records.
- Rejected records should not be included in trusted reporting unless explicitly allowed by a documented business rule.
- Daily production summaries should cover the expected production dates.
- Machine-wise production totals should match the underlying Silver data.
- Total defect counts should reconcile with validated quality records.
- Downtime summaries should not contain unexplained missing or negative values.
- Dashboard KPI totals should match the Gold tables.

## 8. Reconciliation Issue Tracking

| Issue | Expected Result | Status |
|---|---|---|
| Bronze production ingestion count | Match source file | Verify |
| Bronze quality ingestion count | Match source file | Verify |
| Silver clean production count | Match validated records | Verify |
| Silver rejected production count | Match rejected records | Verify |
| Silver clean quality count | Match validated records | Verify |
| Silver rejected quality count | Match rejected records | Verify |
| Duplicate record handling | Documented exclusions | Verify |
| Gold production aggregation totals | Match Silver data | Verify |
| Gold quality aggregation totals | Match Silver data | Verify |
| Dashboard KPI totals | Match Gold tables | Verify |

## 9. Best Practices

1. Always compare source and Bronze record counts.
2. Maintain separate clean and rejected datasets.
3. Document all filtering and exclusion conditions.
4. Validate production and defect quantities before aggregation.
5. Reconcile production and quality records independently.
6. Validate aggregate totals before dashboard creation.
7. Investigate unexplained record-count differences.
8. Maintain reconciliation checks as part of pipeline validation.
9. Repeat reconciliation after pipeline updates.
10. Preserve raw data for auditing and reprocessing.

## 10. Conclusion

Data reconciliation ensures that manufacturing production and quality records are correctly processed throughout the Medallion Architecture. By validating Bronze, Silver, and Gold data, this project improves data consistency, identifies missing or rejected records, and supports accurate production reporting, quality analysis, and reliable AI/BI dashboard development.
