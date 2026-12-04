# Data Reconciliation

This document explains the data reconciliation process applied in the Loan Portfolio & Repayment Risk Analytics pipeline. It describes how record counts, data consistency, financial totals, and aggregation results are validated across the Bronze, Silver, and Gold layers.

> **Principle:** Every source record entering the pipeline should be accounted for. Data reconciliation helps identify missing records, duplicate records, rejected records, and differences between processing layers.

## 1. Introduction

Data reconciliation is the process of comparing data between different layers of a data pipeline to ensure that records are processed correctly.

In this project, reconciliation is performed across three layers of the Medallion Architecture:

- Bronze Layer – Raw banking data.
- Silver Layer – Cleaned and validated banking data.
- Gold Layer – Aggregated banking data for analytics and reporting.

The reconciliation process covers all four source datasets:

- Customers
- Loans
- Repayments
- Collections

## 2. Source Data Overview

The project uses four synthetic CSV files.

| Description | Details |
|---|---|
| Dataset 1 | customers.csv |
| Dataset 2 | loans.csv |
| Dataset 3 | repayments.csv |
| Dataset 4 | collections.csv |
| Source Format | CSV |
| Total Source Files | 4 |
| Processing Platform | Azure Databricks |
| Storage Format | Delta Lake |
| Architecture | Medallion Architecture |
| Catalog | banking |
| Target Schema | default |
| Source Volume | banking_schema.landing |

### Source Record Counts

| Dataset | Source Records | Columns |
|---|---:|---:|
| Customers | 610 | 9 |
| Loans | 685 | 11 |
| Repayments | 4,241 | 9 |
| Collections | 507 | 6 |
| **Total** | **6,043** | |

## 3. Reconciliation Across Layers

### 3.1 Bronze Layer Reconciliation

The Bronze layer stores the original banking records.

**Validation checks:**

- Verify that all four CSV files are loaded.
- Compare source CSV record counts with Bronze table counts.
- Check whether any records are missing during ingestion.
- Confirm that original source values are preserved.
- Verify `ingestion_timestamp` and `source_file_name`.
- Check that source columns are initially stored as strings.

**Bronze tables:**

- `bronze_customers`
- `bronze_loans`
- `bronze_repayments`
- `bronze_collections`

### 3.2 Silver Layer Reconciliation

The Silver layer cleans and validates the Bronze records.

**Validation checks:**

- Verify valid customer records.
- Verify valid loan records.
- Verify valid repayment records.
- Verify valid collection records.
- Check rejected records and their validation reasons.
- Check duplicate business keys.
- Validate missing and invalid values.
- Compare Bronze and Silver record counts.
- Check customer-to-loan and loan-to-repayment relationships.

**Silver valid tables:**

- `silver_customers`
- `silver_loans`
- `silver_repayments`
- `silver_collections`

**Silver rejected tables:**

- `silver_customers_rejected`
- `silver_loans_rejected`
- `silver_repayments_rejected`
- `silver_collections_rejected`

### 3.3 Gold Layer Reconciliation

The Gold layer contains summarized banking data for business analysis.

**Validation checks:**

- Verify total loan counts.
- Compare total disbursed amounts.
- Validate active, closed, and defaulted loan counts.
- Compare EMI due and collected amounts.
- Validate paid-on-time, paid-late, partial, and overdue EMI counts.
- Check outstanding amount calculations.
- Validate overdue aging bucket calculations.
- Compare collection agent performance totals.
- Validate Gold aggregation results against Silver data.

**Gold tables:**

- `gold_portfolio_summary`
- `gold_repayment_performance`
- `gold_overdue_aging`
- `gold_collection_performance`

## 4. Record Count Reconciliation

The following tables show how records are compared across the three layers.

### 4.1 Bronze and Silver Record Counts

| Layer | Table | Record Count |
|---|---|---:|
| Bronze | bronze_customers | 610 |
| Bronze | bronze_loans | 685 |
| Bronze | bronze_repayments | 4,241 |
| Bronze | bronze_collections | 507 |
| Silver Valid | silver_customers | 568 |
| Silver Valid | silver_loans | 640 |
| Silver Valid | silver_repayments | 4,162 |
| Silver Valid | silver_collections | 479 |
| Silver Rejected | silver_customers_rejected | 42 |
| Silver Rejected | silver_loans_rejected | 45 |
| Silver Rejected | silver_repayments_rejected | 79 |
| Silver Rejected | silver_collections_rejected | 28 |

**Note:** These are the expected project reconciliation counts. Verify them against the final Databricks pipeline output before treating them as confirmed execution results.

## 5. Reconciliation Formula

The basic reconciliation formula is:

**Bronze Records = Silver Valid Records + Silver Rejected Records**

For each dataset:

1. Customers:

   610 = 568 valid + 42 rejected

2. Loans:

   685 = 640 valid + 45 rejected

3. Repayments:

   4,241 = 4,162 valid + 79 rejected

4. Collections:

   507 = 479 valid + 28 rejected

**Total reconciliation:**

6,043 = 5,849 valid + 194 rejected

If the counts do not match, investigate filtering, duplicate handling, or records missing during processing.

## 6. SQL Validation Queries

The following queries validate record counts across Bronze and Silver layers.

### 6.1 Customers Reconciliation

```sql
SELECT
    (SELECT COUNT(*)
     FROM banking.default.bronze_customers)
        AS bronze_records,

    (SELECT COUNT(*)
     FROM banking.default.silver_customers)
        AS valid_records,

    (SELECT COUNT(*)
     FROM banking.default.silver_customers_rejected)
        AS rejected_records,

    (SELECT COUNT(*)
     FROM banking.default.bronze_customers)
    -
    (
        (SELECT COUNT(*)
         FROM banking.default.silver_customers)
        +
        (SELECT COUNT(*)
         FROM banking.default.silver_customers_rejected)
    ) AS difference;
```

Expected difference: 0.

### 6.2 Loans Reconciliation

```sql
SELECT
    (SELECT COUNT(*)
     FROM banking.default.bronze_loans)
        AS bronze_records,

    (SELECT COUNT(*)
     FROM banking.default.silver_loans)
        AS valid_records,

    (SELECT COUNT(*)
     FROM banking.default.silver_loans_rejected)
        AS rejected_records,

    (SELECT COUNT(*)
     FROM banking.default.bronze_loans)
    -
    (
        (SELECT COUNT(*)
         FROM banking.default.silver_loans)
        +
        (SELECT COUNT(*)
         FROM banking.default.silver_loans_rejected)
    ) AS difference;
```

Expected difference: 0.

### 6.3 Repayments Reconciliation

```sql
SELECT
    (SELECT COUNT(*)
     FROM banking.default.bronze_repayments)
        AS bronze_records,

    (SELECT COUNT(*)
     FROM banking.default.silver_repayments)
        AS valid_records,

    (SELECT COUNT(*)
     FROM banking.default.silver_repayments_rejected)
        AS rejected_records,

    (SELECT COUNT(*)
     FROM banking.default.bronze_repayments)
    -
    (
        (SELECT COUNT(*)
         FROM banking.default.silver_repayments)
        +
        (SELECT COUNT(*)
         FROM banking.default.silver_repayments_rejected)
    ) AS difference;
```

Expected difference: 0.

### 6.4 Collections Reconciliation

```sql
SELECT
    (SELECT COUNT(*)
     FROM banking.default.bronze_collections)
        AS bronze_records,

    (SELECT COUNT(*)
     FROM banking.default.silver_collections)
        AS valid_records,

    (SELECT COUNT(*)
     FROM banking.default.silver_collections_rejected)
        AS rejected_records,

    (SELECT COUNT(*)
     FROM banking.default.bronze_collections)
    -
    (
        (SELECT COUNT(*)
         FROM banking.default.silver_collections)
        +
        (SELECT COUNT(*)
         FROM banking.default.silver_collections_rejected)
    ) AS difference;
```

Expected difference: 0.

*Note: These queries assume all tables are published in `banking.default` and that valid and rejected tables contain mutually exclusive records.*

