### Loan Portfolio & Repayment Risk Analytics

An end-to-end data engineering project built using **Azure Databricks, PySpark, Delta Lake, and Lakeflow Spark Declarative Pipelines (SDP)**.

This project transforms raw banking data into clean, validated, and business-ready analytical datasets using **Medallion Architecture (Bronze → Silver → Gold)**.

The platform analyzes loan portfolio distribution, EMI repayment performance, overdue risks, outstanding amounts, and collection agent performance to support data-driven banking decisions.

---

## 1. Business Problem

Banking institutions generate large amounts of data from customers, loan applications, EMI repayments, and collection activities.

However, raw banking data may contain missing values, duplicate records, inconsistent text, invalid dates, and incorrect financial values.

These issues can affect reporting accuracy and business decisions.

This project addresses these challenges by building an end-to-end data pipeline that:

- Ingests raw banking data.
- Cleans and validates records.
- Identifies and separates rejected records.
- Generates loan portfolio and repayment metrics.
- Analyzes outstanding amounts and overdue risks.
- Evaluates collection agent performance.
- Provides business insights through an AI/BI Dashboard.

## 2. Project Architecture

The project follows Medallion Architecture.

**Bronze → Silver → Gold**

### Bronze Layer – Raw Data Ingestion

- Ingests four CSV source files using Auto Loader.
- Preserves original source values.
- Adds ingestion metadata.
- Stores data in Delta tables.

### Silver Layer – Data Cleaning and Validation

- Handles missing and inconsistent values.
- Standardizes text fields.
- Validates dates and numeric values.
- Checks duplicate business keys.
- Validates loan, repayment, and collection information.
- Separates valid and rejected records.
- Maintains validation reasons.

### Gold Layer – Business Aggregation

Creates business-ready analytical tables for:

- Loan portfolio analysis.
- Repayment performance analysis.
- Overdue aging analysis.
- Collection performance analysis.

## 3. Technology Stack

| Technology | Purpose |
|---|---|
| Azure Databricks | Data engineering platform |
| Python | Pipeline development |
| PySpark | Data processing and transformation |
| Delta Lake | Reliable data storage |
| Lakeflow Spark Declarative Pipelines | Pipeline development and management |
| Auto Loader | Incremental file ingestion |
| Medallion Architecture | Data organization |
| Databricks Workflows | Pipeline orchestration |
| Databricks SQL | Data analysis and validation |
| AI/BI Dashboard | Business reporting |

## 4. Dataset Description

The project uses four synthetic banking CSV datasets.

| Dataset | Description |
|---|---|
| `customers.csv` | Customer details, branch information, and credit information |
| `loans.csv` | Loan details, loan amounts, types, interest rates, and status |
| `repayments.csv` | EMI due dates, payment dates, and repayment details |
| `collections.csv` | Collection activities, agent details, and contact outcomes |

### Dataset Processing

- Source format: CSV
- Number of source files: 4
- Total source records: 6,043
- Storage format: Delta
- Processing platform: Azure Databricks

| Dataset | Source Records | Columns |
|---|---:|---:|
| Customers | 610 | 9 |
| Loans | 685 | 11 |
| Repayments | 4,241 | 9 |
| Collections | 507 | 6 |
| **Total** | **6,043** | |

## 5. Unity Catalog Structure

**Catalog:** `banking`

**Source Volume Schema:** `banking_schema`

**Volume:** `landing`

**Source File Location:**

```text
/Volumes/banking/banking_schema/landing/
```

**Target Schema:** `default`

Pipeline tables are stored in:

```text
banking.default
```

## 6. Pipeline Tables

### Bronze Tables

| Table Name | Description |
|---|---|
| `bronze_customers` | Raw customer records |
| `bronze_loans` | Raw loan records |
| `bronze_repayments` | Raw repayment records |
| `bronze_collections` | Raw collection records |

### Silver Valid Tables

| Table Name | Description |
|---|---|
| `silver_customers` | Validated customer records |
| `silver_loans` | Validated loan records |
| `silver_repayments` | Validated repayment records |
| `silver_collections` | Validated collection records |

### Silver Rejected Tables

| Table Name | Description |
|---|---|
| `silver_customers_rejected` | Rejected customer records |
| `silver_loans_rejected` | Rejected loan records |
| `silver_repayments_rejected` | Rejected repayment records |
| `silver_collections_rejected` | Rejected collection records |

### Gold Tables

| Table Name | Description |
|---|---|
| `gold_portfolio_summary` | Loan portfolio and disbursement analysis |
| `gold_repayment_performance` | EMI repayment and collection analysis |
| `gold_overdue_aging` | Overdue amount and aging analysis |
| `gold_collection_performance` | Collection agent performance analysis |

## 7. Data Quality Rules

Data quality checks are implemented in the Silver layer.

### Customers Validation

- Customer ID must not be empty.
- Customer name must not be empty.
- Branch must not be empty.
- Customer dates must be valid.
- Customer ID must be unique.
- Text fields must be standardized.

### Loans Validation

- Loan ID and customer ID must not be empty.
- Loan date must be valid.
- Loan amount must be greater than zero.
- Interest rate and loan tenure must satisfy business rules.
- EMI amount must be valid.
- Loan type and status must be recognized.
- Loan ID must be unique.
- Customer relationships must be validated.

### Repayments Validation

- Repayment ID and loan ID must not be empty.
- Due dates must be valid.
- Payment dates must be valid when provided.
- EMI due amount must be greater than zero.
- Paid amount must not be negative.
- Payment status must be recognized.
- Repayment ID must be unique.
- Loan relationships must be validated.

### Collections Validation

- Collection ID and loan ID must not be empty.
- Collection agent ID must not be empty.
- Contact date must be valid.
- Collection outcomes must be recognized.
- Collection ID must be unique.
- Loan relationships must be validated.

### Data Quality Handling

Records that fail one or more implemented validation rules are separated into rejected tables with validation reasons.

Bronze data is preserved for traceability and reprocessing.

## 8. Gold Layer – Business Metrics

### 8.1 Loan Portfolio Analysis

Analyzes loan distribution and disbursement performance by month, branch, and loan type.

Key metrics:

- Total loans.
- Total disbursed amount.
- Active loans.
- Closed loans.
- Defaulted loans.
- Average interest rate.
- Monthly loan disbursement trends.
- Branch-wise loan distribution.

### 8.2 Repayment Performance Analysis

Analyzes EMI repayment behavior and collection performance.

Key metrics:

- Total EMIs due.
- Paid-on-time EMIs.
- Paid-late EMIs.
- Partially paid EMIs.
- Overdue EMIs.
- Total EMI due amount.
- Total collected amount.
- Outstanding amount.
- On-time repayment rate.
- Collection efficiency.

### 8.3 Overdue Aging Analysis

Analyzes overdue loans and repayment risks.

Key metrics:

- Total overdue loans.
- Total overdue amount.
- Overdue amount by aging bucket.
- Overdue loans by aging bucket.
- Branch-wise overdue amount.
- Loan-type-wise overdue amount.
- Credit-band-wise overdue amount.
- Days Past Due (DPD).

### 8.4 Collection Performance Analysis

Analyzes collection activities and agent performance.

Key metrics:

- Total collection contacts.
- Paid outcomes.
- Promise outcomes.
- Resolution rate.
- Engagement rate.
- Agent-wise collection performance.
- Branch-wise collection performance.

## 9. Data Reconciliation

Data reconciliation is performed to verify data consistency across the Bronze, Silver, and Gold layers.

Important checks include:

- Compare source file counts with Bronze table counts.
- Verify Bronze records against Silver valid and rejected records.
- Compare Silver loan counts with Gold portfolio totals.
- Validate total disbursed amounts.
- Compare EMI due and collected amounts.
- Validate outstanding amounts.
- Check overdue aging calculations.
- Compare collection contacts and agent performance.

**Reconciliation principle:**

`Bronze Records = Silver Valid Records + Silver Rejected Records`

### Expected Record Count Reconciliation

| Dataset | Bronze | Silver Valid | Silver Rejected |
|---|---:|---:|---:|
| Customers | 610 | 568 | 42 |
| Loans | 685 | 640 | 45 |
| Repayments | 4,241 | 4,162 | 79 |
| Collections | 507 | 479 | 28 |
| **Total** | **6,043** | **5,849** | **194** |

Actual counts and aggregation results should be verified after pipeline execution.

## 10. Databricks Workflow

The project uses Databricks Workflows to manage pipeline execution.

### Workflow Tasks

**Task 1 – Lakeflow Pipeline**

- Executes the banking data pipeline.
- Processes Bronze, Silver, and Gold layers.

**Task 2 – Validation**

- Runs validation checks after successful pipeline execution.
- Checks record counts and reconciliation results.
- Helps identify data-quality and aggregation issues.

## 11. AI/BI Dashboard

The AI/BI Dashboard presents banking insights using Gold-layer tables.

### Dashboard Pages

**Page 1 – Loan Portfolio Overview**

- Total loans.
- Total disbursed amount.
- Active, closed, and defaulted loans.
- Monthly loan disbursement trends.
- Loan distribution by type.
- Branch-wise disbursement.

**Page 2 – Repayment Performance**

- Total EMIs due.
- Paid-on-time, paid-late, partial, and overdue EMIs.
- On-time repayment rate.
- Collection efficiency.
- Outstanding amount.
- Branch-wise and loan-type-wise outstanding amounts.

**Page 3 – Overdue Risk & Collection Performance**

- Total overdue loans.
- Total overdue amount.
- Overdue aging buckets.
- Overdue amounts by branch and loan type.
- Credit-band-wise overdue analysis.
- Collection agent performance.
- Agent-wise resolution rate.

## 12. Business Questions Answered

This project helps answer important banking business questions:

1. What is the total number of loans?
2. What is the total disbursed loan amount?
3. How many loans are active, closed, and defaulted?
4. Which branch has the highest loan disbursement?
5. Which loan type contributes the most to the portfolio?
6. What is the overall on-time repayment rate?
7. How much EMI amount has been collected?
8. What is the total outstanding amount?
9. Which branch has the highest outstanding amount?
10. Which loan type has the highest overdue amount?
11. Which aging bucket contains the highest overdue amount?
12. Which credit band has the highest repayment risk?
13. Which collection agent has the highest resolution rate?
14. How many records were rejected during validation?
15. How much data was processed from each source file?

## 13. Repository Structure

```text
PROJECT-03-Banking-Loan-Portfolio-Repayment-Risk/
│
├── Data/
│   ├── customers.csv
│   ├── loans.csv
│   ├── repayments.csv
│   └── collections.csv
│
├── Bronze/
│   └── Bronze_implementation.py
│
├── Silver/
│   ├── Silver_Customers.py
│   ├── Silver_loans.py
│   ├── Silver_Repayments.py
│   └── Silver_Collections.py
│
├── Gold/
│   ├── Gold_Portfolio_Summary.py
│   ├── Gold_Repayment_Performance.py
│   ├── Gold_Overdue_Aging.py
│   └── Gold_Collection_Performance.py
│
├── Validation/
│   ├── bronze_validation.sql
│   ├── Silver_validation.py
│   ├── Gold_validation.py
│   └── banking_validation.py
│
├── Documentation/
│   ├── data_quality_rules.md
│   ├── data_reconciliation.md
│   └── project_review_questions.md
│
├── Dashboard/
│   └── DashBoard.mp4
│
└── README.md
```

*The structure above is a recommended organization. Your current GitHub repository stores several of these files in its root directory.*

## 14. How to Run the Project

1. Create or access an Azure Databricks workspace.
2. Configure Unity Catalog.
3. Create the `banking` catalog.
4. Create the `banking_schema` schema and `landing` volume.
5. Upload the four CSV files into the landing volume.
6. Configure the Lakeflow Spark Declarative Pipeline.
7. Run the pipeline to process Bronze, Silver, and Gold layers.
8. Verify the generated Delta tables.
9. Configure the Databricks Workflow.
10. Execute the validation scripts.
11. Reconcile Bronze, Silver, and Gold results.
12. Create the AI/BI Dashboard using Gold tables.

## 15. Key Learnings

Through this project, I gained practical experience in:

- Building end-to-end data engineering pipelines.
- Working with Azure Databricks.
- Using PySpark for data transformations.
- Implementing Auto Loader for data ingestion.
- Applying Medallion Architecture.
- Creating Delta tables.
- Implementing data-quality validation.
- Separating valid and rejected records.
- Performing data reconciliation.
- Creating business-ready Gold tables.
- Calculating repayment and collection metrics.
- Orchestrating pipeline execution using Databricks Workflows.
- Building banking analytics dashboards.

## 16. Future Improvements

- Implement automated data-quality alerts.
- Add advanced customer repayment behavior analysis.
- Develop predictive loan default risk models.
- Improve incremental processing and pipeline monitoring.
- Add customer-level risk scoring.
- Implement automated collection prioritization.
- Enhance dashboard insights with predictive analytics.

## 17. Conclusion

The Loan Portfolio & Repayment Risk Analytics Platform demonstrates an end-to-end data engineering workflow using Azure Databricks and Lakeflow Spark Declarative Pipelines.

By implementing Bronze, Silver, and Gold layers, the project transforms raw banking data into structured and business-ready analytical datasets.

It provides insights into loan portfolio distribution, repayment performance, outstanding amounts, overdue risks, and collection activities, helping banking institutions make better data-driven decisions.

---

**Project:** Loan Portfolio & Repayment Risk Analytics

**Architecture:** Medallion Architecture (Bronze → Silver → Gold)

**Platform:** Azure Databricks
