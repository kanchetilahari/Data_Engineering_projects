# Data_Engineering_projects
# Manufacturing Production & Quality Analytics

An end-to-end data engineering project built using **Azure Databricks, PySpark, Delta Lake, and Lakeflow Spark Declarative Pipelines (SDP)**.

This project transforms raw manufacturing data into clean, validated, and business-ready analytical datasets using **Medallion Architecture (Bronze → Silver → Gold)**.

The platform analyzes production performance, machine efficiency, product quality, and machine downtime to support data-driven manufacturing decisions.

---

## 1. Business Problem

Manufacturing companies generate large amounts of operational data from machines, production activities, quality inspections, and maintenance operations.

However, raw manufacturing data may contain missing values, duplicate records, inconsistent text, invalid timestamps, and incorrect numeric values.

These issues can affect reporting accuracy and business decisions.

This project addresses these challenges by building an end-to-end data pipeline that:

- Ingests raw manufacturing data.
- Cleans and validates records.
- Identifies and separates rejected records.
- Generates production and quality metrics.
- Analyzes machine performance and downtime.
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
- Validates dates and timestamps.
- Checks duplicate business keys.
- Validates production, quality, and downtime rules.
- Separates valid and rejected records.
- Maintains validation reasons.

### Gold Layer – Business Aggregation

Creates business-ready analytical tables for:

- Daily production analysis.
- Machine performance analysis.
- Quality analysis.
- Downtime analysis.

## 3. Technology Stack

| Technology | Purpose |
|---|---|
| Azure Databricks | Data engineering platform |
| PySpark | Data processing and transformation |
| Delta Lake | Reliable data storage |
| Lakeflow Spark Declarative Pipelines | Pipeline development and management |
| Auto Loader | Incremental file ingestion |
| Medallion Architecture | Data organization |
| Databricks Workflows | Pipeline orchestration |
| Databricks SQL | Data analysis and validation |
| AI/BI Dashboard | Business reporting |

## 4. Dataset Description

The project uses four manufacturing CSV datasets.

| Dataset | Description |
|---|---|
| `machines.csv` | Machine details and production capacity |
| `production.csv` | Production records and output information |
| `quality_inspections.csv` | Product inspection and defect information |
| `machine_downtime.csv` | Machine downtime and maintenance details |

### Dataset Processing

- Source format: CSV
- Number of source files: 4
- Storage format: Delta
- Processing platform: Azure Databricks

## 5. Unity Catalog Structure

**Catalog:** `manufacturing`

**Source Volume Schema:** `manufacturing_schema`

**Volume:** `landing`

**Source File Location:**

```text
/Volumes/manufacturing/manufacturing_schema/landing/
```

**Target Schema:** `default`

Pipeline tables are stored in:

```text
manufacturing.default
```

## 6. Pipeline Tables

### Bronze Tables

| Table Name | Description |
|---|---|
| `bronze_machines` | Raw machine records |
| `bronze_production` | Raw production records |
| `bronze_quality_inspections` | Raw quality inspection records |
| `bronze_machine_downtime` | Raw downtime records |

### Silver Valid Tables

| Table Name | Description |
|---|---|
| `silver_machines` | Validated machine records |
| `silver_production` | Validated production records |
| `silver_quality_inspections` | Validated inspection records |
| `silver_machine_downtime` | Validated downtime records |

### Silver Rejected Tables

| Table Name | Description |
|---|---|
| `silver_machines_rejected` | Rejected machine records |
| `silver_production_rejected` | Rejected production records |
| `silver_quality_inspections_rejected` | Rejected inspection records |
| `silver_machine_downtime_rejected` | Rejected downtime records |

### Gold Tables

| Table Name | Description |
|---|---|
| `gold_daily_production` | Daily production metrics |
| `gold_machine_performance` | Machine-level performance metrics |
| `gold_quality_analysis` | Quality and defect analysis |
| `gold_downtime_analysis` | Machine downtime analysis |

## 7. Data Quality Rules

Data quality checks are implemented in the Silver layer.

### Machines Validation

- Machine ID must not be empty.
- Machine name and factory ID must not be empty.
- Installation date must be valid.
- Ideal units per hour must be nonnegative.
- Machine ID must be unique.

### Production Validation

- Production ID and machine ID must not be empty.
- Production date must be valid.
- Production quantities and duration values must be nonnegative.
- Production end time must be later than production start time.
- Production ID must be unique.

### Quality Inspection Validation

- Inspection ID and production ID must not be empty.
- Inspection date must be valid.
- Inspected units must be greater than zero.
- Defective and good units must be nonnegative.
- Defective units must not exceed inspected units.
- Inspected units must equal defective units plus good units.
- Inspection ID must be unique.

### Downtime Validation

- Downtime ID and machine ID must not be empty.
- Downtime timestamps must be valid.
- Downtime end time must be later than downtime start time.
- Downtime minutes must be nonnegative.
- Maintenance required must contain an accepted Boolean value.
- Downtime ID must be unique.

### Data Quality Handling

Records that fail one or more implemented validation rules are separated into rejected tables with validation reasons.

Bronze data is preserved for traceability and reprocessing.

## 8. Gold Layer – Business Metrics

### 8.1 Daily Production Analysis

Analyzes production performance by date, factory, product, and category.

Key metrics:

- Total units produced.
- Total ideal units.
- Total run minutes.
- Total downtime minutes.
- Total planned minutes.
- Number of production runs.
- Output versus ideal percentage.

### 8.2 Machine Performance Analysis

Analyzes the production performance of individual machines.

Key metrics:

- Total production units.
- Ideal production units.
- Machine run time.
- Machine downtime.
- Machine performance percentage.

### 8.3 Quality Analysis

Analyzes product quality and inspection results.

Key metrics:

- Total inspected units.
- Total defective units.
- Total good units.
- Inspection count.
- Defect rate percentage.
- Defect type analysis.

### 8.4 Downtime Analysis

Analyzes machine downtime and maintenance information.

Key metrics:

- Total downtime minutes.
- Total downtime events.
- Downtime by machine.
- Downtime by factory.
- Downtime by production line.
- Downtime reason.
- Maintenance requirement.

## 9. Data Reconciliation

Data reconciliation is performed to verify data consistency across the Bronze, Silver, and Gold layers.

Important checks include:

- Compare source file counts with Bronze table counts.
- Verify Bronze records against Silver valid and rejected records.
- Compare Silver production totals with Gold production totals.
- Validate machine-level production aggregations.
- Compare quality inspection totals.
- Validate downtime minutes and event counts.

**Reconciliation principle:**

`Bronze Records = Silver Valid Records + Silver Rejected Records`

Actual counts and aggregation results should be verified after pipeline execution.

## 10. Databricks Workflow

The project uses Databricks Workflows to manage pipeline execution.

**Workflow Name:** `manufacturing_analytics_workflow`

### Workflow Tasks

**Task 1 – Lakeflow Pipeline**

- Executes the manufacturing data pipeline.
- Processes Bronze, Silver, and Gold layers.

**Task 2 – Validation Notebook (Optional)**

- Runs after successful pipeline execution.
- Checks record counts and reconciliation results.
- Helps identify data-quality and aggregation issues.

## 11. AI/BI Dashboard

The AI/BI Dashboard presents manufacturing insights using Gold-layer tables.

### Dashboard Pages

**Page 1 – Production Overview**

- Total production units.
- Actual versus ideal production.
- Daily production trends.
- Factory-wise production.
- Product category analysis.

**Page 2 – Machine Performance**

- Machine-level production.
- Machine performance percentage.
- Top-performing machines.
- Machine downtime comparison.

**Page 3 – Quality and Downtime**

- Total inspected units.
- Defective units.
- Good units.
- Defect rate.
- Defect type analysis.
- Downtime reasons and duration.

## 12. Business Questions Answered

This project helps answer important manufacturing business questions:

1. What is the total production output?
2. How does actual production compare with ideal production?
3. Which factory has the highest production?
4. Which product category contributes the most output?
5. Which machine has the highest production?
6. Which machines experience the most downtime?
7. What is the overall defect rate?
8. Which defect types occur most frequently?
9. Which products have the highest number of defects?
10. What are the major reasons for machine downtime?
11. How many records were rejected during validation?
12. How much data was processed from each source file?

## 13. Repository Structure

```text
PROJECT-02-Manufacturing-Production-Quality-Analytics/
│
├── Data/
│   ├── machines.csv
│   ├── production.csv
│   ├── quality_inspections.csv
│   └── machine_downtime.csv
│
├── Notebooks/
│   └── validation_notebook.py
│
├── Pipeline/
│   └── manufacturing_pipeline.py
│
├── Documentation/
│   ├── data_quality_rules.md
│   ├── data_reconciliation.md
│   └── review_questions.md
│
├── Dashboard/
│   └── dashboard_screenshots/
│
├── Images/
│   └── architecture.png
│
└── README.md
```

*Adjust the folder and file names to match your actual GitHub repository.*

## 14. How to Run the Project

1. Create or access an Azure Databricks workspace.
2. Configure Unity Catalog.
3. Create the `manufacturing` catalog.
4. Create the `manufacturing_schema` schema and `landing` volume.
5. Upload the four CSV files into the landing volume.
6. Create the Lakeflow Spark Declarative Pipeline.
7. Configure the pipeline to process the Bronze, Silver, and Gold layers.
8. Run the pipeline and verify the tables.
9. Configure the Databricks Workflow.
10. Execute the validation notebook if configured.
11. Create the AI/BI Dashboard using Gold tables.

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
- Orchestrating pipeline execution using Databricks Workflows.
- Building manufacturing analytics dashboards.

## 16. Future Improvements

- Add advanced machine efficiency metrics.
- Implement automated data-quality alerts.
- Add relationship validation between manufacturing datasets.
- Improve incremental processing and monitoring.
- Add predictive maintenance analysis.
- Build production forecasting models.
- Enhance dashboard insights.

## 17. Conclusion

The Manufacturing Production & Quality Analytics Platform demonstrates an end-to-end data engineering workflow using Azure Databricks and Lakeflow Spark Declarative Pipelines.

By implementing Bronze, Silver, and Gold layers, the project transforms raw manufacturing data into structured and business-ready analytical datasets.

It provides insights into production performance, machine efficiency, product quality, and machine downtime, helping manufacturing organizations make better data-driven decisions.

---

**Project:** Manufacturing Production & Quality Analytics

**Architecture:** Medallion Architecture (Bronze → Silver → Gold)

**Platform:** Azure Databricks
