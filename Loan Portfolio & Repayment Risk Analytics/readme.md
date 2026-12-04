
## Loan Portfolio & Repayment Risk Analytics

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
- Validates dates and numeric
