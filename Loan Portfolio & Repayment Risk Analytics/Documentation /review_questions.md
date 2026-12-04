# Project Review Questions and Answers

Answers to eight important technical review questions from the **Loan Portfolio & Repayment Risk Analytics Platform**, built using Lakeflow Spark Declarative Pipelines on Azure Databricks.

---

## 1. Why do we preserve raw banking data in Bronze instead of cleaning the source immediately?

The Bronze layer stores the original banking data received from the four source CSV files:

- `customers.csv`
- `loans.csv`
- `repayments.csv`
- `collections.csv`

Preserving raw data is important because:

- **Traceability:** Cleaned records in Silver can be compared with their original Bronze records.
- **Reprocessability:** If a cleaning rule is incorrect, we can update the rule and process Bronze data again.
- **Auditability:** We can identify which records were retained or rejected.
- **Data protection:** Original source values remain available without permanent modification.
- **Flexibility:** New business rules can be applied without uploading the source files again.

If we clean the source immediately, original values may be lost, making it difficult to investigate banking data-quality problems.

---

## 2. What is the difference between a data-quality flag and rejecting a banking record?

| | Flag | Reject / Exclude |
|---|---|---|
| What happens | The record is retained and marked for investigation | The record is separated from the valid dataset |
| Use when | A value or relationship needs further investigation | A record violates a defined rejection rule |
| Example | A repayment references a loan that is not available in the valid loan table | Negative loan amount |
| Risk | Suspicious records may enter reports if not handled properly | Valid records may be lost if rules are too strict |
| Reversible | Yes | Yes, because Bronze data is preserved |

In this project, validation is performed in the Silver layer.

Clean records are stored in Silver valid tables, such as `silver_loans`, while rejected records are stored separately in `silver_loans_rejected`.

The same approach is followed for customers, repayments, and collections.

The current implementation uses strict validation: records that fail one or more implemented validation rules are rejected.

For some unmatched loan relationships, valid repayment information can still be preserved using left joins and classified under an `Unknown` loan dimension in downstream reporting.

---

## 3. Why is selecting the correct duplicate key important in banking data?

Each banking dataset contains a business identifier that should uniquely identify its records.

For example:

- Customers – `customer_id`
- Loans – `loan_id`
- Repayments – `repayment_id`
- Collections – `collection_id`

Using the correct business key is important because multiple records may legitimately refer to the same customer or loan.

For example, one customer may have multiple loans, and one loan may have several EMI repayment records.

Therefore, using only `customer_id` as a loan duplicate key could incorrectly identify valid loan records as duplicates.

Duplicate detection should use the appropriate record-level identifier.

In this project, the current validation logic checks the uniqueness of the corresponding business key.

**Important:** The current implementation rejects every record belonging to a duplicated business key, not just the later occurrence.

---

## 4. How would you investigate invalid loan amounts, repayment values, or collection records?

The investigation process includes:

1. **Identify:** Find records that failed Silver validation.
2. **Compare:** Check the corresponding original records in Bronze.
3. **Loan validation:** Verify that loan amount, interest rate, tenure, and EMI values satisfy the implemented business rules.
4. **Repayment validation:** Check EMI due amounts, paid amounts, payment dates, and payment statuses.
5. **Collection validation:** Check collection dates, collection outcomes, and agent information.
6. **Document:** Record the reason for rejecting each record.
7. **Update:** Change validation rules only when the business requirement supports the change.

Example SQL to investigate rejected loan records:

```sql
SELECT
    loan_id,
    customer_id,
    loan_amount,
    interest_rate,
    loan_tenure,
    validation_reason,
    record_status
FROM banking.default.silver_loans_rejected;
```

Example SQL to investigate rejected repayment records:

```sql
SELECT
    repayment_id,
    loan_id,
    emi_due_amount,
    paid_amount,
    payment_status,
    validation_reason
FROM banking.default.silver_repayments_rejected;
```

---

## 5. Why do we use the Medallion Architecture in this project?

The Medallion Architecture organizes data into three layers: Bronze, Silver, and Gold.

Each layer has a separate responsibility.

**Bronze Layer – Raw Data**

- Stores the original banking records.
- Ingests all four CSV files using Auto Loader.
- Adds ingestion metadata.
- Preserves source data for auditing and reprocessing.

**Silver Layer – Cleaned Data**

- Removes unwanted whitespace.
- Standardizes text values.
- Converts dates and numeric columns into appropriate data types.
- Validates business rules.
- Separates valid and rejected records.

**Gold Layer – Business-Ready Data**

- Creates aggregated banking tables.
- Calculates loan portfolio metrics.
- Measures repayment performance.
- Analyzes overdue aging.
- Evaluates collection agent performance.

This architecture makes the pipeline easier to maintain, debug, and scale.

---

## 6. How do you calculate repayment performance and collection efficiency?

Repayment performance helps the bank understand how effectively customers repay their EMIs.

Important metrics include:

**On-Time Payment Rate**

\[
\text{On-Time Rate} =
\frac{\text{Paid on Time EMIs}}{\text{Total EMI Due Count}}
\times 100
\]

**Collection Efficiency**

\[
\text{Collection Efficiency} =
\frac{\text{Total Amount Collected}}{\text{Total EMI Due Amount}}
\times 100
\]

**Outstanding Amount**

\[
\text{Outstanding Amount} =
\text{Total EMI Due Amount} -
\text{Total Amount Collected}
\]

Expected project results:

| Metric | Result |
|---|---:|
| Total EMIs | 4,162 |
| Paid on Time | 3,064 |
| Paid Late | 497 |
| Partial | 126 |
| Overdue | 475 |
| On-Time Rate | 73.62% |
| Collection Efficiency | 86.59% |
| Outstanding Amount | ₹18,093,456.01 |

These metrics help the bank monitor repayment behavior and identify potential financial risks.

---

## 7. How do you identify overdue loans and calculate overdue aging?

Overdue analysis helps identify loans where customers have not paid their EMI amounts by the due date.

In this project, overdue aging is calculated using the oldest unpaid EMI due date for each loan.

The reporting date used is `2026-06-30`.

**Days Past Due (DPD):**

\[
\text{DPD} =
\text{Reporting Date} - \text{Oldest Unpaid Due Date}
\]

The overdue records are grouped into four aging buckets:

| Aging Bucket | Days Past Due |
|---|---|
| DPD_0_30 | 0–30 days |
| DPD_31_60 | 31–60 days |
| DPD_61_90 | 61–90 days |
| DPD_90_PLUS | More than 90 days |

Expected project results:

| Aging Bucket | Overdue Amount | Loans |
|---|---:|---:|
| DPD_0_30 | ₹1,089,522.28 | 35 |
| DPD_31_60 | ₹1,739,845.21 | 39 |
| DPD_61_90 | ₹1,414,104.94 | 27 |
| DPD_90_PLUS | ₹13,849,983.58 | 153 |

The analysis shows that the 90+ days bucket contributes approximately 76.55% of the total overdue amount.

This helps the bank identify high-risk loans and prioritize collection activities.

---

## 8. How do you validate Gold tables and ensure dashboard accuracy?

Gold tables are validated by comparing their aggregated results with the corresponding Silver data.

The project contains four Gold tables:

- `gold_portfolio_summary`
- `gold_repayment_performance`
- `gold_overdue_aging`
- `gold_collection_performance`

Validation includes:

1. Compare total loan counts with Silver loan records.
2. Compare total disbursed amounts.
3. Validate active, closed, and defaulted loan counts.
4. Compare EMI due and collected amounts.
5. Validate outstanding amounts.
6. Check overdue aging bucket calculations.
7. Compare collection contacts and agent-level outcomes.
8. Verify dashboard KPIs against Gold table results.

Expected project results:

| Business Metric | Expected Result |
|---|---:|
| Total Valid Loans | 640 |
| Total Disbursed Amount | ₹827,555,000.00 |
| Active Loans | 601 |
| Closed Loans | 13 |
| Defaulted Loans | 26 |
| Total EMI Due | ₹134,921,832.28 |
| Total Collected | ₹116,828,376.27 |
| Outstanding Amount | ₹18,093,456.01 |
| Overdue Loans | 254 |
| Collection Contacts | 479 |

The dashboard is created using Databricks AI/BI Dashboard and uses Gold tables as its data sources.

This ensures that business users can view consistent loan portfolio, repayment, overdue risk, and collection performance metrics.

---

## Conclusion

This project demonstrates how banking data can be processed using Azure Databricks and Lakeflow Spark Declarative Pipelines.

The Bronze layer preserves raw data, the Silver layer performs cleaning and validation, and the Gold layer provides business-ready analytics.

Through this project, I learned data ingestion, data quality validation, PySpark transformations, Medallion Architecture, financial metric calculations, data reconciliation, and dashboard development.

These concepts help build reliable and scalable data engineering pipelines for real-world banking analytics.
