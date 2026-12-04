# Data Quality Rules

This document describes the data-quality (DQ) rules applied in the Loan Portfolio & Repayment Risk Analytics pipeline, how each issue is treated, and where it is enforced.

> **Principle:** Raw banking data is preserved in the Bronze layer. Data issues are identified, standardized, flagged, or rejected according to documented rules. Gold tables contain aggregated data for trusted loan portfolio, repayment, overdue risk, and collection analytics.

## 1. Known Issues in the Source Data

The project uses four synthetic CSV files:

- `customers.csv`
- `loans.csv`
- `repayments.csv`
- `collections.csv`

These datasets may contain the following data-quality issues.

| # | Issue | Example |
|---|---|---|
| 1 | Leading/trailing whitespace | `" Hyderabad "` instead of `"Hyderabad"` |
| 2 | Inconsistent text formatting | Mixed uppercase and lowercase loan types |
| 3 | Missing identifiers | Null or blank customer_id |
| 4 | Duplicate records | Repeated loan_id |
| 5 | Invalid dates | Incorrect date_of_birth or loan_date |
| 6 | Invalid numeric values | Negative loan amount |
| 7 | Invalid interest rates | Negative or unrealistic interest rate |
| 8 | Invalid loan tenure | Zero or negative tenure |
| 9 | Invalid EMI values | Zero or negative EMI amount |
| 10 | Invalid repayment dates | Incorrect due_date or payment_date |
| 11 | Invalid repayment amounts | Negative paid_amount |
| 12 | Invalid repayment status | Unrecognized payment status |
| 13 | Invalid collection dates | Incorrect contact_date |
| 14 | Invalid collection outcomes | Unrecognized collection outcome |
| 15 | Missing relationships | Loan references a missing customer |
| 16 | Missing relationships | Repayment references a missing loan |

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

#### A. Customers Validation

| Rule ID | Dimension | Rule | Treatment |
|---|---|---|---|
| CUS-01 | Completeness | customer_id must not be empty | Reject |
| CUS-02 | Completeness | customer_name must not be empty | Reject |
| CUS-03 | Completeness | branch must not be empty | Reject |
| CUS-04 | Validity | date_of_birth must be valid | Reject |
| CUS-05 | Validity | customer age must be reasonable | Reject |
| CUS-06 | Validity | email must follow a valid format, when provided | Reject |
| CUS-07 | Uniqueness | customer_id must be unique | Reject duplicates |
| CUS-08 | Standardization | Trim customer names and text fields | Fix |
| CUS-09 | Standardization | Standardize branch and customer category values | Fix |

#### B. Loans Validation

| Rule ID | Dimension | Rule | Treatment |
|---|---|---|---|
| LON-01 | Completeness | loan_id must not be empty | Reject |
| LON-02 | Completeness | customer_id must not be empty | Reject |
| LON-03 | Validity | loan_date must be valid | Reject |
| LON-04 | Business validity | loan_amount must be greater than zero | Reject |
| LON-05 | Business validity | interest_rate must be within the accepted business range | Reject |
| LON-06 | Business validity | loan_tenure must be greater than zero | Reject |
| LON-07 | Business validity | EMI amount must be greater than zero | Reject |
| LON-08 | Validity | loan_type must be a recognized category | Reject |
| LON-09 | Validity | loan_status must be a recognized status | Reject |
| LON-10 | Uniqueness | loan_id must be unique | Reject duplicates |
| LON-11 | Referential integrity | customer_id must exist in valid customer records | Reject |
| LON-12 | Standardization | Trim and standardize loan type, branch, and status | Fix |

#### C. Repayments Validation

| Rule ID | Dimension | Rule | Treatment |
|---|---|---|---|
| REP-01 | Completeness | repayment_id must not be empty | Reject |
| REP-02 | Completeness | loan_id must not be empty | Reject |
| REP-03 | Validity | due_date must be valid | Reject |
| REP-04 | Validity | payment_date must be valid when provided | Reject |
| REP-05 | Business validity | EMI due amount must be greater than zero | Reject |
| REP-06 | Business validity | paid_amount must not be negative | Reject |
| REP-07 | Business validity | paid_amount must not exceed the allowed repayment amount | Reject or investigate according to business rules |
| REP-08 | Validity | payment_status must be a recognized category | Reject |
| REP-09 | Business validity | Payment date must not be earlier than the due date when classified as late payment | Validate |
| REP-10 | Uniqueness | repayment_id must be unique | Reject duplicates |
| REP-11 | Referential integrity | loan_id must exist in valid loan records | Reject |
| REP-12 | Standardization | Standardize payment status values | Fix |

#### D. Collections Validation

| Rule ID | Dimension | Rule | Treatment |
|---|---|---|---|
| COL-01 | Completeness | collection_id must not be empty | Reject |
| COL-02 | Completeness | loan_id must not be empty | Reject |
| COL-03 | Completeness | collection_agent_id must not be empty | Reject |
| COL-04 | Validity | contact_date must be valid | Reject |
| COL-05 | Validity | collection outcome must be a recognized category | Reject |
| COL-06 | Business validity | collection amount must not be negative, if provided | Reject |
| COL-07 | Referential integrity | loan_id must exist in valid loan records | Reject |
| COL-08 | Uniqueness | collection_id must be unique | Reject duplicates |
| COL-09 | Standardization | Trim and standardize collection outcomes | Fix |
| COL-10 | Standardization | Standardize collection agent and branch values | Fix |

### Gold: Business-Ready Data

The Gold layer contains aggregated tables used for banking analytics and dashboard development.

| Rule ID | Rule | Treatment |
|---|---|---|
| GLD-01 | Portfolio summaries use valid loan records | Aggregate |
| GLD-02 | Loan counts and disbursed amounts are grouped by month, branch, and loan type | Aggregate |
| GLD-03 | Repayment performance uses validated repayment records | Aggregate |
| GLD-04 | Paid-on-time, paid-late, partial, and overdue EMI counts are calculated consistently | Aggregate |
| GLD-05 | Overdue aging is calculated using the defined reporting date | Validate |
| GLD-06 | Overdue aging buckets are assigned consistently | Classify |
| GLD-07 | Collection performance uses valid collection records | Aggregate |
| GLD-08 | On-time rate handles zero denominators | Validate |
| GLD-09 | Collection efficiency handles zero denominators | Validate |
| GLD-10 | Gold loan totals are reconciled against Silver | Reconcile |
| GLD-11 | Gold repayment totals are reconciled against Silver | Reconcile |
| GLD-12 | Gold overdue amounts are reconciled against unpaid repayment amounts | Reconcile |
| GLD-13 | Gold collection totals are reconciled against Silver | Reconcile |

##
