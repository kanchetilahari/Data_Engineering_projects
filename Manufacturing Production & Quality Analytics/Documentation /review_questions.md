# Project Review Questions and Answers

Answers to eight important technical review questions from the Manufacturing Production & Quality Analytics Platform, written in the context of this project using Azure Databricks, PySpark, Delta Lake, and Lakeflow Spark Declarative Pipelines.

---

## 1. Why do we preserve raw manufacturing data in Bronze instead of cleaning the source immediately?

The Bronze layer stores the original manufacturing production and quality data received from the source files. Preserving raw data is important because:

- **Traceability:** Cleaned records in Silver can be compared with their original Bronze records.
- **Reprocessability:** If a cleaning rule is incorrect, we can update the rule and process the Bronze data again.
- **Auditability:** We can identify which production records were changed, rejected, or retained.
- **Data protection:** Original source values remain available without permanent modification.
- **Flexibility:** New business rules can be applied without uploading the source files again.

If we clean the source immediately, the original values may be lost, making it difficult to investigate data-quality problems.

---

## 2. What is the difference between a data-quality flag and rejecting a production record?

| | Flag | Reject / Exclude |
|---|---|---|
| What happens | The record is retained and marked as suspicious | The record is separated from the clean dataset |
| Use when | A value needs further investigation | A record violates a defined rejection rule |
| Example | Negative downtime or invalid temperature | Duplicate production record |
| Risk | Suspicious records may enter reports if not filtered | Valid records may be lost if rules are too strict |
| Reversible | Yes | Yes, because Bronze data is preserved |

In this project, data validation is performed in the Silver layer. Clean records are stored in `silver_production_clean`, while rejected records are stored in `silver_production_rejected`.

Quality records can also be processed separately using clean and rejected quality tables.

The actual rejection conditions should follow the implemented SQL and pipeline logic.

---

## 3. Why is selecting the correct duplicate key important in manufacturing data?

A manufacturing dataset may contain multiple records for the same machine because a machine can produce different products or multiple production batches.

For example, the same machine may produce:

- Product A – Morning Shift
- Product B – Evening Shift
- Product C – Night Shift

Therefore, using only the machine ID as a duplicate key could incorrectly remove valid production records.

Duplicate detection should use the actual production-level identifier or a combination of columns that uniquely identifies a production event.

Possible fields include:

- Production ID
- Machine ID
- Product ID
- Production date
- Shift
- Batch ID

Exact duplicates and business-level duplicates should be checked separately.

**Important:** The final duplicate key must be confirmed using the actual dataset columns and manufacturing business requirements.

---

## 4. How would you investigate an invalid production quantity, defect quantity, or negative downtime?

The investigation process includes:

1. **Identify:** Find the suspicious production records in the Silver layer.
2. **Compare:** Check the corresponding original records in Bronze.
3. **Validate production quantity:** Check whether production quantity is greater than zero.
4. **Validate defect quantity:** Check whether defect quantity is non-negative and does not exceed production quantity.
5. **Check downtime:** Investigate whether negative
