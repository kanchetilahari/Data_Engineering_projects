# Project Review Questions and Answers

Answers to eight important technical review questions from the **Manufacturing Production & Quality Analytics Platform**, built using Lakeflow Spark Declarative Pipelines on Azure Databricks.

---

## 1. Why do we preserve raw manufacturing data in Bronze instead of cleaning the source immediately?

The Bronze layer stores the original manufacturing data received from the four source CSV files:

- `machines.csv`
- `production.csv`
- `quality_inspections.csv`
- `machine_downtime.csv`

Preserving raw data is important because:

- **Traceability:** Cleaned records in Silver can be compared with their original Bronze records.
- **Reprocessability:** If a cleaning rule is incorrect, we can update the rule and process Bronze data again.
- **Auditability:** We can identify which records were retained or rejected.
- **Data protection:** Original source values remain available without permanent modification.
- **Flexibility:** New business rules can be applied without uploading the source files again.

If we clean the source immediately, original values may be lost, making it difficult to investigate manufacturing data-quality problems.

---

## 2. What is the difference between a data-quality flag and rejecting a manufacturing record?

| | Flag | Reject / Exclude |
|---|---|---|
| What happens | The record is retained and marked as suspicious | The record is separated from the clean dataset |
| Use when | A value needs further investigation | A record violates a defined rejection rule |
| Example | A machine has unusually high downtime | Negative production quantity |
| Risk | Suspicious records may enter reports if not filtered | Valid records may be lost if rules are too strict |
| Reversible | Yes | Yes, because Bronze data is preserved |

In this project, validation is performed in the Silver layer.

Clean records are stored in the Silver valid tables, such as `silver_production`, while rejected records are stored separately in `silver_production_rejected`.

The same approach is followed for machines, quality inspections, and machine downtime.

The current implementation uses strict validation: records that fail one or more implemented validation rules are rejected.

---

## 3. Why is selecting the correct duplicate key important in manufacturing data?

Each manufacturing dataset contains a business identifier that should uniquely identify its records.

For example:

- Machines – `machine_id`
- Production – `production_id`
- Quality Inspections – `inspection_id`
- Machine Downtime – `downtime_id`

Using the correct business key is important because multiple records may legitimately refer to the same machine.

For example, machine M101 may produce several batches on different dates. Therefore, using only `machine_id` as a production duplicate key could incorrectly identify valid production records as duplicates.

Duplicate detection should use the appropriate record-level identifier.

In this project, the current validation logic checks the uniqueness of the corresponding business key.

**Important:** The current implementation rejects every record belonging to a duplicated business key, not just the later occurrence.

---

## 4. How would you investigate negative production quantities, invalid inspection values, or incorrect downtime records?

The investigation process includes:

1. **Identify:** Find records that failed Silver validation.
2. **Compare:** Check the corresponding original records in Bronze.
3. **Production validation:** Verify that units produced, ideal units, planned minutes, run minutes, and downtime minutes are nonnegative.
4. **Quality validation:** Check whether defective units are less than or equal to inspected units and whether good plus defective units equal inspected units.
5. **Downtime validation:** Check that downtime end time is later than downtime start time and that downtime minutes are nonnegative.
6. **Document:** Record the reason for rejecting each record.
7. **Update:** Change validation rules only when the business requirement supports the change.

Example SQL to investigate rejected production records:

```sql
SELECT
    production_id,
    machine_id,
    units_produced,
    validation_reason,
    record_status
FROM manufacturing.default.silver_production_rejected;
```

Example SQL to investigate rejected quality inspection records
