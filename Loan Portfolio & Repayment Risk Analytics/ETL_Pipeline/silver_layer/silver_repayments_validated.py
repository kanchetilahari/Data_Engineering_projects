from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def clean_text(df, columns):

    """Trim leading/trailing whitespace on the given string columns."""

    for column in columns:
        df = df.withColumn(column, F.trim(F.col(column)))

    return df



def to_date_safe(df, column, fmt):

    """Convert a string column to date; unparseable values become null."""

    return df.withColumn(column, F.to_date(F.col(column), fmt))


def to_number_safe(df, column, dtype):

    """Convert a string column to a numeric type; invalid values become null."""

    return df.withColumn(column, F.col(column).cast(dtype))



def add_duplicate_rule(df, key):

    """Add duplicate_count = number of rows sharing the same key."""

    return df.withColumn(
        "duplicate_count",
        F.count(F.lit(1)).over(Window.partitionBy(key))
    )



def add_validation(df, rules):

    """Add record_status (VALID/REJECTED) and validation_reason from
    (condition, reason) pairs. A null condition counts as a violation."""

    reason_cols = [
        F.when(F.coalesce(condition, F.lit(False)), F.lit(None)).otherwise(F.lit(reason))
        for condition, reason in rules
    ]

    return (
        df
        .withColumn("validation_reason", F.concat_ws("; ", *reason_cols))
        .withColumn(
            "record_status",
            F.when(F.col("validation_reason") == "", F.lit("VALID"))
            .otherwise(F.lit("REJECTED"))
        )
    )



def add_rejection_metadata(df):

    """Stamp rejected rows with a rejection timestamp."""

    return df.withColumn("rejection_timestamp", F.current_timestamp())



@dp.materialized_view(name="silver_repayments_validated")
def silver_repayments_validated():


    df = spark.read.table("bronze_repayments")


    df = clean_text(
        df,
        [
            "repayment_id",
            "loan_id",
            "payment_mode",
            "repayment_status"
        ]
    )


    df = (
        df
        .withColumn("payment_mode", F.upper("payment_mode"))
        .withColumn("repayment_status", F.upper("repayment_status"))
    )


    df = to_date_safe(df, "due_date", "yyyy-MM-dd")
    df = to_date_safe(df, "payment_date", "yyyy-MM-dd")


    df = to_number_safe(df, "emi_number", "int")


    for column_name in [
        "emi_amount",
        "amount_paid"
    ]:


        df = to_number_safe(df, column_name, "double")


    df = add_duplicate_rule(df, "repayment_id")


    rules = [
        (
            F.col("repayment_id").isNotNull() &
            (F.col("repayment_id") != ""),
            "MISSING_REPAYMENT_ID"
        ),
        (
            F.col("loan_id").isNotNull() &
            (F.col("loan_id") != ""),
            "MISSING_LOAN_ID"
        ),
        (
            F.col("emi_number").isNotNull() &
            (F.col("emi_number") > 0),
            "INVALID_EMI_NUMBER"
        ),
        (
            F.col("due_date").isNotNull(),
            "INVALID_DUE_DATE"
        ),
        (
            F.col("emi_amount").isNotNull() &
            (F.col("emi_amount") > 0),
            "INVALID_EMI_AMOUNT"
        ),
        (
            F.col("amount_paid").isNotNull() &
            (F.col("amount_paid") >= 0),
            "INVALID_PAID_AMOUNT"
        ),
        (
            F.col("amount_paid") <= F.col("emi_amount"),
            "AMOUNT_EXCEEDS_EMI"
        ),
        (
            F.col("repayment_status").isin(
                "PAID",
                "LATE",
                "PARTIAL",
                "OVERDUE"
            ),
            "INVALID_REPAYMENT_STATUS"
        ),
        (
            (
                (F.col("repayment_status") == "PAID") &
                F.col("payment_date").isNotNull() &
                (F.col("payment_date") <= F.col("due_date")) &
                (F.col("amount_paid") == F.col("emi_amount"))
            ) |
            (
                (F.col("repayment_status") == "LATE") &
                F.col("payment_date").isNotNull() &
                (F.col("payment_date") > F.col("due_date")) &
                (F.col("amount_paid") == F.col("emi_amount"))
            ) |
            (
                (F.col("repayment_status") == "PARTIAL") &
                F.col("payment_date").isNotNull() &
                (F.col("amount_paid") > 0) &
                (F.col("amount_paid") < F.col("emi_amount"))
            ) |
            (
                (F.col("repayment_status") == "OVERDUE") &
                F.col("payment_date").isNull() &
                (F.col("amount_paid") == 0)
            ),
            "REPAYMENT_STATUS_MISMATCH"
        ),
        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_REPAYMENT_ID"
        )
    ]


    return add_validation(df, rules)




@dp.materialized_view(name="silver_repayments")
def silver_repayments():


    return (
        spark.read.table("silver_repayments_validated")
        .filter(F.col("record_status") == "VALID")
        .drop(
            "record_status",
            "validation_reason",
            "duplicate_count"
        )
    )




@dp.materialized_view(name="silver_repayments_rejected")
def silver_repayments_rejected():


    df = (
        spark.read.table("silver_repayments_validated")
        .filter(F.col("record_status") == "REJECTED")
    )


    return add_rejection_metadata(df)

