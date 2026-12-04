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



@dp.materialized_view(name="silver_loans_validated")
def silver_loans_validated():


    df = spark.read.table("bronze_loans")


    df = clean_text(
        df,
        [
            "loan_id",
            "customer_id",
            "branch_id",
            "branch_name",
            "loan_type",
            "loan_status"
        ]
    )


    df = (
        df
        .withColumn("branch_name", F.initcap("branch_name"))
        .withColumn("loan_type", F.upper("loan_type"))
        .withColumn("loan_status", F.upper("loan_status"))
    )


    df = to_date_safe(df, "disbursement_date", "yyyy-MM-dd")


    for column_name in [
        "loan_amount",
        "interest_rate",
        "emi_amount"
    ]:


        df = to_number_safe(df, column_name, "double")


    df = to_number_safe(df, "tenure_months", "int")


    df = add_duplicate_rule(df, "loan_id")


    rules = [
        (
            F.col("loan_id").isNotNull() &
            (F.col("loan_id") != ""),
            "MISSING_LOAN_ID"
        ),
        (
            F.col("customer_id").isNotNull() &
            (F.col("customer_id") != ""),
            "MISSING_CUSTOMER_ID"
        ),
        (
            F.col("branch_id").isNotNull() &
            (F.col("branch_id") != ""),
            "MISSING_BRANCH_ID"
        ),
        (
            F.col("loan_type").isin(
                "HOME",
                "PERSONAL",
                "AUTO",
                "EDUCATION",
                "BUSINESS"
            ),
            "INVALID_LOAN_TYPE"
        ),
        (
            F.col("loan_amount").isNotNull() &
            (F.col("loan_amount") > 0),
            "INVALID_LOAN_AMOUNT"
        ),
        (
            F.col("interest_rate").between(1, 40),
            "INVALID_INTEREST_RATE"
        ),
        (
            F.col("tenure_months").isNotNull() &
            (F.col("tenure_months") > 0),
            "INVALID_TENURE"
        ),
        (
            F.col("emi_amount").isNotNull() &
            (F.col("emi_amount") > 0),
            "INVALID_EMI_AMOUNT"
        ),
        (
            F.col("disbursement_date").isNotNull(),
            "INVALID_DISBURSEMENT_DATE"
        ),
        (
            F.col("loan_status").isin(
                "ACTIVE",
                "CLOSED",
                "DEFAULTED"
            ),
            "INVALID_LOAN_STATUS"
        ),
        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_LOAN_ID"
        )
    ]


    return add_validation(df, rules)




@dp.materialized_view(name="silver_loans")
def silver_loans():


    return (
        spark.read.table("silver_loans_validated")
        .filter(F.col("record_status") == "VALID")
        .drop(
            "record_status",
            "validation_reason",
            "duplicate_count"
        )
    )




@dp.materialized_view(name="silver_loans_rejected")
def silver_loans_rejected():


    df = (
        spark.read.table("silver_loans_validated")
        .filter(F.col("record_status") == "REJECTED")
    )


    return add_rejection_metadata(df)
