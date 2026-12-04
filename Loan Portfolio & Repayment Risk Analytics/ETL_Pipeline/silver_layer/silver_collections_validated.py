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



@dp.materialized_view(name="silver_collections_validated")
def silver_collections_validated():


    df = spark.read.table("bronze_collections")


    df = clean_text(
        df,
        [
            "collection_id",
            "loan_id",
            "contact_channel",
            "agent_id",
            "contact_outcome"
        ]
    )


    df = (
        df
        .withColumn("contact_channel", F.upper("contact_channel"))
        .withColumn("agent_id", F.upper("agent_id"))
        .withColumn("contact_outcome", F.upper("contact_outcome"))
    )


    df = to_date_safe(df, "contact_date", "yyyy-MM-dd")


    df = add_duplicate_rule(df, "collection_id")


    rules = [
        (
            F.col("collection_id").isNotNull() &
            (F.col("collection_id") != ""),
            "MISSING_COLLECTION_ID"
        ),
        (
            F.col("loan_id").isNotNull() &
            (F.col("loan_id") != ""),
            "MISSING_LOAN_ID"
        ),
        (
            F.col("contact_date").isNotNull() &
            (F.col("contact_date") <= F.current_date()),
            "INVALID_CONTACT_DATE"
        ),
        (
            F.col("contact_channel").isin(
                "CALL",
                "SMS",
                "EMAIL",
                "VISIT"
            ),
            "INVALID_CONTACT_CHANNEL"
        ),
        (
            F.col("agent_id").isNotNull() &
            (F.col("agent_id") != ""),
            "MISSING_AGENT_ID"
        ),
        (
            F.col("contact_outcome").isin(
                "PAID",
                "PROMISE_TO_PAY",
                "NO_RESPONSE",
                "DISPUTE",
                "WRONG_NUMBER"
            ),
            "INVALID_CONTACT_OUTCOME"
        ),
        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_COLLECTION_ID"
        )
    ]


    return add_validation(df, rules)




@dp.materialized_view(name="silver_collections")
def silver_collections():


    return (
        spark.read.table("silver_collections_validated")
        .filter(F.col("record_status") == "VALID")
        .drop(
            "record_status",
            "validation_reason",
            "duplicate_count"
        )
    )




@dp.materialized_view(name="silver_collections_rejected")
def silver_collections_rejected():


    df = (
        spark.read.table("silver_collections_validated")
        .filter(F.col("record_status") == "REJECTED")
    )


    return add_rejection_metadata(df)
