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



@dp.materialized_view(name="silver_customers_validated")
def silver_customers_validated():


    df = spark.read.table("bronze_customers")


    df = clean_text(
        df,
        [
            "customer_id",
            "customer_name",
            "gender",
            "city",
            "employment_type"
        ]
    )


    df = (
        df
        .withColumn("customer_name", F.initcap("customer_name"))
        .withColumn("gender", F.upper("gender"))
        .withColumn("city", F.initcap("city"))
        .withColumn("employment_type", F.upper("employment_type"))
    )


    df = to_date_safe(df, "date_of_birth", "yyyy-MM-dd")
    df = to_date_safe(df, "registration_date", "yyyy-MM-dd")
    df = to_number_safe(df, "monthly_income", "double")
    df = to_number_safe(df, "credit_score", "int")


    df = add_duplicate_rule(df, "customer_id")


    rules = [
        (
            F.col("customer_id").isNotNull() &
            (F.col("customer_id") != ""),
            "MISSING_CUSTOMER_ID"
        ),
        (
            F.col("customer_name").isNotNull() &
            (F.col("customer_name") != ""),
            "MISSING_CUSTOMER_NAME"
        ),
        (
            F.col("gender").isin("MALE", "FEMALE", "OTHER"),
            "INVALID_GENDER"
        ),
        (
            F.col("date_of_birth").isNotNull() &
            (F.col("date_of_birth") <= F.current_date()),
            "INVALID_DATE_OF_BIRTH"
        ),
        (
            F.col("employment_type").isin(
                "SALARIED",
                "SELF_EMPLOYED",
                "BUSINESS",
                "RETIRED"
            ),
            "INVALID_EMPLOYMENT_TYPE"
        ),
        (
            F.col("monthly_income").isNotNull() &
            (F.col("monthly_income") >= 0),
            "INVALID_MONTHLY_INCOME"
        ),
        (
            F.col("credit_score").between(300, 900),
            "INVALID_CREDIT_SCORE"
        ),
        (
            F.col("registration_date").isNotNull(),
            "INVALID_REGISTRATION_DATE"
        ),
        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_CUSTOMER_ID"
        )
    ]


    return add_validation(df, rules)

@dp.materialized_view(name="silver_customers")
def silver_customers():
    return (
        spark.read.table("silver_customers_validated")
        .filter(F.col("record_status") == "VALID")
        .drop(
            "record_status",
            "validation_reason",
            "duplicate_count"
        )
    )

@dp.materialized_view(name="silver_customers_rejected")
def silver_customers_rejected():


    df = (
        spark.read.table("silver_customers_validated")
        .filter(F.col("record_status") == "REJECTED")
    )


    return add_rejection_metadata(df)
