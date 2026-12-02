from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from Silver_standardization import (
    VALID_CHURN_REASONS,
    clean_text,
    to_date_safe,
    add_duplicate_rule,
    add_validation,
    add_rejection_metadata
)

# SUBSCRIBERS: Validated staging table

@dp.materialized_view(name="silver_subscribers_validated")
def silver_subscribers_validated():

    df = spark.read.table("bronze_subscribers")

    # Clean text
    df = clean_text(df, [
        "subscriber_id",
        "subscriber_name",
        "gender",
        "region",
        "plan_id",
        "subscriber_status",
        "churn_reason"
    ])

    # Standardize text
    df = df.withColumn("subscriber_name", F.initcap("subscriber_name"))
    df = df.withColumn("region", F.initcap("region"))
    df = df.withColumn("gender", F.upper("gender"))
    df = df.withColumn("subscriber_status", F.upper("subscriber_status"))
    df = df.withColumn("churn_reason", F.upper("churn_reason"))

    # Convert dates
    df = to_date_safe(df, "activation_date")
    df = to_date_safe(df, "churn_date")

    # Duplicate detection
    df = add_duplicate_rule(df, "subscriber_id")

    # Validation rules
    rules = [
        ("MISSING_SUBSCRIBER_ID",
         F.col("subscriber_id").isNull() | (F.col("subscriber_id") == "")),

        ("MISSING_SUBSCRIBER_NAME",
         F.col("subscriber_name").isNull() | (F.col("subscriber_name") == "")),

        ("INVALID_GENDER",
         ~F.col("gender").isin("MALE", "FEMALE", "OTHER")),

        ("MISSING_REGION",
         F.col("region").isNull() | (F.col("region") == "")),

        ("MISSING_PLAN_ID",
         F.col("plan_id").isNull() | (F.col("plan_id") == "")),

        ("INVALID_ACTIVATION_DATE",
         F.col("activation_date").isNull() |
         (F.col("activation_date") > F.current_date())),

        ("INVALID_SUBSCRIBER_STATUS",
         ~F.col("subscriber_status").isin("ACTIVE", "CHURNED")),

        ("CHURN_STATUS_MISMATCH",
         ~(
             (
                 (F.col("subscriber_status") == "CHURNED") &
                 F.col("churn_date").isNotNull() &
                 (F.col("churn_date") >= F.col("activation_date"))
             ) |
             (
                 (F.col("subscriber_status") == "ACTIVE") &
                 F.col("churn_date").isNull()
             )
         )),

        ("INVALID_CHURN_REASON",
         F.col("churn_reason").isNotNull() &
         (F.col("churn_reason") != "") &
         (~F.col("churn_reason").isin(*VALID_CHURN_REASONS))),

        ("DUPLICATE_SUBSCRIBER_ID",
         F.col("duplicate_count") > 1)
    ]

    df = add_validation(df, rules)

    return df


# SUBSCRIBERS: Valid records

@dp.materialized_view(name="silver_subscribers")
def silver_subscribers():

    return (
        spark.read.table("silver_subscribers_validated")
        .filter(F.col("record_status") == "VALID")
    )


# SUBSCRIBERS: Rejected records

@dp.materialized_view(name="silver_subscribers_rejected")
def silver_subscribers_rejected():

    return add_rejection_metadata(
        spark.read.table("silver_subscribers_validated")
        .filter(F.col("record_status") == "REJECTED")
    )
