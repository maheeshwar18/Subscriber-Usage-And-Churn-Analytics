from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from Silver_standardization import (
    VALID_CHURN_REASONS,
    clean_text,
    to_date_safe,
    to_number_safe,
    add_duplicate_rule,
    add_validation,
    add_rejection_metadata
)
# USAGE: Validated staging table

@dp.materialized_view(name="silver_usage_validated")
def silver_usage_validated():

    df = spark.read.table("bronze_usage")

    # Clean text
    df = clean_text(df, [
        "usage_id",
        "subscriber_id"
    ])

    # Convert date
    df = to_date_safe(df, "usage_month")

    # Convert numeric columns
    df = to_number_safe(df, "data_used_gb", "DOUBLE")
    df = to_number_safe(df, "voice_minutes", "DOUBLE")
    df = to_number_safe(df, "sms_count", "INT")
    df = to_number_safe(df, "dropped_calls", "INT")
    df = to_number_safe(df, "bill_amount", "DOUBLE")

    # Duplicate detection
    df = add_duplicate_rule(df, "usage_id")

    # Validation rules
    rules = [
        ("MISSING_USAGE_ID",
         F.col("usage_id").isNull() | (F.col("usage_id") == "")),

        ("MISSING_SUBSCRIBER_ID",
         F.col("subscriber_id").isNull() | (F.col("subscriber_id") == "")),

        ("INVALID_USAGE_MONTH",
         F.col("usage_month").isNull()),

        ("INVALID_DATA_USED",
         F.col("data_used_gb").isNull() | (F.col("data_used_gb") < 0)),

        ("INVALID_VOICE_MINUTES",
         F.col("voice_minutes").isNull() | (F.col("voice_minutes") < 0)),

        ("INVALID_SMS_COUNT",
         F.col("sms_count").isNull() | (F.col("sms_count") < 0)),

        ("INVALID_DROPPED_CALLS",
         F.col("dropped_calls").isNull() | (F.col("dropped_calls") < 0)),

        ("INVALID_BILL_AMOUNT",
         F.col("bill_amount").isNull() | (F.col("bill_amount") < 0)),

        ("DUPLICATE_USAGE_ID",
         F.col("duplicate_count") > 1)
    ]

    df = add_validation(df, rules)

    return df


# USAGE: Valid records

@dp.materialized_view(name="silver_usage")
def silver_usage():

    return (
        spark.read.table("silver_usage_validated")
        .filter(F.col("record_status") == "VALID")
    )


# USAGE: Rejected records

@dp.materialized_view(name="silver_usage_rejected")
def silver_usage_rejected():

    return add_rejection_metadata(
        spark.read.table("silver_usage_validated")
        .filter(F.col("record_status") == "REJECTED")
    )
