from pyspark import pipelines as dp
from pyspark.sql import functions as F

from Silver_standardization import (
    clean_text,
    to_number_safe,
    add_duplicate_rule,
    add_validation,
    add_rejection_metadata
)


# PLANS: Validated staging table

@dp.materialized_view(name="silver_plans_validated")
def silver_plans_validated():

    df = spark.read.table("bronze_plans")

    # Clean text
    df = clean_text(df, [
        "plan_id",
        "plan_name",
        "plan_type"
    ])

    # Standardize text
    df = df.withColumn("plan_name", F.initcap("plan_name"))
    df = df.withColumn("plan_type", F.upper("plan_type"))

    # Convert numeric columns
    df = to_number_safe(df, "monthly_fee", "DOUBLE")
    df = to_number_safe(df, "data_limit_gb", "DOUBLE")
    df = to_number_safe(df, "voice_limit_minutes", "INT")
    df = to_number_safe(df, "contract_months", "INT")

    # Duplicate detection
    df = add_duplicate_rule(df, "plan_id")

    # Validation rules
    rules = [
        ("MISSING_PLAN_ID",
         F.col("plan_id").isNull() | (F.col("plan_id") == "")),

        ("MISSING_PLAN_NAME",
         F.col("plan_name").isNull() | (F.col("plan_name") == "")),

        ("INVALID_PLAN_TYPE",
         ~F.col("plan_type").isin("PREPAID", "POSTPAID")),

        ("INVALID_MONTHLY_FEE",
         F.col("monthly_fee").isNull() | (F.col("monthly_fee") <= 0)),

        ("INVALID_DATA_LIMIT",
         F.col("data_limit_gb").isNull() | (F.col("data_limit_gb") <= 0)),

        ("INVALID_VOICE_LIMIT",
         F.col("voice_limit_minutes").isNull() | (F.col("voice_limit_minutes") < 0)),

        ("INVALID_CONTRACT_MONTHS",
         F.col("contract_months").isNull() | (F.col("contract_months") < 0)),

        ("DUPLICATE_PLAN_ID",
         F.col("duplicate_count") > 1)
    ]

    df = add_validation(df, rules)

    return df


# PLANS: Valid records

@dp.materialized_view(name="silver_plans")
def silver_plans():

    return (
        spark.read.table("silver_plans_validated")
        .filter(F.col("record_status") == "VALID")
    )


# PLANS: Rejected records

@dp.materialized_view(name="silver_plans_rejected")
def silver_plans_rejected():

    return add_rejection_metadata(
        spark.read.table("silver_plans_validated")
        .filter(F.col("record_status") == "REJECTED")
    )
