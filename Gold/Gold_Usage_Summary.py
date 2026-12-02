from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# GOLD 2: USAGE SUMMARY

@dp.materialized_view(name="gold_usage_summary")
def gold_usage_summary():

    usage = spark.read.table("silver_usage")
    subscribers = spark.read.table("silver_subscribers")
    plans = spark.read.table("silver_plans")

    # Join usage with subscribers
    df = usage.join(
        subscribers.select(
            "subscriber_id",
            "region",
            "plan_id"
        ),
        on="subscriber_id",
        how="left"
    )

    # Join with plans
    df = df.join(
        plans.select(
            "plan_id",
            "plan_type"
        ),
        on="plan_id",
        how="left"
    )

    # Replace missing values
    df = (
        df
        .withColumn(
            "region",
            F.coalesce(F.col("region"), F.lit("UNKNOWN"))
        )
        .withColumn(
            "plan_type",
            F.coalesce(F.col("plan_type"), F.lit("UNKNOWN"))
        )
    )

    # Aggregate usage metrics
    result = df.groupBy(
        "usage_month",
        "region",
        "plan_type"
    ).agg(
        F.count("*").alias("usage_subscribers"),

        F.sum("data_used_gb").alias("total_data_gb"),

        F.sum("voice_minutes").alias("total_voice_minutes"),

        F.sum("sms_count").alias("total_sms"),

        F.sum("dropped_calls").alias("total_dropped_calls"),

        F.sum("bill_amount").alias("total_revenue")
    )

    # Calculate average revenue per subscriber
    result = result.withColumn(
        "avg_revenue_per_subscriber",
        F.when(
            F.col("usage_subscribers") > 0,
            F.round(
                F.col("total_revenue") /
                F.col("usage_subscribers"),
                2
            )
        ).otherwise(0)
    )

    # Calculate average data per subscriber
    result = result.withColumn(
        "avg_data_gb_per_subscriber",
        F.when(
            F.col("usage_subscribers") > 0,
            F.round(
                F.col("total_data_gb") /
                F.col("usage_subscribers"),
                2
            )
        ).otherwise(0)
    )

    return result
