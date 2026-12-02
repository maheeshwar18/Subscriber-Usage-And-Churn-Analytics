from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# GOLD 1: CHURN SUMMARY

@dp.materialized_view(name="gold_churn_summary")
def gold_churn_summary():

    subscribers = spark.read.table("silver_subscribers")
    plans = spark.read.table("silver_plans")

    # Join subscribers with plans
    df = subscribers.join(
        plans.select(
            "plan_id",
            "plan_name",
            "plan_type"
        ),
        on="plan_id",
        how="left"
    )

    # Replace missing plan details
    df = (
        df
        .withColumn(
            "plan_name",
            F.coalesce(F.col("plan_name"), F.lit("UNKNOWN"))
        )
        .withColumn(
            "plan_type",
            F.coalesce(F.col("plan_type"), F.lit("UNKNOWN"))
        )
    )

    # Group and calculate metrics
    result = df.groupBy(
        "region",
        "plan_type",
        "plan_name"
    ).agg(
        F.count("*").alias("total_subscribers"),

        F.sum(
            F.when(F.col("subscriber_status") == "ACTIVE", 1).otherwise(0)
        ).alias("active_subscribers"),

        F.sum(
            F.when(F.col("subscriber_status") == "CHURNED", 1).otherwise(0)
        ).alias("churned_subscribers"),

        F.sum(
            F.when(F.col("churn_reason") == "PRICE", 1).otherwise(0)
        ).alias("churned_by_price"),

        F.sum(
            F.when(F.col("churn_reason") == "NETWORK", 1).otherwise(0)
        ).alias("churned_by_network"),

        F.sum(
            F.when(F.col("churn_reason") == "COMPETITOR", 1).otherwise(0)
        ).alias("churned_by_competitor"),

        F.sum(
            F.when(F.col("churn_reason") == "SERVICE", 1).otherwise(0)
        ).alias("churned_by_service"),

        F.sum(
            F.when(F.col("churn_reason") == "RELOCATION", 1).otherwise(0)
        ).alias("churned_by_relocation")
    )

    # Calculate churn rate
    result = result.withColumn(
        "churn_rate_percentage",
        F.when(
            F.col("total_subscribers") > 0,
            F.round(
                F.col("churned_subscribers") /
                F.col("total_subscribers") * 100,
                2
            )
        ).otherwise(0)
    )

    return result
