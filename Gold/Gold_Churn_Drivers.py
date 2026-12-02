from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# GOLD 4: CHURN DRIVERS

@dp.materialized_view(name="gold_churn_drivers")
def gold_churn_drivers():

    subscribers = spark.read.table("silver_subscribers")
    plans = spark.read.table("silver_plans")
    usage = spark.read.table("silver_usage")
    tickets = spark.read.table("silver_tickets")

    # STEP 1: Aggregate usage per subscriber
    usage_summary = usage.groupBy(
        "subscriber_id"
    ).agg(
        F.avg("dropped_calls").alias("avg_dropped_calls"),
        F.avg("bill_amount").alias("avg_monthly_bill")
    )

    # STEP 2: Aggregate tickets per subscriber
    ticket_summary = tickets.groupBy(
        "subscriber_id"
    ).agg(
        F.count("*").alias("ticket_count"),

        F.sum(
            F.when(
                F.col("ticket_status").isin("OPEN", "ESCALATED"),
                1
            ).otherwise(0)
        ).alias("unresolved_tickets")
    )

    # STEP 3: Join subscribers with plans
    df = subscribers.join(
        plans.select(
            "plan_id",
            "plan_type"
        ),
        on="plan_id",
        how="left"
    )

    # Replace missing plan type
    df = df.withColumn(
        "plan_type",
        F.coalesce(F.col("plan_type"), F.lit("UNKNOWN"))
    )

    # STEP 4: Join subscriber usage
    df = df.join(
        usage_summary,
        on="subscriber_id",
        how="left"
    )

    # STEP 5: Join subscriber tickets
    df = df.join(
        ticket_summary,
        on="subscriber_id",
        how="left"
    )

    # Replace missing ticket values
    df = (
        df
        .withColumn(
            "ticket_count",
            F.coalesce(F.col("ticket_count"), F.lit(0))
        )
        .withColumn(
            "unresolved_tickets",
            F.coalesce(F.col("unresolved_tickets"), F.lit(0))
        )
    )

    # STEP 6: Create ticket bands
    df = df.withColumn(
        "ticket_band",
        F.when(
            F.col("ticket_count") == 0,
            "NO_TICKETS"
        )
        .when(
            F.col("ticket_count") <= 2,
            "1_TO_2_TICKETS"
        )
        .otherwise("3_OR_MORE_TICKETS")
    )

    # STEP 7: Create network bands
    df = df.withColumn(
        "network_band",
        F.when(
            F.col("avg_dropped_calls").isNull(),
            "NO_USAGE"
        )
        .when(
            F.col("avg_dropped_calls") <= 2,
            "GOOD"
        )
        .when(
            F.col("avg_dropped_calls") <= 4,
            "FAIR"
        )
        .otherwise("POOR")
    )

    # STEP 8: Group by churn drivers
    result = df.groupBy(
        "plan_type",
        "ticket_band",
        "network_band"
    ).agg(
        F.count("*").alias("total_subscribers"),

        F.sum(
            F.when(
                F.col("subscriber_status") == "CHURNED",
                1
            ).otherwise(0)
        ).alias("churned_subscribers"),

        F.sum("unresolved_tickets").alias("unresolved_tickets"),

        F.round(
            F.avg("avg_monthly_bill"),
            2
        ).alias("avg_monthly_bill")
    )

    # STEP 9: Calculate churn rate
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
