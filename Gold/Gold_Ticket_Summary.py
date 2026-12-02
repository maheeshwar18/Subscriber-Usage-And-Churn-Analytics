from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# GOLD 3: TICKET SUMMARY

@dp.materialized_view(name="gold_ticket_summary")
def gold_ticket_summary():

    tickets = spark.read.table("silver_tickets")
    subscribers = spark.read.table("silver_subscribers")

    # Join tickets with subscribers
    df = tickets.join(
        subscribers.select(
            "subscriber_id",
            "region"
        ),
        on="subscriber_id",
        how="left"
    )

    # Replace missing region
    df = df.withColumn(
        "region",
        F.coalesce(F.col("region"), F.lit("UNKNOWN"))
    )

    # Extract created month
    df = df.withColumn(
        "created_month",
        F.date_trunc("month", F.col("created_date"))
    )

    # Aggregate ticket metrics
    result = df.groupBy(
        "created_month",
        "region",
        "category"
    ).agg(
        F.count("*").alias("total_tickets"),

        F.countDistinct("subscriber_id").alias(
            "subscribers_with_tickets"
        ),

        F.sum(
            F.when(F.col("ticket_status") == "RESOLVED", 1).otherwise(0)
        ).alias("resolved_tickets"),

        F.sum(
            F.when(F.col("ticket_status") == "OPEN", 1).otherwise(0)
        ).alias("open_tickets"),

        F.sum(
            F.when(F.col("ticket_status") == "ESCALATED", 1).otherwise(0)
        ).alias("escalated_tickets"),

        F.sum(
            F.when(F.col("priority") == "HIGH", 1).otherwise(0)
        ).alias("high_priority_tickets"),

        F.sum(
            F.when(
                F.col("ticket_status") == "RESOLVED",
                F.col("resolution_hours")
            ).otherwise(0)
        ).alias("total_resolution_hours")
    )

    # Calculate average resolution hours
    result = result.withColumn(
        "avg_resolution_hours",
        F.when(
            F.col("resolved_tickets") > 0,
            F.round(
                F.col("total_resolution_hours") /
                F.col("resolved_tickets"),
                2
            )
        ).otherwise(0)
    )

    return result
