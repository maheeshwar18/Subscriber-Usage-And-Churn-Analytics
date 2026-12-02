from pyspark.sql import functions as F
from pyspark.sql.window import Window


# Valid churn reasons
VALID_CHURN_REASONS = [
    "PRICE",
    "NETWORK",
    "COMPETITOR",
    "SERVICE",
    "OTHER"
]


# Clean text columns
def clean_text(df, columns):
    for column in columns:
        df = df.withColumn(
            column,
            F.trim(F.col(column))
        )
    return df


# Safe date conversion
def to_date_safe(df, column):
    return df.withColumn(
        column,
        F.expr(f"try_cast(`{column}` AS DATE)")
    )


# Safe timestamp conversion
def to_timestamp_safe(df, column):
    return df.withColumn(
        column,
        F.expr(f"try_cast(`{column}` AS TIMESTAMP)")
    )


# Safe number conversion
def to_number_safe(df, column, data_type="DOUBLE"):
    return df.withColumn(
        column,
        F.expr(f"try_cast(`{column}` AS {data_type})")
    )


# Add duplicate count using business key
def add_duplicate_rule(df, key):

    window_spec = Window.partitionBy(key)

    return df.withColumn(
        "duplicate_count",
        F.count("*").over(window_spec)
    )


# Add validation reasons and record status
def add_validation(df, rules):

    reason_columns = [
        F.when(condition, F.lit(reason))
        for reason, condition in rules
    ]

    df = df.withColumn(
        "validation_reason",
        F.concat_ws(";", *reason_columns)
    )

    return df.withColumn(
        "record_status",
        F.when(
            F.col("validation_reason") == "",
            "VALID"
        ).otherwise("REJECTED")
    )


# Add rejected timestamp
def add_rejection_metadata(df):

    return df.withColumn(
        "rejected_timestamp",
        F.current_timestamp()
    )
