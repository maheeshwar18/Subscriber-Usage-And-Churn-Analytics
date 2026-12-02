from pyspark import pipelines as dp
from pyspark.sql.functions import current_timestamp, col

# Source volume path
SOURCE_PATH = "/Volumes/telecom/telecom_schema/landing"

# Read CSV files using Auto Loader
def read_csv(file_name):

    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("inferColumnTypes", "false")
        .option("pathGlobFilter", file_name)
        .load(SOURCE_PATH)
    )


# Add Bronze metadata
def add_bronze_metadata(df):

    return (
        df
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("source_file_name", col("_metadata.file_path"))
    )


# Bronze streaming tables

@dp.table(name="bronze_plans")
def bronze_plans():
    return add_bronze_metadata(read_csv("plans.csv"))


@dp.table(name="bronze_subscribers")
def bronze_subscribers():
    return add_bronze_metadata(read_csv("subscribers.csv"))


@dp.table(name="bronze_usage")
def bronze_usage():
    return add_bronze_metadata(read_csv("usage.csv"))


@dp.table(name="bronze_tickets")
def bronze_tickets():
    return add_bronze_metadata(read_csv("tickets.csv"))
