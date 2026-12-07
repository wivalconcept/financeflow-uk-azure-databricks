# Databricks notebook source
# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Configure ingestion paths

# COMMAND ----------

customer_source_path = f"{SOURCE_PATH}/customers"

customer_checkpoint_path = (
    f"{CHECKPOINT_PATH}/customers/checkpoint"
)

customer_schema_path = (
    f"{CHECKPOINT_PATH}/customers/schema"
)

customer_target_table = (
    f"{CATALOG_NAME}.{BRONZE_SCHEMA}.customers"
)

print("Source:", customer_source_path)
print("Checkpoint:", customer_checkpoint_path)
print("Schema location:", customer_schema_path)
print("Target table:", customer_target_table)

# COMMAND ----------

# MAGIC %md
# MAGIC Verify Source directory

# COMMAND ----------

display(dbutils.fs.ls(customer_source_path))

# COMMAND ----------

dbutils.fs.mkdirs(customer_checkpoint_path)

dbutils.fs.mkdirs(customer_schema_path)

display(
    dbutils.fs.ls(f"{CHECKPOINT_PATH}/customers")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Defining Customer ingestion schema

# COMMAND ----------

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)

customer_bronze_schema = StructType([
    StructField("CustomerID", StringType(), True),
    StructField("FirstName", StringType(), True),
    StructField("LastName", StringType(), True),
    StructField("Email", StringType(), True),
    StructField("Age", StringType(), True),
    StructField("City", StringType(), True),
    StructField("Country", StringType(), True),
    StructField("CustomerSince", StringType(), True),
    StructField("CustomerSegment", StringType(), True),
    StructField("RiskRating", StringType(), True),
    StructField("CustomerStatus", StringType(), True),
    StructField("LastUpdated", StringType(), True)
])

# COMMAND ----------

# MAGIC %md
# MAGIC Configure Autoloader

# COMMAND ----------

df_customer_stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("header", "true")
    .option("cloudFiles.schemaLocation", customer_schema_path)
    .option("cloudFiles.schemaEvolutionMode", "rescue")
    .option("cloudFiles.includeExistingFiles", "true")
    .option("cloudFiles.useNotifications", "false")
    .option("cloudFiles.useManagedFileEvents", "false")
    .option("recursiveFileLookup", "true")
    .option("pathGlobFilter", "*.csv")
    .option("rescuedDataColumn", "_rescued_data")
    .schema(customer_bronze_schema)
    .load(customer_source_path)
)

df_customer_stream.printSchema()

print("Is streaming:", df_customer_stream.isStreaming)

# COMMAND ----------

# MAGIC %md
# MAGIC Add Metadata and Data lineage

# COMMAND ----------

from pyspark.sql import functions as F

df_customer_bronze = (
    df_customer_stream
    .withColumn(
        "_source_file_name",
        F.col("_metadata.file_name")
    )
    .withColumn(
        "_source_file_path",
        F.col("_metadata.file_path")
    )
    .withColumn(
        "_source_file_size",
        F.col("_metadata.file_size")
    )
    .withColumn(
        "_source_file_modified_at",
        F.col("_metadata.file_modification_time")
    )
    .withColumn(
        "_bronze_ingested_at",
        F.current_timestamp()
    )
)

df_customer_bronze.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Write to bronze delta table

# COMMAND ----------

customer_query = (
    df_customer_bronze.writeStream
    .format("delta")
    .outputMode("append")
    .option(
        "checkpointLocation",
        customer_checkpoint_path
    )
    .trigger(availableNow=True)
    .toTable(customer_target_table)
)

customer_query.awaitTermination()

print("Customer Bronze ingestion completed.")
print("Stream active:", customer_query.isActive)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate written data

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalRecords,
# MAGIC     COUNT(DISTINCT CustomerID) AS UniqueCustomers,
# MAGIC     COUNT(*) - COUNT(DISTINCT CustomerID)
# MAGIC         AS DuplicateRecords,
# MAGIC     COUNT(_rescued_data) AS RescuedRecords
# MAGIC FROM financeflow.bronze.customers;

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect checkpoint files

# COMMAND ----------

display(
    dbutils.fs.ls(customer_checkpoint_path)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect schema tracking

# COMMAND ----------

display(
    dbutils.fs.ls(customer_schema_path)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect streaming injection metrics

# COMMAND ----------

import json

print(
    json.dumps(
        customer_query.lastProgress,
        indent=4,
        default=str
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Examine recent micro batch

# COMMAND ----------

for progress in customer_query.recentProgress:

    print(
        "Batch ID:", progress["batchId"],
        "| Input rows:", progress["numInputRows"],
        "| Duration (ms):",
        progress.get("durationMs", {}).get("triggerExecution")
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Validate source file lineage;This query tells us exactly how many records were ingested from each source CSV file.

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     _source_file_name,
# MAGIC     COUNT(*) AS RecordsIngested,
# MAGIC     MIN(_bronze_ingested_at) AS IngestionTime
# MAGIC FROM financeflow.bronze.customers
# MAGIC GROUP BY _source_file_name
# MAGIC ORDER BY _source_file_name;

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect Auto Loader file processing state;The cloud_files_state() function provides visibility into files discovered by Auto Loader through its checkpoint.This is particularly useful for production troubleshooting, ingestion auditing and identifying files that have not yet been committed

# COMMAND ----------

display(
    spark.sql(f"""
        SELECT *
        FROM cloud_files_state(
            '{customer_checkpoint_path}'
        )
    """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Test ingestion idempotency;Idempotency means that repeating an operation does not introduce unintended additional changes.
# MAGIC We will rerun our ingestion pipeline without adding any new source files.

# COMMAND ----------

records_before = spark.table(
    customer_target_table
).count()

print("Records before rerun:", records_before)

# COMMAND ----------

customer_rerun = (
    df_customer_bronze.writeStream
    .format("delta")
    .outputMode("append")
    .option(
        "checkpointLocation",
        customer_checkpoint_path
    )
    .trigger(availableNow=True)
    .toTable(customer_target_table)
)

customer_rerun.awaitTermination()

print("Auto Loader rerun completed.")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate idempotency

# COMMAND ----------

records_after = spark.table(
    customer_target_table
).count()

new_records = records_after - records_before

print("Records before:", records_before)
print("Records after:", records_after)
print("New records ingested:", new_records)

assert records_before == records_after == 1020

print("Idempotency validation passed.")