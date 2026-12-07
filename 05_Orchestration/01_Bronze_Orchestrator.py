# Databricks notebook source
# MAGIC %md
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC Load Configuration

# COMMAND ----------

# MAGIC %run ./00_Orchestration_Configuration $processing_mode="INCREMENTAL"

# COMMAND ----------

# MAGIC %md
# MAGIC Configure Ingestion Metadata

# COMMAND ----------

from pyspark.sql import functions as F

ingestion_manifest = [
    ("customers", "csv"),
    ("branches", "csv"),
    ("accounts", "parquet"),
    ("transactions", "json"),
    ("exchange_rates", "json")
]

print("PROCESSING MODE:", PROCESSING_MODE)

for dataset, file_format in ingestion_manifest:
    print(dataset, "->", file_format)

# COMMAND ----------

# MAGIC %md
# MAGIC Create reuseable auto loader function

# COMMAND ----------

def ingest_dataset(dataset, file_format):

    target_table = f"{CATALOG_NAME}.bronze.{dataset}"

    source_path = f"{SOURCE_PATH}/{dataset}"

    checkpoint_path = (
        f"{CHECKPOINT_PATH}/{dataset}/checkpoint"
    )

    schema_path = (
        f"{CHECKPOINT_PATH}/{dataset}/schema"
    )

    metadata_columns = [
        "_source_file_name",
        "_source_file_path",
        "_source_file_size",
        "_source_file_modified_at",
        "_bronze_ingested_at",
        "_rescued_data"
    ]

    source_schema = (
        spark.table(target_table)
        .drop(*metadata_columns)
        .schema
    )

    reader = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", file_format)
        .option("cloudFiles.schemaLocation", schema_path)
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .option("cloudFiles.includeExistingFiles", "true")
        .option("cloudFiles.useNotifications", "false")
        .option("cloudFiles.useManagedFileEvents", "false")
        .option("recursiveFileLookup", "true")
        .option("pathGlobFilter", f"*.{file_format}")
        .option("rescuedDataColumn", "_rescued_data")
        .schema(source_schema)
    )

    if file_format == "csv":
        reader = reader.option("header", "true")

    if file_format == "json":
        reader = (
            reader.option("multiLine", "false")
            .option("dateFormat", "yyyy-MM-dd")
        )

    df_stream = (
        reader.load(source_path)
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

    query = (
        df_stream.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path)
        .trigger(availableNow=True)
        .toTable(target_table)
    )

    query.awaitTermination()

    print(f"{dataset.upper()}: INGESTION COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Execute and validate Bronze task

# COMMAND ----------

assert PROCESSING_MODE in ["VALIDATION", "INCREMENTAL"]

bronze_results = []

for dataset, file_format in ingestion_manifest:

    target = f"{CATALOG_NAME}.bronze.{dataset}"

    before_count = spark.table(target).count()

    if PROCESSING_MODE == "INCREMENTAL":
        ingest_dataset(dataset, file_format)

    metrics = spark.table(target).agg(
        F.count("*").alias("TotalRecords"),
        F.count_if(
            F.col("_rescued_data").isNotNull()
        ).alias("RescuedRecords")
    ).first()

    after_count = metrics["TotalRecords"]

    bronze_results.append((
        dataset,
        before_count,
        after_count,
        after_count - before_count,
        metrics["RescuedRecords"],
        "PASSED" if (
            after_count >= before_count
            and metrics["RescuedRecords"] == 0
        ) else "FAILED"
    ))

df_bronze_execution = spark.createDataFrame(
    bronze_results,
    """
    Dataset STRING,
    BeforeRecords LONG,
    AfterRecords LONG,
    NewRecords LONG,
    RescuedRecords LONG,
    ExecutionStatus STRING
    """
)

display(df_bronze_execution)

assert (
    df_bronze_execution
    .filter("ExecutionStatus = 'FAILED'")
    .count() == 0
)

print("BRONZE ORCHESTRATION: PASSED")
print("PROCESSING MODE:", PROCESSING_MODE)
print("STATUS: READY FOR SILVER")