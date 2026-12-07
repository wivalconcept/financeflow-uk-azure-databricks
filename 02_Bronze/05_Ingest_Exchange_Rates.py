# Databricks notebook source
# MAGIC %md
# MAGIC Load Project Configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Configure Ingestion path

# COMMAND ----------

fx_source_path = f"{SOURCE_PATH}/exchange_rates"

fx_checkpoint_path = (
    f"{CHECKPOINT_PATH}/exchange_rates/checkpoint"
)

fx_schema_path = (
    f"{CHECKPOINT_PATH}/exchange_rates/schema"
)

fx_target_table = (
    f"{CATALOG_NAME}.{BRONZE_SCHEMA}.exchange_rates"
)

print("Source:", fx_source_path)
print("Checkpoint:", fx_checkpoint_path)
print("Schema location:", fx_schema_path)
print("Target table:", fx_target_table)

# COMMAND ----------

# MAGIC %md
# MAGIC Verify Source and Prepare Directories

# COMMAND ----------

display(dbutils.fs.ls(fx_source_path))

dbutils.fs.mkdirs(fx_checkpoint_path)
dbutils.fs.mkdirs(fx_schema_path)

# COMMAND ----------

# MAGIC %md
# MAGIC Define Exchange rate Schema

# COMMAND ----------

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DateType,
    DecimalType,
    MapType
)

fx_bronze_schema = StructType([
    StructField("RateDate", DateType(), True),
    StructField("BaseCurrency", StringType(), True),
    StructField(
        "Rates",
        MapType(
            StringType(),
            DecimalType(12, 6)
        ),
        True
    ),
    StructField("Source", StringType(), True)
])

# COMMAND ----------

# MAGIC %md
# MAGIC Configure Auto Loader

# COMMAND ----------

df_fx_stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", fx_schema_path)
    .option("cloudFiles.schemaEvolutionMode", "rescue")
    .option("cloudFiles.includeExistingFiles", "true")
    .option("cloudFiles.useNotifications", "false")
    .option("cloudFiles.useManagedFileEvents", "false")
    .option("recursiveFileLookup", "true")
    .option("pathGlobFilter", "*.json")
    .option("rescuedDataColumn", "_rescued_data")
    .option("multiLine", "false")
    .option("dateFormat", "yyyy-MM-dd")
    .schema(fx_bronze_schema)
    .load(fx_source_path)
)

df_fx_stream.printSchema()

print("Is streaming:", df_fx_stream.isStreaming)

# COMMAND ----------

# MAGIC %md
# MAGIC Add Metadata Lineage

# COMMAND ----------

from pyspark.sql import functions as F

df_fx_bronze = (
    df_fx_stream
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

df_fx_bronze.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Write to Bronze Delta

# COMMAND ----------

fx_query = (
    df_fx_bronze.writeStream
    .format("delta")
    .outputMode("append")
    .option(
        "checkpointLocation",
        fx_checkpoint_path
    )
    .trigger(availableNow=True)
    .toTable(fx_target_table)
)

fx_query.awaitTermination()

print("Exchange Rates Bronze ingestion completed.")
print("Stream active:", fx_query.isActive)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate Ingestion

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalRecords,
# MAGIC     COUNT(DISTINCT RateDate) AS UniqueDates,
# MAGIC     MIN(RateDate) AS EarliestDate,
# MAGIC     MAX(RateDate) AS LatestDate,
# MAGIC     COUNT(_rescued_data) AS RescuedRecords
# MAGIC FROM financeflow.bronze.exchange_rates;

# COMMAND ----------

# MAGIC %md
# MAGIC Query Individual Exchange rate

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     RateDate,
# MAGIC     BaseCurrency,
# MAGIC     Rates['GBP'] AS GBP_Rate,
# MAGIC     Rates['USD'] AS USD_Rate,
# MAGIC     Rates['EUR'] AS EUR_Rate,
# MAGIC     Source
# MAGIC FROM financeflow.bronze.exchange_rates
# MAGIC ORDER BY RateDate DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC Temporaily flaten exchange rate

# COMMAND ----------

df_fx_flattened = (
    spark.table(fx_target_table)
    .select(
        "RateDate",
        "BaseCurrency",
        F.explode("Rates").alias(
            "Currency",
            "ExchangeRate"
        ),
        "Source"
    )
)

display(df_fx_flattened)

print("Flattened records:", df_fx_flattened.count())

# COMMAND ----------

# MAGIC %md
# MAGIC Validate exchange rate quality

# COMMAND ----------

df_fx = spark.table(fx_target_table)

assert df_fx.count() == 365

assert (
    df_fx.select("RateDate")
    .distinct().count() == 365
)

assert (
    df_fx.filter(
        F.col("_rescued_data").isNotNull()
    ).count() == 0
)

assert df_fx_flattened.count() == 1095

assert (
    df_fx_flattened
    .select("RateDate", "Currency")
    .distinct().count() == 1095
)

assert (
    df_fx_flattened.filter(
        F.col("ExchangeRate").isNull() |
        (F.col("ExchangeRate") <= 0)
    ).count() == 0
)

assert (
    df_fx_flattened.filter(
        (F.col("Currency") == "GBP") &
        (F.col("ExchangeRate") != 1)
    ).count() == 0
)

print("Exchange Rates Bronze ingestion validation passed.")