# Databricks notebook source
# MAGIC %md
# MAGIC Load project configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Configure Ingestion path

# COMMAND ----------

transaction_source_path = f"{SOURCE_PATH}/transactions"

transaction_checkpoint_path = (
    f"{CHECKPOINT_PATH}/transactions/checkpoint"
)

transaction_schema_path = (
    f"{CHECKPOINT_PATH}/transactions/schema"
)

transaction_target_table = (
    f"{CATALOG_NAME}.{BRONZE_SCHEMA}.transactions"
)

print("Source:", transaction_source_path)
print("Checkpoint:", transaction_checkpoint_path)
print("Schema location:", transaction_schema_path)
print("Target table:", transaction_target_table)

# COMMAND ----------

# MAGIC %md
# MAGIC Verify source and prepare directories

# COMMAND ----------

display(dbutils.fs.ls(transaction_source_path))

dbutils.fs.mkdirs(transaction_checkpoint_path)
dbutils.fs.mkdirs(transaction_schema_path)

spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

# MAGIC %md
# MAGIC Define nested schema

# COMMAND ----------

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DecimalType,
    TimestampType,
    ArrayType,
    MapType
)

payment_schema = StructType([
    StructField("Amount", DecimalType(18, 2), True),
    StructField("Currency", StringType(), True),
    StructField("TransactionType", StringType(), True),
    StructField("PaymentMethod", StringType(), True),
    StructField("Status", StringType(), True)
])

merchant_schema = StructType([
    StructField("MerchantID", StringType(), True),
    StructField("MerchantName", StringType(), True),
    StructField("Category", StringType(), True)
])

location_schema = StructType([
    StructField("City", StringType(), True),
    StructField("Country", StringType(), True)
])

# COMMAND ----------

# MAGIC %md
# MAGIC Define complete transaction schema

# COMMAND ----------

transaction_bronze_schema = StructType([
    StructField("TransactionID", StringType(), True),
    StructField("AccountID", StringType(), True),
    StructField("CustomerID", StringType(), True),
    StructField("TransactionTimestamp", TimestampType(), True),
    StructField("Payment", payment_schema, True),
    StructField("Merchant", merchant_schema, True),
    StructField("Location", location_schema, True),
    StructField("Channel", StringType(), True),
    StructField(
        "RiskIndicators",
        ArrayType(StringType()),
        True
    ),
    StructField(
        "DeviceMetadata",
        MapType(StringType(), StringType()),
        True
    ),
    StructField("IngestionTimestamp", TimestampType(), True)
])

# COMMAND ----------

# MAGIC %md
# MAGIC Configure Auto Loader for nested json

# COMMAND ----------

df_transaction_stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", transaction_schema_path)
    .option("cloudFiles.schemaEvolutionMode", "rescue")
    .option("cloudFiles.includeExistingFiles", "true")
    .option("cloudFiles.useNotifications", "false")
    .option("cloudFiles.useManagedFileEvents", "false")
    .option("recursiveFileLookup", "true")
    .option("pathGlobFilter", "*.json")
    .option("rescuedDataColumn", "_rescued_data")
    .option("multiLine", "false")
    .schema(transaction_bronze_schema)
    .load(transaction_source_path)
)

df_transaction_stream.printSchema()

print("Is streaming:", df_transaction_stream.isStreaming)

# COMMAND ----------

# MAGIC %md
# MAGIC Add meta data lineage

# COMMAND ----------

from pyspark.sql import functions as F

df_transaction_bronze = (
    df_transaction_stream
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

df_transaction_bronze.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Write transaction to Bronze Delta

# COMMAND ----------

transaction_query = (
    df_transaction_bronze.writeStream
    .format("delta")
    .outputMode("append")
    .option(
        "checkpointLocation",
        transaction_checkpoint_path
    )
    .trigger(availableNow=True)
    .toTable(transaction_target_table)
)

transaction_query.awaitTermination()

print("Transaction Bronze ingestion completed.")
print("Stream active:", transaction_query.isActive)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate ingestion

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalRecords,
# MAGIC     COUNT(DISTINCT TransactionID) AS UniqueTransactions,
# MAGIC     COUNT(*) - COUNT(DISTINCT TransactionID)
# MAGIC         AS DuplicateRecords,
# MAGIC     COUNT(_rescued_data) AS RescuedRecords
# MAGIC FROM financeflow.bronze.transactions;

# COMMAND ----------

# MAGIC %md
# MAGIC Verify that invalid business records are preserved

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT_IF(AccountID IS NULL)
# MAGIC         AS MissingAccountID,
# MAGIC
# MAGIC     COUNT_IF(Payment.Amount < 0)
# MAGIC         AS NegativeAmounts,
# MAGIC
# MAGIC     COUNT_IF(Payment.Amount = 0)
# MAGIC         AS ZeroAmounts,
# MAGIC
# MAGIC     COUNT_IF(Payment.Currency = 'XYZ')
# MAGIC         AS InvalidCurrencies,
# MAGIC
# MAGIC     COUNT_IF(AccountID = 'ACC999999')
# MAGIC         AS InvalidAccountReferences,
# MAGIC
# MAGIC     COUNT_IF(TransactionTimestamp IS NULL)
# MAGIC         AS MissingTimestamps,
# MAGIC
# MAGIC     COUNT_IF(CustomerID IS NULL)
# MAGIC         AS MissingCustomerID,
# MAGIC
# MAGIC     COUNT_IF(Channel <> TRIM(Channel))
# MAGIC         AS UnstandardisedChannels
# MAGIC
# MAGIC FROM financeflow.bronze.transactions;

# COMMAND ----------

# MAGIC %md
# MAGIC Query nested structure

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     TransactionID,
# MAGIC     AccountID,
# MAGIC     Payment.Amount AS Amount,
# MAGIC     Payment.Currency AS Currency,
# MAGIC     Payment.TransactionType AS TransactionType,
# MAGIC     Merchant.MerchantName AS MerchantName,
# MAGIC     Location.City AS TransactionCity,
# MAGIC     Channel,
# MAGIC     RiskIndicators,
# MAGIC     DeviceMetadata
# MAGIC FROM financeflow.bronze.transactions
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect Arrays and Map

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     TransactionID,
# MAGIC     Channel,
# MAGIC     RiskIndicators,
# MAGIC     SIZE(RiskIndicators) AS RiskIndicatorCount,
# MAGIC     DeviceMetadata,
# MAGIC     DeviceMetadata['OS'] AS OperatingSystem,
# MAGIC     DeviceMetadata['Browser'] AS Browser
# MAGIC FROM financeflow.bronze.transactions
# MAGIC WHERE SIZE(RiskIndicators) > 0
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %md
# MAGIC Automated Validation

# COMMAND ----------

df_transactions_bronze = spark.table(
    transaction_target_table
)

assert df_transactions_bronze.count() == 50200

assert (
    df_transactions_bronze
    .select("TransactionID")
    .distinct()
    .count() == 50000
)

assert (
    df_transactions_bronze
    .filter(F.col("_rescued_data").isNotNull())
    .count() == 0
)

assert isinstance(
    df_transactions_bronze.schema["Payment"].dataType,
    StructType
)

assert isinstance(
    df_transactions_bronze.schema["RiskIndicators"].dataType,
    ArrayType
)

assert isinstance(
    df_transactions_bronze.schema["DeviceMetadata"].dataType,
    MapType
)

assert (
    df_transactions_bronze
    .schema["Payment"]
    .dataType["Amount"]
    .dataType == DecimalType(18, 2)
)

print("Transaction Bronze ingestion validation passed.")