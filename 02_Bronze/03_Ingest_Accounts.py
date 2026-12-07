# Databricks notebook source
# MAGIC %md
# MAGIC Load project configuration%md
# MAGIC

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Configure Ingestion path

# COMMAND ----------

account_source_path = f"{SOURCE_PATH}/accounts"

account_checkpoint_path = (
    f"{CHECKPOINT_PATH}/accounts/checkpoint"
)

account_schema_path = (
    f"{CHECKPOINT_PATH}/accounts/schema"
)

account_target_table = (
    f"{CATALOG_NAME}.{BRONZE_SCHEMA}.accounts"
)

print("Source:", account_source_path)
print("Checkpoint:", account_checkpoint_path)
print("Schema location:", account_schema_path)
print("Target table:", account_target_table)

# COMMAND ----------

# MAGIC %md
# MAGIC Verify source and prepare directories

# COMMAND ----------

display(dbutils.fs.ls(account_source_path))

dbutils.fs.mkdirs(account_checkpoint_path)
dbutils.fs.mkdirs(account_schema_path)

# COMMAND ----------

# MAGIC %md
# MAGIC Define the native Parquet schema

# COMMAND ----------

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DecimalType,
    DateType
)

account_bronze_schema = StructType([
    StructField("AccountID", StringType(), True),
    StructField("CustomerID", StringType(), True),
    StructField("BranchID", StringType(), True),
    StructField("AccountType", StringType(), True),
    StructField("Currency", StringType(), True),
    StructField("Balance", DecimalType(18, 2), True),
    StructField("CreditLimit", DecimalType(18, 2), True),
    StructField("InterestRate", DecimalType(5, 2), True),
    StructField("OpeningDate", DateType(), True),
    StructField("AccountStatus", StringType(), True),
    StructField("LastUpdated", DateType(), True)
])

# COMMAND ----------

# MAGIC %md
# MAGIC Configure Auto Loader for Parquet

# COMMAND ----------

df_account_stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "parquet")
    .option("cloudFiles.schemaLocation", account_schema_path)
    .option("cloudFiles.schemaEvolutionMode", "rescue")
    .option("cloudFiles.includeExistingFiles", "true")
    .option("cloudFiles.useNotifications", "false")
    .option("cloudFiles.useManagedFileEvents", "false")
    .option("recursiveFileLookup", "true")
    .option("pathGlobFilter", "*.parquet")
    .option("rescuedDataColumn", "_rescued_data")
    .schema(account_bronze_schema)
    .load(account_source_path)
)

df_account_stream.printSchema()

print("Is streaming:", df_account_stream.isStreaming)

# COMMAND ----------

# MAGIC %md
# MAGIC Add metadata Lineage

# COMMAND ----------

from pyspark.sql import functions as F

df_account_bronze = (
    df_account_stream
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

df_account_bronze.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Write to Bronze Delta table

# COMMAND ----------

account_query = (
    df_account_bronze.writeStream
    .format("delta")
    .outputMode("append")
    .option(
        "checkpointLocation",
        account_checkpoint_path
    )
    .trigger(availableNow=True)
    .toTable(account_target_table)
)

account_query.awaitTermination()

print("Account Bronze ingestion completed.")
print("Stream active:", account_query.isActive)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate ingestion

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalRecords,
# MAGIC     COUNT(DISTINCT AccountID) AS UniqueAccounts,
# MAGIC     COUNT(DISTINCT CustomerID) AS UniqueCustomers,
# MAGIC     COUNT(DISTINCT BranchID) AS UniqueBranches,
# MAGIC     COUNT(DISTINCT Currency) AS TotalCurrencies,
# MAGIC     COUNT(DISTINCT AccountType) AS AccountTypes,
# MAGIC     COUNT(_rescued_data) AS RescuedRecords
# MAGIC FROM financeflow.bronze.accounts;

# COMMAND ----------

# MAGIC %md
# MAGIC Analyze account distribution

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     AccountType,
# MAGIC     COUNT(*) AS TotalAccounts
# MAGIC FROM financeflow.bronze.accounts
# MAGIC GROUP BY AccountType
# MAGIC ORDER BY TotalAccounts DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Analyze balances by currency

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     Currency,
# MAGIC     COUNT(*) AS TotalAccounts,
# MAGIC     SUM(Balance) AS TotalBalance,
# MAGIC     ROUND(AVG(Balance), 2) AS AverageBalance,
# MAGIC     SUM(CreditLimit) AS TotalCreditLimit
# MAGIC FROM financeflow.bronze.accounts
# MAGIC GROUP BY Currency
# MAGIC ORDER BY TotalAccounts DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Validate native data types and record counts

# COMMAND ----------

df_accounts_bronze = spark.table(account_target_table)

df_accounts_bronze.printSchema()

assert df_accounts_bronze.count() == 1500

assert (
    df_accounts_bronze.select("AccountID")
    .distinct().count() == 1500
)

assert (
    df_accounts_bronze.select("CustomerID")
    .distinct().count() == 1000
)

assert (
    df_accounts_bronze.filter(
        F.col("_rescued_data").isNotNull()
    ).count() == 0
)

assert (
    df_accounts_bronze.schema["Balance"].dataType
    == DecimalType(18, 2)
)

assert (
    df_accounts_bronze.schema["OpeningDate"].dataType
    == DateType()
)

print("Account Bronze ingestion validation passed.")

# COMMAND ----------

# MAGIC %md
# MAGIC Verify Delta table properties

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE DETAIL
# MAGIC financeflow.bronze.accounts;