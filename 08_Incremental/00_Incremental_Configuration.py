# Databricks notebook source
# MAGIC %md
# MAGIC Load existing configuration%md
# MAGIC

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Load data quality utilities

# COMMAND ----------

# MAGIC %run ../00_Configuration/02_Data_Quality_Utilities

# COMMAND ----------

# MAGIC %md
# MAGIC Import required libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql.window import Window

from delta.tables import DeltaTable

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import random
import uuid

spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

# MAGIC %md
# MAGIC Configure incremental processing

# COMMAND ----------

PROCESSING_MODE = "INCREMENTAL"

INITIAL_LOAD_DATE = date(2026, 11, 30)

INCREMENTAL_BATCH_DATE = date(2026, 12, 1)

INCREMENTAL_BATCH_ID = "FINANCEFLOW_INC_001"

CUSTOMER_INCREMENTAL_PATH = (
    f"{SOURCE_PATH}/customers/incremental"
)

TRANSACTION_INCREMENTAL_PATH = (
    f"{SOURCE_PATH}/transactions/incremental"
)

print("Project:", PROJECT_NAME)
print("Processing mode:", PROCESSING_MODE)
print("Initial load date:", INITIAL_LOAD_DATE)
print("Incremental batch date:", INCREMENTAL_BATCH_DATE)
print("Batch ID:", INCREMENTAL_BATCH_ID)

print("Customer path:", CUSTOMER_INCREMENTAL_PATH)
print("Transaction path:", TRANSACTION_INCREMENTAL_PATH)

# COMMAND ----------

# MAGIC %md
# MAGIC Define the dataset manifest

# COMMAND ----------

incremental_manifest = [

    ("Customers", "customers", 1020, 980, 20, 20),

    ("Branches", "branches", 30, 30, 0, 0),

    ("Accounts", "accounts", 1500, 1467, 33, 0),

    ("Transactions", "transactions", 50200, 48402, 1598, 200),

    ("Exchange Rates", "exchange_rates", 365, 1095, 0, 0)
]

print("Configured datasets:", len(incremental_manifest))

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC Capture actual table counts using PySpark

# COMMAND ----------

baseline_results = []

for (
    dataset_name,
    table_name,
    expected_bronze,
    expected_clean,
    expected_rejected,
    expected_duplicates
) in incremental_manifest:

    bronze_count = spark.table(
        f"{CATALOG_NAME}.bronze.{table_name}"
    ).count()

    clean_count = spark.table(
        f"{CATALOG_NAME}.silver.{table_name}"
    ).count()

    rejected_count = spark.table(
        f"{CATALOG_NAME}.silver.{table_name}_rejected"
    ).count()

    duplicate_count = spark.table(
        f"{CATALOG_NAME}.silver.{table_name}_duplicates"
    ).count()

    baseline_status = (
        "PASSED"
        if (
            bronze_count == expected_bronze
            and clean_count == expected_clean
            and rejected_count == expected_rejected
            and duplicate_count == expected_duplicates
        )
        else "FAILED"
    )

    baseline_results.append((

        dataset_name,
        bronze_count,
        clean_count,
        rejected_count,
        duplicate_count,
        baseline_status
    ))

baseline_schema = """
    DatasetName STRING,
    BronzeRecords LONG,
    CleanRecords LONG,
    RejectedRecords LONG,
    DuplicateRecords LONG,
    BaselineStatus STRING
"""

df_incremental_baseline = spark.createDataFrame(
    baseline_results,
    schema=baseline_schema
)

display(df_incremental_baseline)

# COMMAND ----------

# MAGIC %md
# MAGIC Register the baseline as a temporary view

# COMMAND ----------

df_incremental_baseline.createOrReplaceTempView(
    "tmp_incremental_baseline"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Verify the baseline using SQL

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     COUNT(*) AS TotalDatasets,
# MAGIC
# MAGIC     SUM(BronzeRecords) AS TotalBronzeRecords,
# MAGIC
# MAGIC     SUM(CleanRecords) AS TotalCleanRecords,
# MAGIC
# MAGIC     SUM(RejectedRecords) AS TotalRejectedRecords,
# MAGIC
# MAGIC     SUM(DuplicateRecords) AS TotalDuplicateRecords,
# MAGIC
# MAGIC     COUNT_IF(
# MAGIC         BaselineStatus = 'PASSED'
# MAGIC     ) AS PassedDatasets,
# MAGIC
# MAGIC     COUNT_IF(
# MAGIC         BaselineStatus = 'FAILED'
# MAGIC     ) AS FailedDatasets
# MAGIC
# MAGIC FROM tmp_incremental_baseline;

# COMMAND ----------

# MAGIC %md
# MAGIC Enforce baseline validation

# COMMAND ----------

failed_baseline_datasets = (

    df_incremental_baseline

    .filter(
        F.col("BaselineStatus") != "PASSED"
    )

    .count()
)

assert df_incremental_baseline.count() == 5

assert failed_baseline_datasets == 0, (
    "Initial baseline validation failed."
)

print("INCREMENTAL BASELINE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Capture current Delta versions

# COMMAND ----------

version_results = []

for dataset_name, table_name, *_ in incremental_manifest:

    for layer in ["bronze", "silver"]:

        full_table_name = (
            f"{CATALOG_NAME}.{layer}.{table_name}"
        )

        latest_history = (

            DeltaTable.forName(
                spark,
                full_table_name
            )

            .history(1)

            .select(
                "version",
                "timestamp",
                "operation"
            )

            .first()
        )

        version_results.append((

            dataset_name,
            layer.upper(),
            full_table_name,
            latest_history["version"],
            latest_history["timestamp"],
            latest_history["operation"]
        ))

version_schema = """
    DatasetName STRING,
    DataLayer STRING,
    TableName STRING,
    BaselineVersion LONG,
    LastCommitTimestamp TIMESTAMP,
    LastOperation STRING
"""

df_baseline_versions = spark.createDataFrame(
    version_results,
    schema=version_schema
)

display(
    df_baseline_versions.orderBy(
        "DatasetName",
        "DataLayer"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate version capture

# COMMAND ----------

assert df_baseline_versions.count() == 10

assert (

    df_baseline_versions

    .select("TableName")

    .distinct()

    .count() == 10
)

print("DELTA BASELINE VERSION CAPTURE: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Prepare persistent baseline DataFrames

# COMMAND ----------

baseline_timestamp = datetime.now(timezone.utc)

df_persistent_baseline = (

    df_incremental_baseline

    .withColumn(
        "BatchID",
        F.lit(INCREMENTAL_BATCH_ID)
    )

    .withColumn(
        "CapturedAt",
        F.lit(baseline_timestamp)
    )
)

df_persistent_versions = (

    df_baseline_versions

    .withColumn(
        "BatchID",
        F.lit(INCREMENTAL_BATCH_ID)
    )

    .withColumn(
        "CapturedAt",
        F.lit(baseline_timestamp)
    )
)

display(df_persistent_baseline)

display(df_persistent_versions)

# COMMAND ----------

# MAGIC %md
# MAGIC Configure target tables

# COMMAND ----------

baseline_table = (
    f"{CATALOG_NAME}.{AUDIT_SCHEMA}.incremental_baseline"
)

baseline_versions_table = (
    f"{CATALOG_NAME}.{AUDIT_SCHEMA}.incremental_baseline_versions"
)

print("Baseline table:", baseline_table)

print("Version table:", baseline_versions_table)

# COMMAND ----------

# MAGIC %md
# MAGIC Persist baselines using Delta MERGE

# COMMAND ----------

def persist_baseline(df_source, target_table, matching_condition):

    if not spark.catalog.tableExists(target_table):

        (
            df_source.limit(0)
            .write
            .format("delta")
            .mode("errorifexists")
            .saveAsTable(target_table)
        )

    delta_target = DeltaTable.forName(
        spark,
        target_table
    )

    (
        delta_target.alias("target")

        .merge(
            df_source.alias("source"),
            matching_condition
        )

        .whenNotMatchedInsertAll()

        .execute()
    )

    print(f"Baseline persisted: {target_table}")

# COMMAND ----------

# MAGIC %md
# MAGIC Execute baseline persistence

# COMMAND ----------

persist_baseline(

    df_persistent_baseline,

    baseline_table,

    """
    target.BatchID = source.BatchID

    AND

    target.DatasetName = source.DatasetName
    """
)

persist_baseline(

    df_persistent_versions,

    baseline_versions_table,

    """
    target.BatchID = source.BatchID

    AND

    target.TableName = source.TableName
    """
)

# COMMAND ----------

# MAGIC %md
# MAGIC Verify persistent audit tables

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TABLES IN financeflow.audit;

# COMMAND ----------

# MAGIC %md
# MAGIC Verify stored baseline counts

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC
# MAGIC FROM financeflow.audit.incremental_baseline
# MAGIC
# MAGIC WHERE BatchID = 'FINANCEFLOW_INC_001'
# MAGIC
# MAGIC ORDER BY DatasetName;

# COMMAND ----------

# MAGIC %md
# MAGIC Verify stored Delta versions

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     BatchID,
# MAGIC     DatasetName,
# MAGIC     DataLayer,
# MAGIC     TableName,
# MAGIC     BaselineVersion,
# MAGIC     LastOperation
# MAGIC
# MAGIC FROM financeflow.audit.incremental_baseline_versions
# MAGIC
# MAGIC WHERE BatchID = 'FINANCEFLOW_INC_001'
# MAGIC
# MAGIC ORDER BY DatasetName, DataLayer;

# COMMAND ----------

# MAGIC %md
# MAGIC Automated persistence validation

# COMMAND ----------

df_saved_baseline = (

    spark.table(baseline_table)

    .filter(
        F.col("BatchID") == INCREMENTAL_BATCH_ID
    )
)

df_saved_versions = (

    spark.table(baseline_versions_table)

    .filter(
        F.col("BatchID") == INCREMENTAL_BATCH_ID
    )
)

assert df_saved_baseline.count() == 5

assert df_saved_versions.count() == 10

assert (
    df_saved_baseline
    .select("DatasetName")
    .distinct()
    .count() == 5
)

assert (
    df_saved_versions
    .select("TableName")
    .distinct()
    .count() == 10
)

for source, saved in [
    (df_persistent_baseline, df_saved_baseline),
    (df_persistent_versions, df_saved_versions)
]:

    columns = [
        c for c in source.columns
        if c != "CapturedAt"
    ]

    assert (
        source.select(*columns)
        .exceptAll(saved.select(*columns))
        .count() == 0
    )

    assert (
        saved.select(*columns)
        .exceptAll(source.select(*columns))
        .count() == 0
    )

print("Persistent baseline records:", df_saved_baseline.count())

print("Persistent version records:", df_saved_versions.count())

print("INCREMENTAL BASELINE PERSISTENCE: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect existing checkpoint directories

# COMMAND ----------

display(
    dbutils.fs.ls(CHECKPOINT_PATH)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect the customer checkpoint

# COMMAND ----------

customer_checkpoint = (
    f"{CHECKPOINT_PATH}/customers/checkpoint"
)

display(
    dbutils.fs.ls(customer_checkpoint)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect transaction checkpoint

# COMMAND ----------

transaction_checkpoint = (
    f"{CHECKPOINT_PATH}/transactions/checkpoint"
)

display(
    dbutils.fs.ls(transaction_checkpoint)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect previously discovered customer files

# COMMAND ----------

display(

    spark.sql(

        f"""
        SELECT *

        FROM cloud_files_state(
            '{customer_checkpoint}'
        )
        """
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect previously discovered transaction files

# COMMAND ----------

display(

    spark.sql(

        f"""
        SELECT *

        FROM cloud_files_state(
            '{transaction_checkpoint}'
        )
        """
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate all five checkpoint locations

# COMMAND ----------

checkpoint_datasets = [

    "customers",
    "branches",
    "accounts",
    "transactions",
    "exchange_rates"
]

checkpoint_results = []

for dataset in checkpoint_datasets:

    checkpoint_location = (
        f"{CHECKPOINT_PATH}/{dataset}/checkpoint"
    )

    checkpoint_files = dbutils.fs.ls(
        checkpoint_location
    )

    discovered_files = spark.sql(

        f"""
        SELECT COUNT(*) AS FileCount

        FROM cloud_files_state(
            '{checkpoint_location}'
        )
        """
    ).first()["FileCount"]

    checkpoint_results.append((

        dataset,
        checkpoint_location,
        len(checkpoint_files),
        discovered_files,
        "PASSED" if discovered_files > 0 else "FAILED"
    ))

df_checkpoint_validation = spark.createDataFrame(

    checkpoint_results,

    """
    DatasetName STRING,
    CheckpointLocation STRING,
    CheckpointEntries LONG,
    DiscoveredFiles LONG,
    ValidationStatus STRING
    """
)

display(df_checkpoint_validation)

assert df_checkpoint_validation.count() == 5

assert (

    df_checkpoint_validation

    .filter(
        F.col("ValidationStatus") != "PASSED"
    )

    .count() == 0
)

print("AUTO LOADER CHECKPOINT VALIDATION: PASSED")