# Databricks notebook source
# MAGIC %md
# MAGIC Load Project Configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Import Libraries

# COMMAND ----------

from pyspark.sql import functions as F

from datetime import datetime, timezone

import uuid

# COMMAND ----------

# MAGIC %md
# MAGIC Define Reconciliation manifest

# COMMAND ----------

bronze_manifest = [
    (
        "Customers",
        "customers/initial",
        "csv",
        "customers",
        1020
    ),
    (
        "Branches",
        "branches",
        "csv",
        "branches",
        30
    ),
    (
        "Accounts",
        "accounts/initial",
        "parquet",
        "accounts",
        1500
    ),
    (
        "Transactions",
        "transactions/initial",
        "json",
        "transactions",
        50200
    ),
    (
        "Exchange Rates",
        "exchange_rates",
        "json",
        "exchange_rates",
        365
    )
]

print("Datasets to reconcile:", len(bronze_manifest))

# COMMAND ----------

# MAGIC %md
# MAGIC Generate an audit run identifier

# COMMAND ----------

audit_run_id = str(uuid.uuid4())

audit_timestamp = datetime.now(timezone.utc)

print("Audit Run ID:", audit_run_id)
print("Audit Timestamp:", audit_timestamp)

# COMMAND ----------

# MAGIC %md
# MAGIC Build reconcilliation engine

# COMMAND ----------

reconciliation_results = []

for (
    dataset_name,
    relative_path,
    file_format,
    table_name,
    expected_count
) in bronze_manifest:

    source_path = f"{SOURCE_PATH}/{relative_path}"

    target_table = (
        f"{CATALOG_NAME}.{BRONZE_SCHEMA}.{table_name}"
    )

    # Read source files
    reader = (
        spark.read
        .format(file_format)
        .option(
            "pathGlobFilter",
            f"*.{file_format}"
        )
    )

    if file_format == "csv":
        reader = reader.option("header", "true")

    df_source = reader.load(source_path)

    source_count = df_source.count()

    # Read Bronze Delta table
    df_bronze = spark.table(target_table)

    bronze_metrics = df_bronze.agg(
        F.count("*").alias("BronzeCount"),

        F.count("_rescued_data").alias(
            "RescuedRecords"
        ),

        F.countDistinct("_source_file_path").alias(
            "SourceFiles"
        ),

        F.min("_bronze_ingested_at").alias(
            "FirstIngestion"
        ),

        F.max("_bronze_ingested_at").alias(
            "LastIngestion"
        )
    ).first()

    bronze_count = bronze_metrics["BronzeCount"]

    rescued_count = bronze_metrics["RescuedRecords"]

    source_difference = source_count - expected_count

    bronze_difference = bronze_count - source_count

    status = (
        "PASSED"
        if source_difference == 0
        and bronze_difference == 0
        and rescued_count == 0
        else "FAILED"
    )

    reconciliation_results.append((
        audit_run_id,
        audit_timestamp,
        dataset_name,
        file_format,
        source_path,
        target_table,
        expected_count,
        source_count,
        bronze_count,
        source_difference,
        bronze_difference,
        rescued_count,
        bronze_metrics["SourceFiles"],
        bronze_metrics["FirstIngestion"],
        bronze_metrics["LastIngestion"],
        status
    ))

    print(
        f"{dataset_name}: "
        f"Source={source_count}, "
        f"Bronze={bronze_count}, "
        f"Status={status}"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Create reconcilliation Dataframe

# COMMAND ----------

audit_schema = """
    AuditRunID STRING,
    AuditTimestamp TIMESTAMP,
    DatasetName STRING,
    FileFormat STRING,
    SourcePath STRING,
    TargetTable STRING,
    ExpectedCount LONG,
    SourceCount LONG,
    BronzeCount LONG,
    SourceDifference LONG,
    BronzeDifference LONG,
    RescuedRecords LONG,
    SourceFiles LONG,
    FirstIngestion TIMESTAMP,
    LastIngestion TIMESTAMP,
    ValidationStatus STRING
"""

df_bronze_audit = spark.createDataFrame(
    reconciliation_results,
    schema=audit_schema
)

display(df_bronze_audit)

# COMMAND ----------

# MAGIC %md
# MAGIC Display reconcilliation summary

# COMMAND ----------

display(
    df_bronze_audit.select(
        "DatasetName",
        "ExpectedCount",
        "SourceCount",
        "BronzeCount",
        "BronzeDifference",
        "RescuedRecords",
        "ValidationStatus"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Calculate overall reconciliation metrics

# COMMAND ----------

df_audit_summary = df_bronze_audit.agg(

    F.count("*").alias("TotalDatasets"),

    F.sum("ExpectedCount").alias("TotalExpected"),

    F.sum("SourceCount").alias("TotalSource"),

    F.sum("BronzeCount").alias("TotalBronze"),

    F.sum(
        F.abs(F.col("BronzeDifference"))
    ).alias("TotalAbsoluteDifference"),

    F.sum("RescuedRecords").alias("TotalRescued"),

    F.sum(
        F.when(
            F.col("ValidationStatus") == "PASSED", 1
        ).otherwise(0)
    ).alias("PassedDatasets"),

    F.sum(
        F.when(
            F.col("ValidationStatus") == "FAILED", 1
        ).otherwise(0)
    ).alias("FailedDatasets")
)

display(df_audit_summary)

# COMMAND ----------

# MAGIC %md
# MAGIC Save Audit table

# COMMAND ----------

audit_target_table = (
    f"{CATALOG_NAME}.{AUDIT_SCHEMA}"
    ".bronze_ingestion_audit"
)

(
    df_bronze_audit.write
    .format("delta")
    .mode("append")
    .saveAsTable(audit_target_table)
)

print("Audit records saved to:", audit_target_table)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TABLES IN financeflow.audit;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     AuditRunID,
# MAGIC     AuditTimestamp,
# MAGIC     DatasetName,
# MAGIC     ExpectedCount,
# MAGIC     SourceCount,
# MAGIC     BronzeCount,
# MAGIC     BronzeDifference,
# MAGIC     RescuedRecords,
# MAGIC     SourceFiles,
# MAGIC     ValidationStatus
# MAGIC FROM financeflow.audit.bronze_ingestion_audit
# MAGIC ORDER BY AuditTimestamp DESC, DatasetName;

# COMMAND ----------

# MAGIC %md
# MAGIC Create an automated quality gate

# COMMAND ----------

failed_datasets = (
    df_bronze_audit
    .filter(
        F.col("ValidationStatus") != "PASSED"
    )
    .count()
)

assert failed_datasets == 0, (
    f"Bronze reconciliation failed for "
    f"{failed_datasets} dataset(s)."
)

assert df_bronze_audit.count() == 5

print("All five Bronze datasets passed reconciliation.")

print("BRONZE QUALITY GATE: PASSED")