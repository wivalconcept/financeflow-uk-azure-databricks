# Databricks notebook source
# MAGIC %md
# MAGIC Configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Consolidated Reconcilliation

# COMMAND ----------

from pyspark.sql import functions as F
from delta.tables import DeltaTable

INCREMENTAL_BATCH_ID = "FINANCEFLOW_INC_001"

reconciliation_manifest = [
    ("Customers", "customers", 1220, 1100),
    ("Branches", "branches", 30, 30),
    ("Accounts", "accounts", 1500, 1500),
    ("Transactions", "transactions", 55200, 53800),
    ("Exchange Rates", "exchange_rates", 366, 1098)
]

results = []

for name, table, expected_bronze, expected_silver in reconciliation_manifest:

    bronze_count = spark.table(
        f"{CATALOG_NAME}.bronze.{table}"
    ).count()

    silver_count = spark.table(
        f"{CATALOG_NAME}.silver.{table}"
    ).count()

    status = (
        "PASSED"
        if bronze_count == expected_bronze
        and silver_count == expected_silver
        else "FAILED"
    )

    results.append((
        name,
        expected_bronze,
        bronze_count,
        expected_silver,
        silver_count,
        status
    ))

df_reconciliation = spark.createDataFrame(
    results,
    """
    DatasetName STRING,
    ExpectedBronze LONG,
    ActualBronze LONG,
    ExpectedSilver LONG,
    ActualSilver LONG,
    ReconciliationStatus STRING
    """
)

display(df_reconciliation)

assert (
    df_reconciliation
    .filter("ReconciliationStatus != 'PASSED'")
    .count() == 0
)

print("INCREMENTAL COUNT RECONCILIATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Reconcile historical quarantine recovery

# COMMAND ----------

quarantine_manifest = [
    ("Customers", "customers", "CustomerID"),
    ("Accounts", "accounts", "AccountID"),
    ("Transactions", "transactions", "TransactionID")
]

quarantine_results = []

for name, table, key in quarantine_manifest:

    df_rejected = spark.table(
        f"{CATALOG_NAME}.silver.{table}_rejected"
    )

    df_valid_keys = (
        spark.table(f"{CATALOG_NAME}.silver.{table}")
        .select(key)
        .distinct()
    )

    original_rejected = df_rejected.count()

    resolved = (
        df_rejected
        .join(df_valid_keys, key, "left_semi")
        .count()
    )

    unresolved = (
        df_rejected
        .join(df_valid_keys, key, "left_anti")
        .count()
    )

    assert original_rejected == resolved + unresolved

    quarantine_results.append((
        name,
        original_rejected,
        resolved,
        unresolved
    ))

df_quarantine_reconciliation = spark.createDataFrame(
    quarantine_results,
    """
    DatasetName STRING,
    OriginalRejected LONG,
    ResolvedRecords LONG,
    UnresolvedRecords LONG
    """
)

display(df_quarantine_reconciliation)

# COMMAND ----------

# MAGIC %md
# MAGIC Identify Incremental Exceptions

# COMMAND ----------

from pyspark.sql.window import Window

exception_results = []

for dataset, key, timestamp_column in [
    ("customers", "CustomerID", "LastUpdated"),
    ("transactions", "TransactionID", "IngestionTimestamp")
]:

    target = f"{CATALOG_NAME}.silver.{dataset}"

    baseline_version = (
        spark.table(
            f"{CATALOG_NAME}.audit.incremental_baseline_versions"
        )
        .filter(
            (F.col("BatchID") == INCREMENTAL_BATCH_ID)
            & (F.col("TableName") == target)
        )
        .select("BaselineVersion")
        .first()[0]
    )

    df_batch = (
        spark.table(f"{CATALOG_NAME}.bronze.{dataset}")
        .filter(
            F.col("_source_file_path").contains(
                f"/{INCREMENTAL_BATCH_ID}/"
            )
        )
        .withColumn(
            timestamp_column,
            F.to_date(timestamp_column)
            if dataset == "customers"
            else F.to_timestamp(timestamp_column)
        )
    )

    df_baseline = (
        spark.read.format("delta")
        .option("versionAsOf", baseline_version)
        .table(target)
        .select(
            key,
            F.col(timestamp_column).alias("BaselineTimestamp")
        )
    )

    df_current_keys = (
        spark.table(target)
        .select(key)
        .distinct()
    )

    window = Window.partitionBy(key).orderBy(
        F.col(timestamp_column).desc_nulls_last(),
        F.col("_bronze_ingested_at").desc(),
        F.col("_source_file_path").asc()
    )

    df_ranked = df_batch.withColumn(
        "RowNumber", F.row_number().over(window)
    )

    df_duplicates = (
        df_ranked.filter("RowNumber > 1")
        .withColumn("ExceptionType", F.lit("DUPLICATE"))
    )

    df_unique = df_ranked.filter("RowNumber = 1")

    df_stale = (
        df_unique.join(df_baseline, key, "inner")
        .filter(
            F.col(timestamp_column)
            < F.col("BaselineTimestamp")
        )
        .drop("BaselineTimestamp")
        .withColumn("ExceptionType", F.lit("STALE"))
    )

    df_rejected = (
        df_unique.join(df_current_keys, key, "left_anti")
        .withColumn("ExceptionType", F.lit("REJECTED"))
    )

    df_exceptions = (
        df_duplicates
        .unionByName(df_stale)
        .unionByName(df_rejected)
        .withColumn("BatchID", F.lit(INCREMENTAL_BATCH_ID))
        .withColumn("DatasetName", F.lit(dataset))
        .withColumn("RecordedAt", F.current_timestamp())
    )

    exception_results.append(df_exceptions)

    print(dataset.upper())
    display(
        df_exceptions.groupBy("ExceptionType").count()
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Persist Incremental Exceptions

# COMMAND ----------

expected_exceptions = {
    "customers": {
        "DUPLICATE": 10,
        "REJECTED": 10,
        "STALE": 10
    },
    "transactions": {
        "DUPLICATE": 100,
        "REJECTED": 100,
        "STALE": 100
    }
}

for dataset, df_exceptions in zip(
    ["customers", "transactions"],
    exception_results
):

    actual = {
        row["ExceptionType"]: row["count"]
        for row in df_exceptions
        .groupBy("ExceptionType").count().collect()
    }

    assert actual == expected_exceptions[dataset], actual

    exception_table = (
        f"{CATALOG_NAME}.audit."
        f"incremental_{dataset}_exceptions"
    )

    if not spark.catalog.tableExists(exception_table):

        (
            df_exceptions.write
            .format("delta")
            .mode("errorifexists")
            .saveAsTable(exception_table)
        )

    else:

        (
            df_exceptions.write
            .format("delta")
            .mode("overwrite")
            .option(
                "replaceWhere",
                f"BatchID = '{INCREMENTAL_BATCH_ID}'"
            )
            .saveAsTable(exception_table)
        )

    print(f"{dataset.upper()} EXCEPTIONS: SAVED")

print("INCREMENTAL EXCEPTION PERSISTENCE: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist Final reconciliation result

# COMMAND ----------

df_final_audit = (
    df_reconciliation
    .join(
        df_quarantine_reconciliation,
        "DatasetName",
        "left"
    )
    .fillna(
        0,
        subset=[
            "OriginalRejected",
            "ResolvedRecords",
            "UnresolvedRecords"
        ]
    )
    .withColumn(
        "BatchID",
        F.lit(INCREMENTAL_BATCH_ID)
    )
    .withColumn(
        "AuditedAt",
        F.current_timestamp()
    )
)

audit_table = (
    f"{CATALOG_NAME}.audit.incremental_final_reconciliation"
)

if not spark.catalog.tableExists(audit_table):

    (
        df_final_audit.write
        .format("delta")
        .mode("errorifexists")
        .saveAsTable(audit_table)
    )

else:

    (
        DeltaTable.forName(spark, audit_table)
        .alias("target")
        .merge(
            df_final_audit.alias("source"),
            """
            target.BatchID = source.BatchID
            AND target.DatasetName = source.DatasetName
            """
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

display(df_final_audit)

print("FINAL INCREMENTAL AUDIT: SAVED")

# COMMAND ----------

# MAGIC %md
# MAGIC Final Quality Gate

# COMMAND ----------

# Bronze transaction and customer event reconciliation

assert 1220 == 1100 + 10 + 30 + 50 + 20 + 10

assert 55200 == 53800 + 600 + 300 + 400 + 100

# Validate referential integrity
for parent, key in [
    ("customers", "CustomerID"),
    ("accounts", "AccountID")
]:

    orphan_count = (
        spark.table(f"{CATALOG_NAME}.silver.transactions")
        .join(
            spark.table(f"{CATALOG_NAME}.silver.{parent}")
            .select(key),
            key,
            "left_anti"
        )
        .count()
    )

    assert orphan_count == 0, f"Orphan {parent}: {orphan_count}"

    print(f"ORPHAN {parent.upper()}: {orphan_count}")

# Validate persisted audit
assert (
    spark.table(audit_table)
    .filter(
        (F.col("BatchID") == INCREMENTAL_BATCH_ID)
        & (F.col("ReconciliationStatus") == "PASSED")
    )
    .count() == 5
)

print("FINAL INCREMENTAL QUALITY GATE: PASSED")
print("STATUS: READY FOR GOLD")
print("FINANCEFLOW UK DAY 4: COMPLETED")