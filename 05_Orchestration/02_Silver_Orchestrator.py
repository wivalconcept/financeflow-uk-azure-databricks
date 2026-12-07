# Databricks notebook source
# MAGIC %md
# MAGIC Load Configuration

# COMMAND ----------

# MAGIC %run ./00_Orchestration_Configuration $processing_mode="VALIDATION"

# COMMAND ----------

# MAGIC %md
# MAGIC Validate Silver data quality

# COMMAND ----------

from pyspark.sql import functions as F

silver_manifest = [
    ("customers", ["CustomerID"]),
    ("branches", ["BranchID"]),
    ("accounts", ["AccountID"]),
    ("transactions", ["TransactionID"]),
    ("exchange_rates", ["RateDate", "Currency"])
]

silver_results = []

for dataset, keys in silver_manifest:

    df = spark.table(
        f"{CATALOG_NAME}.silver.{dataset}"
    )

    metrics = df.agg(
        F.count("*").alias("TotalRecords"),

        F.countDistinct(*keys).alias("UniqueKeys"),

        F.count_if(
            ~F.col("DataQualityStatus").eqNullSafe("PASSED")
        ).alias("InvalidRecords")

    ).first().asDict()

    status = (
        "PASSED"
        if metrics["TotalRecords"] > 0
        and metrics["TotalRecords"] == metrics["UniqueKeys"]
        and metrics["InvalidRecords"] == 0
        else "FAILED"
    )

    silver_results.append((
        dataset,
        metrics["TotalRecords"],
        metrics["UniqueKeys"],
        metrics["InvalidRecords"],
        status
    ))

df_silver_execution = spark.createDataFrame(
    silver_results,
    """
    Dataset STRING,
    TotalRecords LONG,
    UniqueKeys LONG,
    InvalidRecords LONG,
    ExecutionStatus STRING
    """
)

display(df_silver_execution)

assert (
    df_silver_execution
    .filter("ExecutionStatus = 'FAILED'")
    .count() == 0
)

print("SILVER DATA QUALITY: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Check Bronze-to-Silver reconciliation

# COMMAND ----------

df_batch_audit = (
    spark.table(
        f"{CATALOG_NAME}.audit.incremental_final_reconciliation"
    )
    .filter(F.col("BatchID") == BATCH_ID)
)

audit_records = df_batch_audit.collect()

assert len(audit_records) == 5

dataset_mapping = {
    "Customers": "customers",
    "Branches": "branches",
    "Accounts": "accounts",
    "Transactions": "transactions",
    "Exchange Rates": "exchange_rates"
}

assert {r["DatasetName"] for r in audit_records} == set(dataset_mapping)

for row in audit_records:

    dataset = dataset_mapping[row["DatasetName"]]

    bronze_count = spark.table(
        f"{CATALOG_NAME}.bronze.{dataset}"
    ).count()

    silver_count = spark.table(
        f"{CATALOG_NAME}.silver.{dataset}"
    ).count()

    assert row["ReconciliationStatus"] == "PASSED"

    assert bronze_count == row["ActualBronze"], (
        f"Unreconciled Bronze data: {dataset}"
    )

    assert silver_count == row["ActualSilver"], (
        f"Unreconciled Silver data: {dataset}"
    )

    print(f"{dataset.upper()}: RECONCILED")

print("SILVER ORCHESTRATION VALIDATION: PASSED")
print("STATUS: READY FOR GOLD")