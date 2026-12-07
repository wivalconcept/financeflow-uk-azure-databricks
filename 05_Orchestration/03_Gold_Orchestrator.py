# Databricks notebook source
# MAGIC %md
# MAGIC Load configuration

# COMMAND ----------

# MAGIC %run ./00_Orchestration_Configuration $processing_mode="VALIDATION"

# COMMAND ----------

# MAGIC %md
# MAGIC Configure Gold notebook dependencies

# COMMAND ----------

gold_notebooks = [
    ("Build Dimensions", "../04_Gold/01_Build_Dimensions"),
    ("Build Fact Transactions", "../04_Gold/02_Build_Fact_Transactions"),
    ("Business KPIs", "../04_Gold/03_Business_KPIs"),
    ("Gold Reconciliation", "../04_Gold/05_Gold_Reconciliation")
]

for name, path in gold_notebooks:
    print(f"{name}: {path}")

# COMMAND ----------

# MAGIC %md
# MAGIC Create Gold execution functions

# COMMAND ----------

def execute_gold_pipeline():

    for name, path in gold_notebooks:

        print(f"STARTING: {name}")

        result = dbutils.notebook.run(
            path,
            timeout_seconds=900
        )

        print(f"COMPLETED: {name}")

    print("GOLD PIPELINE EXECUTION: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate Gold readiness

# COMMAND ----------

from pyspark.sql import functions as F

gold_manifest = [
    ("dim_date", "DateKey", 1095),
    ("dim_customer", "CustomerKey", 1151),
    ("dim_account", "AccountKey", 1500),
    ("dim_branch", "BranchKey", 30),
    ("fact_transactions", "TransactionID", 53800)
]

gold_results = []

for table, key, expected in gold_manifest:

    metrics = (
        spark.table(f"{CATALOG_NAME}.gold.{table}")
        .agg(
            F.count("*").alias("TotalRecords"),
            F.countDistinct(key).alias("UniqueKeys")
        )
        .first()
    )

    status = (
        "PASSED"
        if metrics["TotalRecords"] == expected
        and metrics["UniqueKeys"] == expected
        else "FAILED"
    )

    gold_results.append((
        table,
        expected,
        metrics["TotalRecords"],
        metrics["UniqueKeys"],
        status
    ))

df_gold_execution = spark.createDataFrame(
    gold_results,
    """
    TableName STRING,
    ExpectedRecords LONG,
    ActualRecords LONG,
    UniqueKeys LONG,
    ExecutionStatus STRING
    """
)

display(df_gold_execution)

assert (
    df_gold_execution
    .filter("ExecutionStatus != 'PASSED'")
    .count() == 0
)

print("GOLD ORCHESTRATION VALIDATION: PASSED")
print("STATUS: READY FOR FINAL QUALITY GATE")