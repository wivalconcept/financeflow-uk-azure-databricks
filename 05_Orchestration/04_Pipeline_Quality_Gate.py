# Databricks notebook source
# MAGIC %md
# MAGIC Load Configuration

# COMMAND ----------

# MAGIC %run ./00_Orchestration_Configuration $processing_mode="VALIDATION"

# COMMAND ----------

# MAGIC %md
# MAGIC Validate Final Pipeline

# COMMAND ----------

from pyspark.sql import functions as F

audit = (
    spark.table(f"{CATALOG_NAME}.audit.gold_reconciliation")
    .filter(F.col("BatchID") == BATCH_ID)
    .collect()
)

assert len(audit) == 1, "Missing or duplicate batch audit"

audit = audit[0].asDict()

fact_count = spark.table(
    f"{CATALOG_NAME}.gold.fact_transactions"
).count()

silver_count = spark.table(
    f"{CATALOG_NAME}.silver.transactions"
).count()

quality_checks = [
    ("Financial reconciliation",
     audit["FinancialReconciliation"] == "PASSED"),

    ("Referential integrity",
     audit["ReferentialIntegrity"] == "PASSED"),

    ("Dimension validation",
     audit["DimensionsValidated"] == 4),

    ("Reporting views validation",
     audit["ReportingViewsValidated"] == 7),

    ("Silver to Gold consistency",
     silver_count == fact_count),

    ("Audit consistency",
     fact_count == audit["TotalTransactions"]),

    ("Pipeline readiness",
     audit["PipelineStatus"] == "READY_FOR_ORCHESTRATION")
]

df_pipeline_gate = spark.createDataFrame(
    [
        (name, "PASSED" if passed else "FAILED")
        for name, passed in quality_checks
    ],
    ["QualityCheck", "Status"]
)

display(df_pipeline_gate)

assert all(passed for _, passed in quality_checks), (
    "PIPELINE QUALITY GATE FAILED"
)

print("BATCH ID:", BATCH_ID)
print("TOTAL TRANSACTIONS:", fact_count)
print("CUSTOMER HISTORY:", audit["CustomerHistoryStatus"])
print("FINAL PIPELINE QUALITY GATE: PASSED")
print("STATUS: READY FOR REPORTING")