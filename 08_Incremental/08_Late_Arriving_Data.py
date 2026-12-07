# Databricks notebook source
# MAGIC %md
# MAGIC Configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Analyse Late arriving Data

# COMMAND ----------

from pyspark.sql import functions as F

INCREMENTAL_BATCH_ID = "FINANCEFLOW_INC_001"

df_late_arrivals = (
    spark.table(f"{CATALOG_NAME}.silver.transactions")
    .filter(
        F.col("_source_file_path").contains(
            f"/{INCREMENTAL_BATCH_ID}/"
        )
        & F.col("TransactionID").between(
            "TXN00054001", "TXN00054300"
        )
    )
    .withColumn(
        "ArrivalDate",
        F.to_date("IngestionTimestamp")
    )
    .withColumn(
        "DelayDays",
        F.datediff("ArrivalDate", "TransactionDate")
    )
    .withColumn(
        "DelayCategory",
        F.when(F.col("DelayDays") <= 7, "01-07 Days")
        .when(F.col("DelayDays") <= 14, "08-14 Days")
        .when(F.col("DelayDays") <= 21, "15-21 Days")
        .otherwise("22-30 Days")
    )
)

display(
    df_late_arrivals
    .groupBy("DelayCategory")
    .agg(
        F.count("*").alias("TransactionCount"),
        F.sum("AmountGBP").alias("TransactionValueGBP")
    )
    .orderBy("DelayCategory")
)

assert df_late_arrivals.count() == 300

assert (
    df_late_arrivals
    .filter(
        F.col("DelayDays").isNull()
        | ~F.col("DelayDays").between(1, 30)
        | F.col("RateToGBP").isNull()
    )
    .count() == 0
)

print("LATE ARRIVAL VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist the Late arrival monitoring Audit

# COMMAND ----------

df_late_arrival_audit = (
    df_late_arrivals
    .agg(
        F.count("*").alias("LateTransactionCount"),
        F.min("DelayDays").alias("MinimumDelayDays"),
        F.max("DelayDays").alias("MaximumDelayDays"),
        F.round(F.avg("DelayDays"), 2).alias("AverageDelayDays"),
        F.sum("AmountGBP").alias("TotalTransactionValueGBP")
    )
    .withColumn("BatchID", F.lit(INCREMENTAL_BATCH_ID))
    .withColumn("AuditedAt", F.current_timestamp())
)

audit_table = f"{CATALOG_NAME}.audit.late_arrival_audit"

if not spark.catalog.tableExists(audit_table):

    (
        df_late_arrival_audit.write
        .format("delta")
        .mode("errorifexists")
        .saveAsTable(audit_table)
    )

else:

    (
        df_late_arrival_audit.write
        .format("delta")
        .mode("overwrite")
        .option(
            "replaceWhere",
            f"BatchID = '{INCREMENTAL_BATCH_ID}'"
        )
        .saveAsTable(audit_table)
    )

display(df_late_arrival_audit)

print("LATE ARRIVAL MONITORING: COMPLETED")