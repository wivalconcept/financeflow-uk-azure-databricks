# Databricks notebook source
# MAGIC %md
# MAGIC Load Gold Configuration

# COMMAND ----------

# MAGIC %run ./00_Gold_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect current physical storage

# COMMAND ----------

fact_table = GOLD_TABLES["transactions"]

df_before_optimisation = (
    spark.sql(f"DESCRIBE DETAIL {fact_table}")
    .select(
        "numFiles",
        "sizeInBytes",
        "partitionColumns",
        "clusteringColumns"
    )
)

before_metrics = df_before_optimisation.first().asDict()

display(df_before_optimisation)

print("Size in MB:",
      round(before_metrics["sizeInBytes"] / 1024**2, 2))

# COMMAND ----------

# MAGIC %md
# MAGIC Examine the query execution plan

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC EXPLAIN FORMATTED
# MAGIC
# MAGIC SELECT
# MAGIC     b.Region,
# MAGIC     SUM(f.CompletedAmountGBP) AS CompletedValueGBP
# MAGIC
# MAGIC FROM financeflow.gold.fact_transactions f
# MAGIC
# MAGIC JOIN financeflow.gold.dim_branch b
# MAGIC     ON f.BranchKey = b.BranchKey
# MAGIC
# MAGIC WHERE f.TransactionDate >= DATE '2026-11-01'
# MAGIC
# MAGIC GROUP BY b.Region;

# COMMAND ----------

# MAGIC %md
# MAGIC Enable liquid clustering

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC ALTER TABLE financeflow.gold.fact_transactions
# MAGIC
# MAGIC CLUSTER BY (TransactionDate, AccountKey);

# COMMAND ----------

# MAGIC %md
# MAGIC Optimise the Delta table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC OPTIMIZE financeflow.gold.fact_transactions;

# COMMAND ----------

# MAGIC %md
# MAGIC Compare storage and validate financial integrity

# COMMAND ----------

after_metrics = (
    spark.sql(f"DESCRIBE DETAIL {fact_table}")
    .select(
        "numFiles",
        "sizeInBytes",
        "clusteringColumns"
    )
    .first()
    .asDict()
)

df_optimisation_summary = spark.createDataFrame([
    (
        "Number of files",
        float(before_metrics["numFiles"]),
        float(after_metrics["numFiles"])
    ),
    (
        "Storage size (MB)",
        round(before_metrics["sizeInBytes"] / 1024**2, 2),
        round(after_metrics["sizeInBytes"] / 1024**2, 2)
    )
], ["Metric", "Before", "After"])

display(df_optimisation_summary)

print("Clustering columns:",
      after_metrics["clusteringColumns"])

from decimal import Decimal

metrics = (
    spark.table(fact_table)
    .agg(
        F.count("*").alias("TotalTransactions"),
        F.countDistinct("TransactionID").alias("UniqueTransactions"),
        F.sum("AmountGBP").alias("TotalValueGBP"),
        F.sum("CompletedAmountGBP").alias("CompletedValueGBP"),
        F.sum("NetFlowGBP").alias("NetFlowGBP")
    )
    .first()
)

assert metrics["TotalTransactions"] == 53800
assert metrics["UniqueTransactions"] == 53800
assert metrics["TotalValueGBP"] == Decimal("115369712.24")
assert metrics["CompletedValueGBP"] == Decimal("104673533.08")
assert metrics["NetFlowGBP"] == Decimal("-54904439.84")

print("FINANCIAL INTEGRITY: PASSED")
print("GOLD PERFORMANCE OPTIMISATION: COMPLETED")