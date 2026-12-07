# Databricks notebook source
# MAGIC %md
# MAGIC Load the CDC preparation notebook

# COMMAND ----------

# MAGIC %run ./04_CDC_Fundamentals

# COMMAND ----------

# MAGIC %md
# MAGIC Prepare the MERGE source

# COMMAND ----------

df_customer_merge_source = (
    df_customer_cdc
    .filter(
        F.col("CDCAction").isin(
            "INSERT", "UPDATE", "RECOVER"
        )
    )
    .select(*spark.table(customer_target).columns)
)

assert df_customer_merge_source.count() == 170

assert (
    df_customer_merge_source
    .select("CustomerID")
    .distinct()
    .count() == 170
)

df_customer_merge_source.createOrReplaceTempView(
    "tmp_customer_merge_source"
)

print("MERGE SOURCE: READY")

# COMMAND ----------

# MAGIC %md
# MAGIC Execute Delta Merge

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO financeflow.silver.customers AS target
# MAGIC
# MAGIC USING tmp_customer_merge_source AS source
# MAGIC
# MAGIC ON target.CustomerID = source.CustomerID
# MAGIC
# MAGIC WHEN MATCHED
# MAGIC     AND source.LastUpdated > target.LastUpdated
# MAGIC THEN UPDATE SET *
# MAGIC
# MAGIC WHEN NOT MATCHED
# MAGIC THEN INSERT *;

# COMMAND ----------

# MAGIC %md
# MAGIC Validate Result andInspect Delta History

# COMMAND ----------

df_customers_after_merge = spark.table(customer_target)

customer_metrics = (
    df_customers_after_merge
    .agg(
        F.count("*").alias("TotalCustomers"),
        F.countDistinct("CustomerID").alias("UniqueCustomers")
    )
    .first()
)

assert customer_metrics["TotalCustomers"] == 1100
assert customer_metrics["UniqueCustomers"] == 1100

display(
    DeltaTable.forName(spark, customer_target)
    .history(1)
    .select(
        "version",
        "timestamp",
        "operation",
        "operationMetrics"
    )
)

print("TOTAL CUSTOMERS:", customer_metrics["TotalCustomers"])
print("UNIQUE CUSTOMERS:", customer_metrics["UniqueCustomers"])
print("SCD TYPE 1: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Test Merge Idempotency

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO financeflow.silver.customers AS target
# MAGIC
# MAGIC USING tmp_customer_merge_source AS source
# MAGIC
# MAGIC ON target.CustomerID = source.CustomerID
# MAGIC
# MAGIC WHEN MATCHED
# MAGIC     AND source.LastUpdated > target.LastUpdated
# MAGIC THEN UPDATE SET *
# MAGIC
# MAGIC WHEN NOT MATCHED
# MAGIC THEN INSERT *;