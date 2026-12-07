# Databricks notebook source
# MAGIC %md
# MAGIC Configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Retrieve Original customer snapshot

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable
from datetime import date

INCREMENTAL_BATCH_ID = "FINANCEFLOW_INC_001"
INCREMENTAL_BATCH_DATE = date(2026, 12, 1)

customer_table = f"{CATALOG_NAME}.silver.customers"

history_table = f"{CATALOG_NAME}.silver.customers_history"

df_baseline_version = (
    spark.table(
        f"{CATALOG_NAME}.audit.incremental_baseline_versions"
    )
    .filter(
        (F.col("BatchID") == INCREMENTAL_BATCH_ID)
        & (F.col("TableName") == customer_table)
    )
)

display(df_baseline_version)

# COMMAND ----------

# MAGIC %md
# MAGIC Reconstruct the original customer dimension

# COMMAND ----------

baseline_version = (
    df_baseline_version
    .select("BaselineVersion")
    .first()[0]
)

df_original_customers = (
    spark.read
    .format("delta")
    .option("versionAsOf", baseline_version)
    .table(customer_table)
)

df_current_customers = spark.table(customer_table)

assert df_original_customers.count() == 980
assert df_current_customers.count() == 1100

print("Baseline Delta version:", baseline_version)
print("Original customers:", df_original_customers.count())
print("Current customers:", df_current_customers.count())

# COMMAND ----------

# MAGIC %md
# MAGIC Initialise the SCD Type 2 table

# COMMAND ----------

customer_dimension_columns = [
    "CustomerID",
    "FirstName",
    "LastName",
    "Email",
    "Age",
    "City",
    "Country",
    "CustomerSince",
    "CustomerSegment",
    "RiskRating",
    "CustomerStatus",
    "LastUpdated"
]

def add_scd_columns(df):

    return (
        df.select(*customer_dimension_columns)
        .withColumn(
            "EffectiveFrom",
            F.col("LastUpdated")
        )
        .withColumn(
            "EffectiveTo",
            F.lit(None).cast("date")
        )
        .withColumn(
            "IsCurrent",
            F.lit(True)
        )
        .withColumn(
            "CustomerKey",
            F.sha2(
                F.concat_ws(
                    "|",
                    F.col("CustomerID"),
                    F.col("EffectiveFrom").cast("string")
                ),
                256
            )
        )
    )

df_initial_customer_history = add_scd_columns(
    df_original_customers
)

if not spark.catalog.tableExists(history_table):

    (
        df_initial_customer_history.write
        .format("delta")
        .mode("errorifexists")
        .saveAsTable(history_table)
    )

print("Customer history table ready.")

# COMMAND ----------

# MAGIC %md
# MAGIC Detect new and changed coustomers

# COMMAND ----------

tracked_columns = [
    column
    for column in customer_dimension_columns
    if column not in ["CustomerID", "LastUpdated"]
]

def add_business_hash(df):

    return df.withColumn(
        "BusinessHash",
        F.sha2(
            F.to_json(
                F.struct(*tracked_columns),
                {"ignoreNullFields": "false"}
            ),
            256
        )
    )

df_existing_history = (
    spark.table(history_table)
    .filter(F.col("IsCurrent") == True)
)

df_history_comparison = (
    add_business_hash(df_current_customers)
    .alias("source")
    .join(
        add_business_hash(df_existing_history).alias("target"),
        F.col("source.CustomerID")
        == F.col("target.CustomerID"),
        "left"
    )
    .select(
        "source.*",
        F.col("target.CustomerID").alias("TargetCustomerID"),
        F.col("target.BusinessHash").alias("TargetHash"),
        F.col("target.EffectiveFrom").alias("TargetEffectiveFrom")
    )
    .withColumn(
        "SCDAction",
        F.when(
            F.col("TargetCustomerID").isNull(),
            "INSERT"
        )
        .when(
            (F.col("BusinessHash") != F.col("TargetHash"))
            & (
                F.col("LastUpdated")
                > F.col("TargetEffectiveFrom")
            ),
            "UPDATE"
        )
        .when(
            F.col("BusinessHash") != F.col("TargetHash"),
            "REVIEW_CONFLICT"
        )
        .otherwise("UNCHANGED")
    )
)

display(
    df_history_comparison
    .groupBy("SCDAction")
    .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Execute SCD Type 2 Merge

# COMMAND ----------

assert (
    df_history_comparison
    .filter(F.col("SCDAction") == "REVIEW_CONFLICT")
    .count() == 0
)

df_changed_customers = add_scd_columns(
    df_history_comparison
    .filter(F.col("SCDAction") == "UPDATE")
)

df_new_customers = add_scd_columns(
    df_history_comparison
    .filter(F.col("SCDAction") == "INSERT")
)

# Match existing records for expiration
df_expire_stage = (
    df_changed_customers
    .withColumn("MergeKey", F.col("CustomerID"))
)

# Force insertion of new versions
df_insert_stage = (
    df_changed_customers
    .unionByName(df_new_customers)
    .withColumn("MergeKey", F.lit(None).cast("string"))
)

df_scd_stage = (
    df_expire_stage
    .unionByName(df_insert_stage)
)

insert_mapping = {
    column: f"source.`{column}`"
    for column in spark.table(history_table).columns
}

(
    DeltaTable.forName(spark, history_table)
    .alias("target")
    .merge(
        df_scd_stage.alias("source"),
        """
        target.CustomerID = source.MergeKey
        AND target.IsCurrent = true
        """
    )
    .whenMatchedUpdate(
        condition="""
            source.EffectiveFrom > target.EffectiveFrom
        """,
        set={
            "EffectiveTo": "source.EffectiveFrom",
            "IsCurrent": "false"
        }
    )
    .whenNotMatchedInsert(
        condition="source.MergeKey IS NULL",
        values=insert_mapping
    )
    .execute()
)

print("SCD TYPE 2 MERGE: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate Complete Customer History

# COMMAND ----------

df_customer_history = spark.table(history_table)

metrics = (
    df_customer_history
    .agg(
        F.count("*").alias("TotalVersions"),
        F.countDistinct("CustomerID").alias("UniqueCustomers"),
        F.countDistinct("CustomerKey").alias("UniqueVersionKeys"),
        F.count_if(F.col("IsCurrent")).alias("CurrentRecords"),
        F.count_if(~F.col("IsCurrent")).alias("HistoricalRecords")
    )
    .first()
)

print(metrics.asDict())

assert metrics["TotalVersions"] == 1150
assert metrics["UniqueCustomers"] == 1100
assert metrics["UniqueVersionKeys"] == 1150
assert metrics["CurrentRecords"] == 1100
assert metrics["HistoricalRecords"] == 50

assert (
    df_customer_history
    .groupBy("CustomerID")
    .agg(
        F.count_if(F.col("IsCurrent")).alias("CurrentCount")
    )
    .filter(F.col("CurrentCount") != 1)
    .count() == 0
)

assert (
    df_customer_history
    .filter(
        (
            F.col("IsCurrent")
            & F.col("EffectiveTo").isNotNull()
        )
        |
        (
            ~F.col("IsCurrent")
            & (
                F.col("EffectiveTo").isNull()
                | (F.col("EffectiveTo") <= F.col("EffectiveFrom"))
            )
        )
    )
    .count() == 0
)

print("SCD TYPE 2 VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Querry historical customer change

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     CustomerID,
# MAGIC     City,
# MAGIC     CustomerSegment,
# MAGIC     RiskRating,
# MAGIC     CustomerStatus,
# MAGIC     Email,
# MAGIC     EffectiveFrom,
# MAGIC     EffectiveTo,
# MAGIC     IsCurrent
# MAGIC
# MAGIC FROM financeflow.silver.customers_history
# MAGIC
# MAGIC WHERE CustomerID IN (
# MAGIC     SELECT CustomerID
# MAGIC     FROM financeflow.silver.customers_history
# MAGIC     GROUP BY CustomerID
# MAGIC     HAVING COUNT(*) > 1
# MAGIC )
# MAGIC
# MAGIC ORDER BY CustomerID, EffectiveFrom
# MAGIC
# MAGIC LIMIT 20;