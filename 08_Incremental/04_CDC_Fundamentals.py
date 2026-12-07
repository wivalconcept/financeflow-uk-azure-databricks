# Databricks notebook source
# MAGIC %md
# MAGIC Configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Quality Utilities

# COMMAND ----------

# MAGIC %run ../00_Configuration/02_Data_Quality_Utilities

# COMMAND ----------

# MAGIC %md
# MAGIC Load and standardise incremental customers

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable
from datetime import date

INCREMENTAL_BATCH_ID = "FINANCEFLOW_INC_001"
INCREMENTAL_BATCH_DATE = date(2026, 12, 1)

customer_target = f"{CATALOG_NAME}.silver.customers"

df_customer_batch = (
    spark.table(f"{CATALOG_NAME}.bronze.customers")
    .filter(
        F.col("_source_file_path").contains(
            f"/{INCREMENTAL_BATCH_ID}/"
        )
    )
)

df_customer_standardised = (
    df_customer_batch
    .withColumn("CustomerID", standardise_text("CustomerID"))
    .withColumn("FirstName", standardise_name("FirstName"))
    .withColumn("LastName", standardise_name("LastName"))
    .withColumn("Email", F.lower(F.trim("Email")))
    .withColumn("Age", F.expr("try_cast(Age AS INT)"))
    .withColumn("City", standardise_name("City"))
    .withColumn("Country", standardise_name("Country"))
    .withColumn("CustomerSegment", standardise_text("CustomerSegment"))
    .withColumn("RiskRating", standardise_text("RiskRating"))
    .withColumn("CustomerStatus", standardise_text("CustomerStatus"))
    .withColumn("CustomerSince", F.expr("try_cast(CustomerSince AS DATE)"))
    .withColumn("LastUpdated", F.expr("try_cast(LastUpdated AS DATE)"))
    .withColumn(
        "EmailMissingFlag",
        is_missing("Email").cast("int")
    )
    .withColumn(
        "CityMissingFlag",
        is_missing("City").cast("int")
    )
    .withColumn(
        "City",
        F.when(is_missing("City"), "UNKNOWN")
        .otherwise(F.col("City"))
    )
    .withColumn(
        "RequiresReview",
        (F.col("EmailMissingFlag") == 1)
        | (F.col("CityMissingFlag") == 1)
    )
)

print("Incoming customers:", df_customer_standardised.count())

# COMMAND ----------

# MAGIC %md
# MAGIC Deduplicate and apply quality rules

# COMMAND ----------

customer_window = (
    Window.partitionBy("CustomerID")
    .orderBy(
        F.col("LastUpdated").desc_nulls_last(),
        F.col("_bronze_ingested_at").desc(),
        F.col("_source_file_path").asc()
    )
)

df_ranked_customers = (
    df_customer_standardised
    .withColumn("RowNumber", F.row_number().over(customer_window))
)

df_customer_duplicates = (
    df_ranked_customers
    .filter(F.col("RowNumber") > 1)
    .drop("RowNumber")
)

df_customer_deduplicated = (
    df_ranked_customers
    .filter(F.col("RowNumber") == 1)
    .drop("RowNumber")
)

customer_rules = {
    "MISSING_CUSTOMER_ID": is_missing("CustomerID"),

    "MISSING_FIRST_NAME": is_missing("FirstName"),

    "MISSING_LAST_NAME": is_missing("LastName"),

    "INVALID_AGE":
        F.col("Age").isNull()
        | ~F.col("Age").between(18, 120),

    "INVALID_RISK_RATING":
        is_missing("RiskRating")
        | ~F.col("RiskRating").isin("LOW", "MEDIUM", "HIGH"),

    "INVALID_CUSTOMER_SEGMENT":
        is_missing("CustomerSegment")
        | ~F.col("CustomerSegment").isin(
            "RETAIL", "PREMIUM", "BUSINESS"
        ),

    "INVALID_CUSTOMER_STATUS":
        is_missing("CustomerStatus")
        | ~F.col("CustomerStatus").isin(
            "ACTIVE", "INACTIVE", "SUSPENDED"
        ),

    "INVALID_CUSTOMER_SINCE":
        F.col("CustomerSince").isNull()
        | (F.col("CustomerSince") > F.lit(INCREMENTAL_BATCH_DATE)),

    "INVALID_LAST_UPDATED":
        F.col("LastUpdated").isNull()
        | (F.col("LastUpdated") < F.col("CustomerSince"))
        | (F.col("LastUpdated") > F.lit(INCREMENTAL_BATCH_DATE)),

    "RESCUED_DATA":
        F.col("_rescued_data").isNotNull()
}

df_customer_quality = apply_quality_rules(
    df_customer_deduplicated,
    customer_rules
)

df_valid_customer_changes, df_invalid_customer_changes = (
    split_quality_records(df_customer_quality)
)

print("Duplicates:", df_customer_duplicates.count())
print("Valid changes:", df_valid_customer_changes.count())
print("Rejected changes:", df_invalid_customer_changes.count())

# COMMAND ----------

# MAGIC %md
# MAGIC Classify CDC Actions

# COMMAND ----------

df_current_customers = (
    spark.table(customer_target)
    .select(
        "CustomerID",
        F.col("LastUpdated").alias("TargetLastUpdated"),
        F.lit(True).alias("TargetExists")
    )
)

df_previous_rejections = (
    spark.table(f"{CATALOG_NAME}.silver.customers_rejected")
    .select("CustomerID")
    .distinct()
    .withColumn("PreviouslyRejected", F.lit(True))
)

df_customer_cdc = (
    df_valid_customer_changes
    .join(df_current_customers, "CustomerID", "left")
    .join(df_previous_rejections, "CustomerID", "left")
    .withColumn(
        "CDCAction",

        F.when(
            F.col("TargetExists").isNull()
            & F.col("PreviouslyRejected").isNotNull(),
            "RECOVER"
        )
        .when(
            F.col("TargetExists").isNull(),
            "INSERT"
        )
        .when(
            F.col("LastUpdated") > F.col("TargetLastUpdated"),
            "UPDATE"
        )
        .when(
            F.col("LastUpdated") < F.col("TargetLastUpdated"),
            "IGNORE_STALE"
        )
        .otherwise("REVIEW_SAME_TIMESTAMP")
    )
)

display(
    df_customer_cdc
    .groupBy("CDCAction")
    .count()
    .orderBy(F.desc("count"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC Consolidate CDC quality gate

# COMMAND ----------

expected_actions = {
    "INSERT": 100,
    "UPDATE": 50,
    "RECOVER": 20,
    "IGNORE_STALE": 10
}

actual_actions = {
    row["CDCAction"]: row["count"]
    for row in (
        df_customer_cdc
        .groupBy("CDCAction")
        .count()
        .collect()
    )
}

assert actual_actions == expected_actions

assert df_customer_duplicates.count() == 10

assert df_invalid_customer_changes.count() == 10

assert sum(actual_actions.values()) + 10 + 10 == 200

print("CUSTOMER CDC CLASSIFICATION: PASSED")
print("NEW CUSTOMERS: 100")
print("CUSTOMER UPDATES: 50")
print("RECOVERED CUSTOMERS: 20")
print("STALE UPDATES: 10")
print("REJECTED RECORDS: 10")
print("DUPLICATES: 10")
print("STATUS: READY FOR DELTA MERGE")