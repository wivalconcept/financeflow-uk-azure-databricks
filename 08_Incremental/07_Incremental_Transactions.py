# Databricks notebook source
# MAGIC %md
# MAGIC Configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Load quality Utilities

# COMMAND ----------

# MAGIC %run ../00_Configuration/02_Data_Quality_Utilities

# COMMAND ----------

# MAGIC %md
# MAGIC Load and deduplicate incoming transactions

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable
from datetime import date

spark.conf.set("spark.sql.session.timeZone", "UTC")

INCREMENTAL_BATCH_ID = "FINANCEFLOW_INC_001"
INCREMENTAL_BATCH_DATE = date(2026, 12, 1)

transaction_target = f"{CATALOG_NAME}.silver.transactions"

transaction_rejected_table = (
    f"{CATALOG_NAME}.silver.transactions_rejected"
)

df_transaction_batch = (
    spark.table(f"{CATALOG_NAME}.bronze.transactions")
    .filter(
        F.col("_source_file_path").contains(
            f"/{INCREMENTAL_BATCH_ID}/"
        )
    )
)

transaction_window = (
    Window.partitionBy("TransactionID")
    .orderBy(
        F.col("IngestionTimestamp").desc_nulls_last(),
        F.col("_bronze_ingested_at").desc(),
        F.col("_source_file_path").asc()
    )
)

df_ranked_transactions = (
    df_transaction_batch
    .withColumn(
        "RowNumber",
        F.row_number().over(transaction_window)
    )
)

df_incremental_duplicates = (
    df_ranked_transactions
    .filter(F.col("RowNumber") > 1)
    .drop("RowNumber")
)

df_incremental_deduplicated = (
    df_ranked_transactions
    .filter(F.col("RowNumber") == 1)
    .drop("RowNumber")
)

assert df_transaction_batch.count() == 5000
assert df_incremental_duplicates.count() == 100
assert df_incremental_deduplicated.count() == 4900

print("INCOMING TRANSACTIONS: 5000")
print("DUPLICATES: 100")
print("DEDUPLICATED TRANSACTIONS: 4900")

# COMMAND ----------

# MAGIC %md
# MAGIC Classify incremental CDC actions

# COMMAND ----------

df_current_transaction_keys = (
    spark.table(transaction_target)
    .select(
        "TransactionID",
        F.col("IngestionTimestamp").alias(
            "TargetIngestionTimestamp"
        ),
        F.lit(True).alias("TargetExists")
    )
)

df_transaction_cdc = (
    df_incremental_deduplicated
    .join(
        df_current_transaction_keys,
        "TransactionID",
        "left"
    )
    .withColumn(
        "CDCAction",
        F.when(
            F.col("TargetExists").isNull(),
            "INSERT_CANDIDATE"
        )
        .when(
            F.col("IngestionTimestamp")
            > F.col("TargetIngestionTimestamp"),
            "UPDATE_CANDIDATE"
        )
        .when(
            F.col("IngestionTimestamp")
            < F.col("TargetIngestionTimestamp"),
            "IGNORE_STALE"
        )
        .otherwise("REVIEW_SAME_TIMESTAMP")
    )
)

display(
    df_transaction_cdc
    .groupBy("CDCAction")
    .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Prepare transaction for silver processing and recovery

# COMMAND ----------

df_transaction_candidates = (
    df_transaction_cdc
    .filter(
        F.col("CDCAction").isin(
            "INSERT_CANDIDATE",
            "UPDATE_CANDIDATE"
        )
    )
)

df_recovered_account_ids = (
    spark.table(f"{CATALOG_NAME}.silver.accounts_rejected")
    .select("AccountID")
    .distinct()
    .join(
        spark.table(f"{CATALOG_NAME}.silver.accounts")
        .select("AccountID"),
        "AccountID",
        "left_semi"
    )
)

df_recovery_candidates = (
    spark.table(transaction_rejected_table)
    .join(
        df_recovered_account_ids,
        "AccountID",
        "left_semi"
    )
)

print(
    "Incremental processing candidates:",
    df_transaction_candidates.count()
)

print(
    "Historical recovery candidates:",
    df_recovery_candidates.count()
)

display(
    df_recovery_candidates
    .select(
        F.explode("RejectionReasons").alias("Reason")
    )
    .groupBy("Reason")
    .count()
    .orderBy(F.desc("count"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect existing Silver transaction schema

# COMMAND ----------

spark.table(transaction_target).printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Combine incremental and historical recovery candidates

# COMMAND ----------

df_bronze_transactions = spark.table(
    f"{CATALOG_NAME}.bronze.transactions"
)

bronze_columns = df_bronze_transactions.columns

df_recovery_ids = (
    df_recovery_candidates
    .select("TransactionID")
    .distinct()
)

df_historical_recovery_source = (
    df_bronze_transactions
    .join(df_recovery_ids, "TransactionID", "left_semi")
    .filter(
        ~F.col("_source_file_path").contains(
            f"/{INCREMENTAL_BATCH_ID}/"
        )
    )
    .withColumn(
        "RowNumber",
        F.row_number().over(transaction_window)
    )
    .filter(F.col("RowNumber") == 1)
    .drop("RowNumber")
    .withColumn("ProcessingCategory", F.lit("RECOVERY"))
)

df_incremental_source = (
    df_transaction_candidates
    .select(*bronze_columns)
    .withColumn("ProcessingCategory", F.lit("INCREMENTAL"))
)

df_combined_transaction_source = (
    df_incremental_source
    .unionByName(df_historical_recovery_source)
)

display(
    df_combined_transaction_source
    .groupBy("ProcessingCategory")
    .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Flatten and Standardise transaction

# COMMAND ----------

metadata_columns = [
    "_source_file_name",
    "_source_file_path",
    "_source_file_size",
    "_source_file_modified_at",
    "_bronze_ingested_at",
    "_rescued_data"
]

df_flattened_transactions = (
    df_combined_transaction_source
    .select(
        "TransactionID",
        "AccountID",
        "CustomerID",
        "TransactionTimestamp",

        F.col("Payment.Amount").alias("Amount"),
        F.col("Payment.Currency").alias("Currency"),
        F.col("Payment.TransactionType").alias("TransactionType"),
        F.col("Payment.PaymentMethod").alias("PaymentMethod"),
        F.col("Payment.Status").alias("TransactionStatus"),

        F.col("Merchant.MerchantID").alias("MerchantID"),
        F.col("Merchant.MerchantName").alias("MerchantName"),
        F.col("Merchant.Category").alias("MerchantCategory"),

        F.col("Location.City").alias("TransactionCity"),
        F.col("Location.Country").alias("TransactionCountry"),

        "Channel",
        "RiskIndicators",
        "DeviceMetadata",
        "IngestionTimestamp",
        "ProcessingCategory",

        *metadata_columns
    )
    .withColumn(
        "TransactionDate",
        F.to_date("TransactionTimestamp")
    )
)

for column in [
    "TransactionID",
    "AccountID",
    "CustomerID",
    "Currency",
    "TransactionType",
    "PaymentMethod",
    "TransactionStatus",
    "MerchantID",
    "Channel"
]:
    df_flattened_transactions = (
        df_flattened_transactions
        .withColumn(column, standardise_text(column))
    )

for column in [
    "MerchantName",
    "MerchantCategory",
    "TransactionCity",
    "TransactionCountry"
]:
    df_flattened_transactions = (
        df_flattened_transactions
        .withColumn(column, standardise_name(column))
    )

display(df_flattened_transactions.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC Enrich with Acounts and Customers

# COMMAND ----------

df_account_reference = (
    spark.table(f"{CATALOG_NAME}.silver.accounts")
    .select(
        "AccountID",
        F.col("CustomerID").alias("AccountCustomerID"),
        F.col("BranchID").alias("AccountBranchID"),
        F.col("AccountType").alias("ReferencedAccountType"),
        F.col("Currency").alias("AccountCurrency"),
        F.col("AccountStatus").alias("ReferencedAccountStatus"),
        F.col("OpeningDate").alias("AccountOpeningDate"),
        F.lit(True).alias("AccountReferenceExists")
    )
)

df_rejected_account_reference = (
    spark.table(f"{CATALOG_NAME}.silver.accounts_rejected")
    .select("AccountID")
    .distinct()
    .withColumn("AccountPreviouslyRejected", F.lit(True))
)

df_customer_reference = (
    spark.table(f"{CATALOG_NAME}.silver.customers")
    .select(
        "CustomerID",
        "CustomerSegment",
        "RiskRating",
        "CustomerStatus",
        "RequiresReview",
        F.lit(True).alias("CustomerReferenceExists")
    )
)

df_enriched_transactions = (
    df_flattened_transactions
    .join(df_account_reference, "AccountID", "left")
    .join(df_rejected_account_reference, "AccountID", "left")

    .withColumn(
        "AccountReferenceExists",
        F.coalesce("AccountReferenceExists", F.lit(False))
    )
    .withColumn(
        "AccountPreviouslyRejected",
        F.coalesce("AccountPreviouslyRejected", F.lit(False))
    )
    .withColumn(
        "OriginalCustomerID",
        F.col("CustomerID")
    )
    .withColumn(
        "CustomerIDRecovered",
        is_missing("CustomerID")
        & F.col("AccountCustomerID").isNotNull()
    )
    .withColumn(
        "CustomerID",
        F.when(
            F.col("CustomerIDRecovered"),
            F.col("AccountCustomerID")
        ).otherwise(F.col("CustomerID"))
    )
    .withColumn(
        "AccountReferenceStatus",
        F.when(
            is_missing("AccountID"),
            "MISSING_ACCOUNT_ID"
        )
        .when(
            F.col("AccountReferenceExists"),
            "VALID_ACCOUNT"
        )
        .when(
            F.col("AccountPreviouslyRejected"),
            "QUARANTINED_ACCOUNT"
        )
        .otherwise("ACCOUNT_NOT_FOUND")
    )
    .join(df_customer_reference, "CustomerID", "left")
    .withColumn(
        "CustomerReferenceExists",
        F.coalesce("CustomerReferenceExists", F.lit(False))
    )
)

display(
    df_enriched_transactions
    .groupBy(
        "ProcessingCategory",
        "AccountReferenceStatus"
    )
    .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Apply exchange rates

# COMMAND ----------

df_fx_reference = (
    spark.table(f"{CATALOG_NAME}.silver.exchange_rates")
    .select(
        F.col("RateDate").alias("TransactionDate"),
        "Currency",
        "RateToGBP",
        F.col("Source").alias("ExchangeRateSource")
    )
)

df_transactions_with_fx = (
    df_enriched_transactions
    .join(
        df_fx_reference,
        ["TransactionDate", "Currency"],
        "left"
    )
    .withColumn(
        "ExchangeRateExists",
        F.col("RateToGBP").isNotNull()
    )
    .withColumn(
        "AmountGBP",
        F.round(
            F.col("Amount") * F.col("RateToGBP"),
            2
        ).cast("decimal(20,2)")
    )
    .withColumn(
        "ReportingCurrency",
        F.lit("GBP")
    )
)

display(
    df_transactions_with_fx
    .groupBy(
        "ProcessingCategory",
        "ExchangeRateExists"
    )
    .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Apply consolidated data quality rules

# COMMAND ----------

transaction_rules = {

    "MISSING_TRANSACTION_ID":
        is_missing("TransactionID"),

    "MISSING_ACCOUNT_ID":
        is_missing("AccountID"),

    "ACCOUNT_NOT_FOUND":
        F.col("AccountReferenceStatus") == "ACCOUNT_NOT_FOUND",

    "QUARANTINED_ACCOUNT":
        F.col("AccountReferenceStatus") == "QUARANTINED_ACCOUNT",

    "MISSING_CUSTOMER_ID":
        is_missing("CustomerID"),

    "INVALID_CUSTOMER_REFERENCE":
        ~F.col("CustomerReferenceExists"),

    "CUSTOMER_ACCOUNT_MISMATCH":
        F.col("AccountReferenceExists")
        & ~F.col("CustomerID").eqNullSafe(
            F.col("AccountCustomerID")
        ),

    "INVALID_TRANSACTION_AMOUNT":
        F.col("Amount").isNull()
        | (F.col("Amount") <= 0),

    "INVALID_CURRENCY":
        is_missing("Currency")
        | ~F.col("Currency").isin("GBP", "USD", "EUR"),

    "ACCOUNT_CURRENCY_MISMATCH":
        F.col("AccountReferenceExists")
        & ~F.col("Currency").eqNullSafe(
            F.col("AccountCurrency")
        ),

    "INVALID_TRANSACTION_TIMESTAMP":
        F.col("TransactionTimestamp").isNull(),

    "TRANSACTION_BEFORE_ACCOUNT_OPENING":
        F.col("TransactionDate") < F.col("AccountOpeningDate"),

    "INVALID_TRANSACTION_TYPE":
        is_missing("TransactionType")
        | ~F.col("TransactionType").isin("DEBIT", "CREDIT"),

    "INVALID_TRANSACTION_STATUS":
        is_missing("TransactionStatus")
        | ~F.col("TransactionStatus").isin(
            "COMPLETED", "PENDING", "FAILED", "REVERSED"
        ),

    "INVALID_CHANNEL":
        is_missing("Channel")
        | ~F.col("Channel").isin(
            "MOBILE BANKING",
            "ONLINE BANKING",
            "ATM",
            "BRANCH",
            "POS"
        ),

    "MISSING_EXCHANGE_RATE":
        ~F.col("ExchangeRateExists"),

    "RESCUED_DATA":
        F.col("_rescued_data").isNotNull()
}

df_transaction_quality = apply_quality_rules(
    df_transactions_with_fx,
    transaction_rules
)

df_transactions_passed, df_transactions_rejected = (
    split_quality_records(df_transaction_quality)
)

display(
    df_transaction_quality
    .groupBy(
        "ProcessingCategory",
        "DataQualityStatus"
    )
    .count()
    .orderBy("ProcessingCategory", "DataQualityStatus")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate schema and processing outcome

# COMMAND ----------

target_columns = spark.table(transaction_target).columns

missing_columns = [
    column
    for column in target_columns
    if column not in df_transactions_passed.columns
]

assert not missing_columns, missing_columns

df_transaction_merge_source = (
    df_transactions_passed
    .select(*target_columns)
)

assert (
    df_transaction_merge_source.schema.simpleString()
    == spark.table(transaction_target).schema.simpleString()
)

assert (
    df_transaction_merge_source.count()
    == df_transaction_merge_source
       .select("TransactionID").distinct().count()
)

display(
    df_transaction_quality
    .filter(F.col("DataQualityStatus") == "REJECTED")
    .select(
        "ProcessingCategory",
        F.explode("RejectionReasons").alias("Reason")
    )
    .groupBy("ProcessingCategory", "Reason")
    .count()
    .orderBy("ProcessingCategory", F.desc("count"))
)

print(
    "MERGE SOURCE RECORDS:",
    df_transaction_merge_source.count()
)

print("SCHEMA COMPATIBILITY: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate and Stage Merge source

# COMMAND ----------

df_processing_summary = (
    df_transaction_quality
    .groupBy("ProcessingCategory", "DataQualityStatus")
    .count()
)

display(df_processing_summary)

actual_results = {
    (row["ProcessingCategory"], row["DataQualityStatus"]):
        row["count"]
    for row in df_processing_summary.collect()
}

assert actual_results == {
    ("INCREMENTAL", "PASSED"): 4700,
    ("INCREMENTAL", "REJECTED"): 100,
    ("RECOVERY", "PASSED"): 1098,
    ("RECOVERY", "REJECTED"): 4
}

df_transaction_merge_source.createOrReplaceTempView(
    "tmp_transaction_merge_source"
)

print("TRANSACTION MERGE SOURCE: READY")

# COMMAND ----------

# MAGIC %md
# MAGIC Execute Delta Merge

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO financeflow.silver.transactions AS target
# MAGIC
# MAGIC USING tmp_transaction_merge_source AS source
# MAGIC
# MAGIC ON target.TransactionID = source.TransactionID
# MAGIC
# MAGIC WHEN MATCHED
# MAGIC     AND source.IngestionTimestamp > target.IngestionTimestamp
# MAGIC THEN UPDATE SET *
# MAGIC
# MAGIC WHEN NOT MATCHED
# MAGIC THEN INSERT *;

# COMMAND ----------

# MAGIC %md
# MAGIC Validate Final Silver Transactions

# COMMAND ----------

df_final_transactions = spark.table(transaction_target)

metrics = (
    df_final_transactions
    .agg(
        F.count("*").alias("TotalTransactions"),
        F.countDistinct("TransactionID").alias("UniqueTransactions"),
        F.count_if(
            F.col("DataQualityStatus") != "PASSED"
        ).alias("InvalidRecords")
    )
    .first()
)

print(metrics.asDict())

assert metrics["TotalTransactions"] == 53800
assert metrics["UniqueTransactions"] == 53800
assert metrics["InvalidRecords"] == 0

display(
    DeltaTable.forName(spark, transaction_target)
    .history(1)
    .select("version", "operation", "operationMetrics")
)

print("INCREMENTAL TRANSACTION MERGE: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate late arrivals and Status Update

# COMMAND ----------

# Retrieve the original Silver transaction version
baseline_version = (
    spark.table(
        f"{CATALOG_NAME}.audit.incremental_baseline_versions"
    )
    .filter(
        (F.col("BatchID") == INCREMENTAL_BATCH_ID)
        & (F.col("TableName") == transaction_target)
    )
    .select("BaselineVersion")
    .first()[0]
)

df_original_transactions = (
    spark.read
    .format("delta")
    .option("versionAsOf", baseline_version)
    .table(transaction_target)
)

df_final_transactions = spark.table(transaction_target)

# Validate late-arriving transactions
late_arriving_count = (
    df_final_transactions
    .filter(
        F.col("TransactionID").between(
            "TXN00054001", "TXN00054300"
        )
        & (
            F.col("TransactionDate")
            < F.lit(INCREMENTAL_BATCH_DATE)
        )
    )
    .count()
)

# Compare original and current transaction versions
df_status_changes = (
    df_original_transactions.alias("old")
    .join(
        df_final_transactions.alias("new"),
        "TransactionID",
        "inner"
    )
    .filter(
        F.col("new.IngestionTimestamp")
        > F.col("old.IngestionTimestamp")
    )
    .select(
        "TransactionID",
        F.col("old.TransactionStatus").alias("PreviousStatus"),
        F.col("new.TransactionStatus").alias("CurrentStatus")
    )
)

display(
    df_status_changes
    .groupBy("PreviousStatus", "CurrentStatus")
    .count()
)

print("Late-arriving transactions:", late_arriving_count)
print("Updated transactions:", df_status_changes.count())

actual_status_changes = {
    (row["PreviousStatus"], row["CurrentStatus"]): row["count"]
    for row in (
        df_status_changes
        .groupBy("PreviousStatus", "CurrentStatus")
        .count()
        .collect()
    )
}

assert late_arriving_count == 300, "Late arrival count mismatch"

assert actual_status_changes == {
    ("PENDING", "COMPLETED"): 320,
    ("PENDING", "FAILED"): 80
}, f"Unexpected status changes: {actual_status_changes}"

assert df_final_transactions.count() == 53800

print("LATE-ARRIVING TRANSACTIONS: PASSED")
print("TRANSACTION STATUS UPDATES: PASSED")
print("INCREMENTAL TRANSACTION VALIDATION: PASSED")