# Databricks notebook source
# MAGIC %md
# MAGIC Configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Imports and Configuration

# COMMAND ----------

from pyspark.sql import functions as F
from delta.tables import DeltaTable
from datetime import date

INCREMENTAL_BATCH_ID = "FINANCEFLOW_INC_001"
INCREMENTAL_BATCH_DATE = date(2026, 12, 1)

fx_target = f"{CATALOG_NAME}.silver.exchange_rates"

account_target = f"{CATALOG_NAME}.silver.accounts"

account_rejected_table = (
    f"{CATALOG_NAME}.silver.accounts_rejected"
)

customer_target = f"{CATALOG_NAME}.silver.customers"

branch_target = f"{CATALOG_NAME}.silver.branches"

# COMMAND ----------

# MAGIC %md
# MAGIC Prepare and merge Incremental exchange rate

# COMMAND ----------

df_incremental_fx = (
    spark.table(f"{CATALOG_NAME}.bronze.exchange_rates")
    .filter(
        F.col("_source_file_path").contains(
            f"/{INCREMENTAL_BATCH_ID}/"
        )
    )
    .select(
        "*",
        F.explode("Rates").alias("Currency", "RateToGBP")
    )
    .drop("Rates")
    .withColumn("Currency", F.upper(F.trim("Currency")))
    .withColumn("BaseCurrency", F.upper(F.trim("BaseCurrency")))
    .withColumn("RejectionReasons", F.array().cast("array<string>"))
    .withColumn("DataQualityStatus", F.lit("PASSED"))
    .withColumn("_silver_processed_at", F.current_timestamp())
)

assert df_incremental_fx.count() == 3

assert (
    df_incremental_fx
    .filter(
        F.col("RateToGBP").isNull()
        | (F.col("RateToGBP") <= 0)
        | F.col("RateDate").isNull()
        | (F.col("RateDate") != F.lit(INCREMENTAL_BATCH_DATE))
        | ~F.col("Currency").isin("GBP", "USD", "EUR")
        | F.col("_rescued_data").isNotNull()
    )
    .count() == 0
)

assert df_incremental_fx.select("Currency").distinct().count() == 3

df_fx_merge_source = df_incremental_fx.select(
    *spark.table(fx_target).columns
)

(
    DeltaTable.forName(spark, fx_target)
    .alias("target")
    .merge(
        df_fx_merge_source.alias("source"),
        """
        target.RateDate = source.RateDate
        AND target.Currency = source.Currency
        """
    )
    .whenNotMatchedInsertAll()
    .execute()
)

assert spark.table(fx_target).count() == 1098

print("EXCHANGE RATE MERGE: PASSED")
print("TOTAL SILVER EXCHANGE RATES: 1098")

# COMMAND ----------

# MAGIC %md
# MAGIC Identify recoverable account

# COMMAND ----------

df_rejected_accounts = spark.table(
    account_rejected_table
)

df_valid_customer_ids = (
    spark.table(customer_target)
    .select("CustomerID")
    .distinct()
)

df_valid_branch_ids = (
    spark.table(branch_target)
    .select("BranchID")
    .distinct()
)

# Identify accounts whose only rejection was
# an invalid customer reference

df_recoverable_accounts = (
    df_rejected_accounts
    .filter(
        (F.size("RejectionReasons") == 1)
        & F.array_contains(
            "RejectionReasons",
            "INVALID_CUSTOMER_REFERENCE"
        )
    )
    .join(df_valid_customer_ids, "CustomerID", "left_semi")
    .join(df_valid_branch_ids, "BranchID", "left_semi")
)

display(
    df_recoverable_accounts.select(
        "AccountID",
        "CustomerID",
        "BranchID",
        "RejectionReasons"
    )
)

print(
    "Recoverable accounts:",
    df_recoverable_accounts.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Recover Account using Delta Merge

# COMMAND ----------

assert df_recoverable_accounts.count() == 33

df_account_merge_source = (
    df_recoverable_accounts
    .withColumn(
        "RejectionReasons",
        F.array().cast("array<string>")
    )
    .withColumn(
        "DataQualityStatus",
        F.lit("PASSED")
    )
    .withColumn(
        "_silver_processed_at",
        F.current_timestamp()
    )
    .select(*spark.table(account_target).columns)
)

assert (
    df_account_merge_source
    .select("AccountID")
    .distinct()
    .count() == 33
)

(
    DeltaTable.forName(spark, account_target)
    .alias("target")
    .merge(
        df_account_merge_source.alias("source"),
        "target.AccountID = source.AccountID"
    )
    .whenNotMatchedInsertAll()
    .execute()
)

print("ACCOUNT RECOVERY MERGE: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Consolidate Dependency Validation

# COMMAND ----------

df_accounts_current = spark.table(account_target)

df_fx_current = spark.table(fx_target)

assert df_accounts_current.count() == 1500

assert (
    df_accounts_current
    .select("AccountID")
    .distinct()
    .count() == 1500
)

assert df_fx_current.count() == 1098

assert (
    df_fx_current
    .select("RateDate", "Currency")
    .distinct()
    .count() == 1098
)

assert (
    df_accounts_current
    .join(
        df_valid_customer_ids,
        "CustomerID",
        "left_anti"
    )
    .count() == 0
)

assert (
    df_accounts_current
    .join(
        df_valid_branch_ids,
        "BranchID",
        "left_anti"
    )
    .count() == 0
)

print("INCREMENTAL DEPENDENCY VALIDATION: PASSED")
print("TOTAL CUSTOMERS: 1100")
print("TOTAL ACCOUNTS: 1500")
print("TOTAL EXCHANGE RATES: 1098")
print("ORPHAN ACCOUNTS: 0")
print("STATUS: READY FOR TRANSACTION MERGE")