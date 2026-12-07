# Databricks notebook source
# MAGIC %md
# MAGIC Load Gold configuration

# COMMAND ----------

# MAGIC %run ./00_Gold_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Load Silver transactions and Gold Dimensions

# COMMAND ----------

df_transactions = spark.table(
    f"{CATALOG_NAME}.silver.transactions"
)

df_customer_dim = spark.table(GOLD_TABLES["customer"])

df_account_dim = spark.table(GOLD_TABLES["account"])

df_branch_dim = spark.table(GOLD_TABLES["branch"])

df_date_dim = spark.table(GOLD_TABLES["date"])

print("SOURCE TRANSACTIONS:", df_transactions.count())

# COMMAND ----------

# MAGIC %md
# MAGIC assign Dimension Foreign Keys

# COMMAND ----------

df_fact_enriched = (
    df_transactions.alias("t")

    # Point-in-time customer dimension
    .join(
        df_customer_dim.alias("c"),
        (
            F.col("t.CustomerID") == F.col("c.CustomerID")
        )
        & (
            F.col("t.TransactionDate")
            >= F.col("c.EffectiveFrom")
        )
        & (
            F.col("c.EffectiveTo").isNull()
            | (
                F.col("t.TransactionDate")
                < F.col("c.EffectiveTo")
            )
        ),
        "left"
    )

    # Account dimension
    .join(
        df_account_dim.alias("a"),
        F.col("t.AccountID") == F.col("a.AccountID"),
        "left"
    )

    # Branch dimension
    .join(
        df_branch_dim.alias("b"),
        F.col("t.AccountBranchID") == F.col("b.BranchID"),
        "left"
    )

    # Date dimension
    .join(
        df_date_dim.alias("d"),
        F.col("t.TransactionDate") == F.col("d.FullDate"),
        "left"
    )

    .select(
        "t.*",

        F.coalesce(
            F.col("c.CustomerKey"),
            F.lit(UNKNOWN_KEY)
        ).alias("CustomerKey"),

        F.col("a.AccountKey"),
        F.col("b.BranchKey"),
        F.col("d.DateKey")
    )
)

display(
    df_fact_enriched.select(
        "TransactionID",
        "TransactionDate",
        "CustomerID",
        "CustomerKey",
        "AccountKey",
        "BranchKey",
        "DateKey"
    ).limit(5)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Build Financial Measure

# COMMAND ----------

df_fact_transactions = (
    df_fact_enriched
    .withColumn(
        "TransactionCount",
        F.lit(1)
    )
    .withColumn(
        "CompletedTransactionFlag",
        F.when(
            F.col("TransactionStatus") == "COMPLETED", 1
        ).otherwise(0)
    )
    .withColumn(
        "CompletedAmountGBP",
        F.when(
            F.col("TransactionStatus") == "COMPLETED",
            F.col("AmountGBP")
        ).otherwise(0).cast("decimal(20,2)")
    )
    .withColumn(
        "CreditAmountGBP",
        F.when(
            (F.col("TransactionStatus") == "COMPLETED")
            & (F.col("TransactionType") == "CREDIT"),
            F.col("AmountGBP")
        ).otherwise(0).cast("decimal(20,2)")
    )
    .withColumn(
        "DebitAmountGBP",
        F.when(
            (F.col("TransactionStatus") == "COMPLETED")
            & (F.col("TransactionType") == "DEBIT"),
            F.col("AmountGBP")
        ).otherwise(0).cast("decimal(20,2)")
    )
    .withColumn(
        "NetFlowGBP",
        (
            F.col("CreditAmountGBP")
            - F.col("DebitAmountGBP")
        ).cast("decimal(20,2)")
    )
    .withColumn(
        "RiskIndicatorCount",
        F.when(
            F.col("RiskIndicators").isNull(), 0
        ).otherwise(F.size("RiskIndicators"))
    )
    .withColumn(
        "HasRiskIndicator",
        F.col("RiskIndicatorCount") > 0
    )
    .withColumn(
        "CustomerHistoryMatched",
        F.col("CustomerKey") != UNKNOWN_KEY
    )
    .select(
        "TransactionID",
        "CustomerKey",
        "AccountKey",
        "BranchKey",
        "DateKey",

        "CustomerID",
        "AccountID",
        "TransactionDate",
        "TransactionTimestamp",

        "TransactionType",
        "TransactionStatus",
        "PaymentMethod",
        "Channel",
        "MerchantCategory",

        "Currency",
        "Amount",
        "RateToGBP",
        "AmountGBP",

        "TransactionCount",
        "CompletedTransactionFlag",
        "CompletedAmountGBP",
        "CreditAmountGBP",
        "DebitAmountGBP",
        "NetFlowGBP",

        "RiskIndicatorCount",
        "HasRiskIndicator",
        "CustomerHistoryMatched",
        "IngestionTimestamp"
    )
    .withColumn(
        "_gold_processed_at",
        F.current_timestamp()
    )
)

display(df_fact_transactions.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC Validate and Persist the Fact table

# COMMAND ----------

fact_metrics = (
    df_fact_transactions
    .agg(
        F.count("*").alias("TotalRecords"),

        F.countDistinct("TransactionID")
        .alias("UniqueTransactions"),

        F.count_if(F.col("AccountKey").isNull())
        .alias("MissingAccountKeys"),

        F.count_if(F.col("BranchKey").isNull())
        .alias("MissingBranchKeys"),

        F.count_if(F.col("DateKey").isNull())
        .alias("MissingDateKeys"),

        F.count_if(F.col("CustomerKey").isNull())
        .alias("MissingCustomerKeys"),

        F.count_if(F.col("CustomerKey") == UNKNOWN_KEY)
        .alias("UnknownCustomerVersions"),

        F.sum("AmountGBP").alias("TotalAmountGBP")
    )
    .first()
)

print(fact_metrics.asDict())

assert fact_metrics["TotalRecords"] == 53800
assert fact_metrics["UniqueTransactions"] == 53800

for metric in [
    "MissingAccountKeys",
    "MissingBranchKeys",
    "MissingDateKeys",
    "MissingCustomerKeys"
]:
    assert fact_metrics[metric] == 0, metric

silver_total = (
    df_transactions
    .agg(F.sum("AmountGBP"))
    .first()[0]
)

assert fact_metrics["TotalAmountGBP"] == silver_total

(
    df_fact_transactions.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(GOLD_TABLES["transactions"])
)

assert spark.table(GOLD_TABLES["transactions"]).count() == 53800

print("GOLD FACT TABLE: CREATED")
print("FINANCIAL RECONCILIATION: PASSED")
print("FACT TABLE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect First Banking KPI

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalTransactions,
# MAGIC
# MAGIC     SUM(CompletedTransactionFlag)
# MAGIC         AS CompletedTransactions,
# MAGIC
# MAGIC     ROUND(SUM(AmountGBP), 2)
# MAGIC         AS TotalTransactionValueGBP,
# MAGIC
# MAGIC     ROUND(SUM(CompletedAmountGBP), 2)
# MAGIC         AS CompletedTransactionValueGBP,
# MAGIC
# MAGIC     ROUND(SUM(CreditAmountGBP), 2)
# MAGIC         AS TotalCreditGBP,
# MAGIC
# MAGIC     ROUND(SUM(DebitAmountGBP), 2)
# MAGIC         AS TotalDebitGBP,
# MAGIC
# MAGIC     ROUND(SUM(NetFlowGBP), 2)
# MAGIC         AS NetFlowGBP,
# MAGIC
# MAGIC     COUNT_IF(HasRiskIndicator)
# MAGIC         AS RiskFlaggedTransactions,
# MAGIC
# MAGIC     COUNT_IF(NOT CustomerHistoryMatched)
# MAGIC         AS UnknownCustomerVersions
# MAGIC
# MAGIC FROM financeflow.gold.fact_transactions;