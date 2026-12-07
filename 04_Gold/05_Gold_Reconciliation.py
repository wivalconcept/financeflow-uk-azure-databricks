# Databricks notebook source
# MAGIC %md
# MAGIC Load Gold configuration

# COMMAND ----------

# MAGIC %run ./00_Gold_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Validate the dimensional relationship

# COMMAND ----------

df_fact = spark.table(GOLD_TABLES["transactions"])

dimension_checks = [
    ("customer", "CustomerKey"),
    ("account", "AccountKey"),
    ("branch", "BranchKey"),
    ("date", "DateKey")
]

validation_results = []

for dimension, key in dimension_checks:

    df_dimension = spark.table(GOLD_TABLES[dimension])

    orphan_count = (
        df_fact
        .join(
            df_dimension.select(key),
            key,
            "left_anti"
        )
        .count()
    )

    duplicate_keys = (
        df_dimension.groupBy(key)
        .count()
        .filter("count > 1")
        .count()
    )

    status = (
        "PASSED"
        if orphan_count == 0 and duplicate_keys == 0
        else "FAILED"
    )

    validation_results.append((
        dimension,
        orphan_count,
        duplicate_keys,
        status
    ))

df_relationship_validation = spark.createDataFrame(
    validation_results,
    """
    Dimension STRING,
    OrphanRecords LONG,
    DuplicateKeys LONG,
    ValidationStatus STRING
    """
)

display(df_relationship_validation)

assert (
    df_relationship_validation
    .filter("ValidationStatus = 'FAILED'")
    .count() == 0
)

print("DIMENSIONAL INTEGRITY: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Silver-to-Gold financial reconciliation

# COMMAND ----------

df_silver = spark.table(
    f"{CATALOG_NAME}.silver.transactions"
)

df_silver_metrics = df_silver.agg(

    F.count("*").alias("TotalTransactions"),

    F.countDistinct("TransactionID")
    .alias("UniqueTransactions"),

    F.sum("AmountGBP").alias("TotalValueGBP"),

    F.count_if(
        F.col("TransactionStatus") == "COMPLETED"
    ).alias("CompletedTransactions"),

    F.sum(
        F.when(
            F.col("TransactionStatus") == "COMPLETED",
            F.col("AmountGBP")
        ).otherwise(0)
    ).alias("CompletedValueGBP"),

    F.sum(
        F.when(
            (F.col("TransactionStatus") == "COMPLETED")
            & (F.col("TransactionType") == "CREDIT"),
            F.col("AmountGBP")
        ).otherwise(0)
    ).alias("CreditGBP"),

    F.sum(
        F.when(
            (F.col("TransactionStatus") == "COMPLETED")
            & (F.col("TransactionType") == "DEBIT"),
            F.col("AmountGBP")
        ).otherwise(0)
    ).alias("DebitGBP")

).first().asDict()


df_gold_metrics = df_fact.agg(

    F.count("*").alias("TotalTransactions"),

    F.countDistinct("TransactionID")
    .alias("UniqueTransactions"),

    F.sum("AmountGBP").alias("TotalValueGBP"),

    F.sum("CompletedTransactionFlag")
    .alias("CompletedTransactions"),

    F.sum("CompletedAmountGBP")
    .alias("CompletedValueGBP"),

    F.sum("CreditAmountGBP").alias("CreditGBP"),

    F.sum("DebitAmountGBP").alias("DebitGBP")

).first().asDict()


financial_results = []

for metric, silver_value in df_silver_metrics.items():

    gold_value = df_gold_metrics[metric]

    financial_results.append((
        metric,
        str(silver_value),
        str(gold_value),
        str(silver_value - gold_value),
        "PASSED" if silver_value == gold_value else "FAILED"
    ))

df_financial_validation = spark.createDataFrame(
    financial_results,
    """
    Metric STRING,
    SilverValue STRING,
    GoldValue STRING,
    Difference STRING,
    ValidationStatus STRING
    """
)

display(df_financial_validation)

assert df_silver_metrics == df_gold_metrics

# Verify exact transaction ID membership
for source, target in [
    (df_silver, df_fact),
    (df_fact, df_silver)
]:
    assert (
        source.select("TransactionID")
        .join(
            target.select("TransactionID"),
            "TransactionID",
            "left_anti"
        )
        .count() == 0
    )

print("SILVER TO GOLD RECONCILIATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate reporting views and customer coverage

# COMMAND ----------

reporting_views = [
    "vw_banking_summary",
    "vw_monthly_performance",
    "vw_branch_performance",
    "vw_channel_performance",
    "vw_historical_customer_segments",
    "vw_current_customer_segments",
    "vw_risk_monitoring"
]

for view in reporting_views:

    total = (
        spark.table(f"{GOLD_PATH}.{view}")
        .agg(F.sum("TotalTransactions"))
        .first()[0]
    )

    assert total == df_gold_metrics["TotalTransactions"], view

print("REPORTING VIEWS: 7 PASSED")

coverage = df_fact.agg(

    F.count("*").alias("TotalTransactions"),

    F.count_if(F.col("CustomerHistoryMatched"))
    .alias("MatchedCustomerHistory"),

    F.count_if(~F.col("CustomerHistoryMatched"))
    .alias("UnknownCustomerHistory")

).first().asDict()

coverage_rate = round(
    100 * coverage["MatchedCustomerHistory"]
    / coverage["TotalTransactions"], 2
)

assert (
    coverage["MatchedCustomerHistory"]
    + coverage["UnknownCustomerHistory"]
    == coverage["TotalTransactions"]
)

print(coverage)
print("Historical coverage rate:", coverage_rate, "%")
print("CUSTOMER COVERAGE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist the final Gold audit

# COMMAND ----------

from delta.tables import DeltaTable

df_gold_audit = spark.createDataFrame(
    [(
        "FINANCEFLOW_INC_001",
        df_gold_metrics["TotalTransactions"],
        df_gold_metrics["UniqueTransactions"],
        coverage["MatchedCustomerHistory"],
        coverage["UnknownCustomerHistory"],
        coverage_rate,
        4,
        7,
        "PASSED",
        "PASSED",
        "LIMITED_HISTORICAL_COVERAGE",
        "READY_FOR_ORCHESTRATION"
    )],
    """
    BatchID STRING,
    TotalTransactions LONG,
    UniqueTransactions LONG,
    MatchedCustomerHistory LONG,
    UnknownCustomerHistory LONG,
    HistoricalCoverageRate DOUBLE,
    DimensionsValidated INT,
    ReportingViewsValidated INT,
    FinancialReconciliation STRING,
    ReferentialIntegrity STRING,
    CustomerHistoryStatus STRING,
    PipelineStatus STRING
    """
).withColumn("AuditedAt", F.current_timestamp())

audit_table = f"{CATALOG_NAME}.audit.gold_reconciliation"

if not spark.catalog.tableExists(audit_table):

    (
        df_gold_audit.write
        .format("delta")
        .mode("errorifexists")
        .saveAsTable(audit_table)
    )

else:

    (
        DeltaTable.forName(spark, audit_table)
        .alias("target")
        .merge(
            df_gold_audit.alias("source"),
            "target.BatchID = source.BatchID"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

display(
    spark.table(audit_table)
    .filter("BatchID = 'FINANCEFLOW_INC_001'")
)

print("GOLD AUDIT: SAVED")
print("FINAL GOLD QUALITY GATE: PASSED")
print("FINANCEFLOW UK DAY 5: COMPLETED")