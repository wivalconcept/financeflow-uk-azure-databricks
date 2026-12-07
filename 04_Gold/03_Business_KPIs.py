# Databricks notebook source
# MAGIC %md
# MAGIC Load Gold configuration

# COMMAND ----------

# MAGIC %run ./00_Gold_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Executive Banking Summary

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE OR REPLACE VIEW financeflow.gold.vw_banking_summary AS
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalTransactions,
# MAGIC     SUM(CompletedTransactionFlag) AS CompletedTransactions,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * SUM(CompletedTransactionFlag) / COUNT(*), 2
# MAGIC     ) AS CompletionRate,
# MAGIC
# MAGIC     SUM(AmountGBP) AS TotalTransactionValueGBP,
# MAGIC     SUM(CompletedAmountGBP) AS CompletedValueGBP,
# MAGIC
# MAGIC     ROUND(
# MAGIC         SUM(CompletedAmountGBP) /
# MAGIC         NULLIF(SUM(CompletedTransactionFlag), 0), 2
# MAGIC     ) AS AverageCompletedTransactionGBP,
# MAGIC
# MAGIC     SUM(CreditAmountGBP) AS TotalCreditGBP,
# MAGIC     SUM(DebitAmountGBP) AS TotalDebitGBP,
# MAGIC     SUM(NetFlowGBP) AS NetFlowGBP,
# MAGIC
# MAGIC     COUNT_IF(HasRiskIndicator) AS RiskFlaggedTransactions,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * COUNT_IF(HasRiskIndicator) / COUNT(*), 2
# MAGIC     ) AS RiskFlagRate,
# MAGIC
# MAGIC     COUNT_IF(NOT CustomerHistoryMatched)
# MAGIC         AS UnknownCustomerVersions
# MAGIC
# MAGIC FROM financeflow.gold.fact_transactions;

# COMMAND ----------

# MAGIC %md
# MAGIC Monthly Banking performance

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE OR REPLACE VIEW financeflow.gold.vw_monthly_performance AS
# MAGIC
# MAGIC SELECT
# MAGIC     d.Year,
# MAGIC     d.MonthNumber,
# MAGIC     d.YearMonth,
# MAGIC
# MAGIC     COUNT(*) AS TotalTransactions,
# MAGIC     SUM(f.CompletedTransactionFlag) AS CompletedTransactions,
# MAGIC     SUM(f.CompletedAmountGBP) AS CompletedValueGBP,
# MAGIC     SUM(f.CreditAmountGBP) AS CreditGBP,
# MAGIC     SUM(f.DebitAmountGBP) AS DebitGBP,
# MAGIC     SUM(f.NetFlowGBP) AS NetFlowGBP,
# MAGIC     COUNT_IF(f.HasRiskIndicator) AS RiskFlaggedTransactions
# MAGIC
# MAGIC FROM financeflow.gold.fact_transactions f
# MAGIC
# MAGIC JOIN financeflow.gold.dim_date d
# MAGIC     ON f.DateKey = d.DateKey
# MAGIC
# MAGIC GROUP BY
# MAGIC     d.Year,
# MAGIC     d.MonthNumber,
# MAGIC     d.YearMonth;

# COMMAND ----------

# MAGIC %md
# MAGIC Branch Performance

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE OR REPLACE VIEW financeflow.gold.vw_branch_performance AS
# MAGIC
# MAGIC SELECT
# MAGIC     b.BranchID,
# MAGIC     b.BranchName,
# MAGIC     b.City,
# MAGIC     b.Region,
# MAGIC
# MAGIC     COUNT(*) AS TotalTransactions,
# MAGIC     SUM(f.CompletedTransactionFlag) AS CompletedTransactions,
# MAGIC     SUM(f.CompletedAmountGBP) AS CompletedValueGBP,
# MAGIC     SUM(f.CreditAmountGBP) AS CreditGBP,
# MAGIC     SUM(f.DebitAmountGBP) AS DebitGBP,
# MAGIC     SUM(f.NetFlowGBP) AS NetFlowGBP,
# MAGIC     COUNT_IF(f.HasRiskIndicator) AS RiskFlaggedTransactions
# MAGIC
# MAGIC FROM financeflow.gold.fact_transactions f
# MAGIC
# MAGIC JOIN financeflow.gold.dim_branch b
# MAGIC     ON f.BranchKey = b.BranchKey
# MAGIC
# MAGIC GROUP BY
# MAGIC     b.BranchID,
# MAGIC     b.BranchName,
# MAGIC     b.City,
# MAGIC     b.Region;

# COMMAND ----------

# MAGIC %md
# MAGIC Transaction Channel performance

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE OR REPLACE VIEW financeflow.gold.vw_channel_performance AS
# MAGIC
# MAGIC SELECT
# MAGIC     Channel,
# MAGIC
# MAGIC     COUNT(*) AS TotalTransactions,
# MAGIC     SUM(CompletedTransactionFlag) AS CompletedTransactions,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * SUM(CompletedTransactionFlag) / COUNT(*), 2
# MAGIC     ) AS CompletionRate,
# MAGIC
# MAGIC     SUM(CompletedAmountGBP) AS CompletedValueGBP,
# MAGIC     SUM(NetFlowGBP) AS NetFlowGBP,
# MAGIC
# MAGIC     COUNT_IF(HasRiskIndicator) AS RiskFlaggedTransactions
# MAGIC
# MAGIC FROM financeflow.gold.fact_transactions
# MAGIC
# MAGIC GROUP BY Channel;

# COMMAND ----------

# MAGIC %md
# MAGIC Customer segmentation
# MAGIC
# MAGIC Historical customer segmentation

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE OR REPLACE VIEW financeflow.gold.vw_historical_customer_segments AS
# MAGIC
# MAGIC SELECT
# MAGIC     c.CustomerSegment,
# MAGIC     c.RiskRating,
# MAGIC
# MAGIC     COUNT(*) AS TotalTransactions,
# MAGIC     SUM(f.CompletedAmountGBP) AS CompletedValueGBP,
# MAGIC     SUM(f.NetFlowGBP) AS NetFlowGBP
# MAGIC
# MAGIC FROM financeflow.gold.fact_transactions f
# MAGIC
# MAGIC JOIN financeflow.gold.dim_customer c
# MAGIC     ON f.CustomerKey = c.CustomerKey
# MAGIC
# MAGIC GROUP BY
# MAGIC     c.CustomerSegment,
# MAGIC     c.RiskRating;

# COMMAND ----------

# MAGIC %md
# MAGIC Current customer segmentation

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE OR REPLACE VIEW financeflow.gold.vw_current_customer_segments AS
# MAGIC
# MAGIC SELECT
# MAGIC     c.CustomerSegment,
# MAGIC     c.RiskRating,
# MAGIC
# MAGIC     COUNT(DISTINCT f.CustomerID) AS TransactingCustomers,
# MAGIC     COUNT(*) AS TotalTransactions,
# MAGIC     SUM(f.CompletedAmountGBP) AS CompletedValueGBP,
# MAGIC     SUM(f.NetFlowGBP) AS NetFlowGBP
# MAGIC
# MAGIC FROM financeflow.gold.fact_transactions f
# MAGIC
# MAGIC JOIN financeflow.gold.dim_customer c
# MAGIC     ON f.CustomerID = c.CustomerID
# MAGIC     AND c.IsCurrent = TRUE
# MAGIC
# MAGIC GROUP BY
# MAGIC     c.CustomerSegment,
# MAGIC     c.RiskRating;

# COMMAND ----------

# MAGIC %md
# MAGIC Risk Monitoring

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE OR REPLACE VIEW financeflow.gold.vw_risk_monitoring AS
# MAGIC
# MAGIC SELECT
# MAGIC     Channel,
# MAGIC     TransactionStatus,
# MAGIC
# MAGIC     COUNT(*) AS TotalTransactions,
# MAGIC     COUNT_IF(HasRiskIndicator) AS RiskFlaggedTransactions,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * COUNT_IF(HasRiskIndicator) / COUNT(*), 2
# MAGIC     ) AS RiskFlagRate,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN HasRiskIndicator THEN AmountGBP
# MAGIC             ELSE 0
# MAGIC         END
# MAGIC     ) AS RiskFlaggedValueGBP
# MAGIC
# MAGIC FROM financeflow.gold.fact_transactions
# MAGIC
# MAGIC GROUP BY
# MAGIC     Channel,
# MAGIC     TransactionStatus;

# COMMAND ----------

# MAGIC %md
# MAGIC Consolidated Reporting Validation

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

results = []

for view in reporting_views:

    df = spark.table(f"{GOLD_PATH}.{view}")

    metrics = df.agg(
        F.count("*").alias("ViewRows"),
        F.sum("TotalTransactions").alias("TotalTransactions")
    ).first()

    status = (
        "PASSED"
        if metrics["TotalTransactions"] == 53800
        else "FAILED"
    )

    results.append((
        view,
        metrics["ViewRows"],
        metrics["TotalTransactions"],
        status
    ))

df_reporting_validation = spark.createDataFrame(
    results,
    """
    ReportingView STRING,
    ViewRows LONG,
    TotalTransactions LONG,
    ValidationStatus STRING
    """
)

display(df_reporting_validation)

assert (
    df_reporting_validation
    .filter("ValidationStatus = 'FAILED'")
    .count() == 0
)

print("GOLD REPORTING VIEWS: 7")
print("REPORTING VALIDATION: PASSED")