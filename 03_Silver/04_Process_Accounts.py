# Databricks notebook source
# MAGIC %md
# MAGIC Import Project Configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Import reuseable quality utilities

# COMMAND ----------

# MAGIC %run ../00_Configuration/02_Data_Quality_Utilities

# COMMAND ----------

# MAGIC %md
# MAGIC Configure table name

# COMMAND ----------

account_bronze_table = (
    f"{CATALOG_NAME}.{BRONZE_SCHEMA}.accounts"
)

account_silver_table = (
    f"{CATALOG_NAME}.{SILVER_SCHEMA}.accounts"
)

account_rejected_table = (
    f"{CATALOG_NAME}.{SILVER_SCHEMA}.accounts_rejected"
)

account_duplicate_table = (
    f"{CATALOG_NAME}.{SILVER_SCHEMA}.accounts_duplicates"
)

customer_reference_table = (
    f"{CATALOG_NAME}.{SILVER_SCHEMA}.customers"
)

branch_reference_table = (
    f"{CATALOG_NAME}.{SILVER_SCHEMA}.branches"
)

print("Bronze:", account_bronze_table)
print("Silver:", account_silver_table)
print("Quarantine:", account_rejected_table)
print("Duplicates:", account_duplicate_table)
print("Customer reference:", customer_reference_table)
print("Branch reference:", branch_reference_table)

# COMMAND ----------

# MAGIC %md
# MAGIC Read Bronze Account

# COMMAND ----------

df_accounts_bronze = spark.table(
    account_bronze_table
)

display(df_accounts_bronze.limit(20))

df_accounts_bronze.printSchema()

print(
    "Bronze account records:",
    df_accounts_bronze.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Account data profiling

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalAccounts,
# MAGIC
# MAGIC     COUNT(DISTINCT AccountID)
# MAGIC         AS UniqueAccounts,
# MAGIC
# MAGIC     COUNT(DISTINCT CustomerID)
# MAGIC         AS UniqueCustomers,
# MAGIC
# MAGIC     COUNT(DISTINCT BranchID)
# MAGIC         AS UniqueBranches,
# MAGIC
# MAGIC     COUNT(DISTINCT AccountType)
# MAGIC         AS AccountTypes,
# MAGIC
# MAGIC     COUNT(DISTINCT Currency)
# MAGIC         AS Currencies,
# MAGIC
# MAGIC     COUNT_IF(Balance < 0)
# MAGIC         AS NegativeBalances,
# MAGIC
# MAGIC     COUNT_IF(CreditLimit < 0)
# MAGIC         AS NegativeCreditLimits,
# MAGIC
# MAGIC     COUNT_IF(_rescued_data IS NOT NULL)
# MAGIC         AS RescuedRecords
# MAGIC
# MAGIC FROM financeflow.bronze.accounts;

# COMMAND ----------

# MAGIC %md
# MAGIC Profile Account type

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     AccountType,
# MAGIC     COUNT(*) AS TotalAccounts,
# MAGIC     MIN(Balance) AS MinimumBalance,
# MAGIC     MAX(Balance) AS MaximumBalance,
# MAGIC     MIN(CreditLimit) AS MinimumCreditLimit,
# MAGIC     MAX(CreditLimit) AS MaximumCreditLimit,
# MAGIC     MIN(InterestRate) AS MinimumInterestRate,
# MAGIC     MAX(InterestRate) AS MaximumInterestRate
# MAGIC FROM financeflow.bronze.accounts
# MAGIC GROUP BY AccountType
# MAGIC ORDER BY TotalAccounts DESC;

# COMMAND ----------

# Profile Account status and currencies

# COMMAND ----------



# COMMAND ----------

for column_name in [
    "AccountType",
    "AccountStatus",
    "Currency"
]:

    print(f"Distinct values: {column_name}")

    display(
        df_accounts_bronze
        .groupBy(column_name)
        .count()
        .orderBy(F.col("count").desc())
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Account standardisation

# COMMAND ----------

df_accounts_standardised = (
    df_accounts_bronze

    .withColumn(
        "AccountID",
        standardise_text("AccountID")
    )

    .withColumn(
        "CustomerID",
        standardise_text("CustomerID")
    )

    .withColumn(
        "BranchID",
        standardise_text("BranchID")
    )

    .withColumn(
        "AccountType",
        standardise_text("AccountType")
    )

    .withColumn(
        "Currency",
        standardise_text("Currency")
    )

    .withColumn(
        "AccountStatus",
        standardise_text("AccountStatus")
    )
)

display(df_accounts_standardised.limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC Load Silver reference datasets

# COMMAND ----------

df_customer_reference = (
    spark.table(customer_reference_table)
    .select("CustomerID")
)

df_branch_reference = (
    spark.table(branch_reference_table)
    .select("BranchID")
)

print(
    "Valid customer references:",
    df_customer_reference.count()
)

print(
    "Valid branch references:",
    df_branch_reference.count()
)

assert (
    df_customer_reference.count() ==
    df_customer_reference.distinct().count()
)

assert (
    df_branch_reference.count() ==
    df_branch_reference.distinct().count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Preliminary Orphan detection

# COMMAND ----------

df_accounts_missing_customer = (
    df_accounts_standardised
    .join(
        df_customer_reference,
        on="CustomerID",
        how="left_anti"
    )
)

display(
    df_accounts_missing_customer.select(
        "AccountID",
        "CustomerID",
        "BranchID",
        "AccountType",
        "AccountStatus"
    ).orderBy("CustomerID")
)

print(
    "Accounts without valid customer references:",
    df_accounts_missing_customer.count()
)

print(
    "Affected distinct customers:",
    df_accounts_missing_customer
    .select("CustomerID")
    .distinct().count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Identify Account without valid branches

# COMMAND ----------

df_accounts_missing_branch = (
    df_accounts_standardised
    .join(
        df_branch_reference,
        on="BranchID",
        how="left_anti"
    )
)

display(df_accounts_missing_branch)

print(
    "Accounts without valid branch references:",
    df_accounts_missing_branch.count()
)

# COMMAND ----------

print(
    "Accounts without valid customer references:",
    df_accounts_missing_customer.count()
)

print(
    "Affected distinct customers:",
    df_accounts_missing_customer
    .select("CustomerID")
    .distinct().count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Identify duplicate Account

# COMMAND ----------

display(
    df_accounts_standardised
    .groupBy("AccountID")
    .count()
    .filter(F.col("count") > 1)
)

# COMMAND ----------

account_window = (
    Window
    .partitionBy("AccountID")
    .orderBy(
        F.col("LastUpdated").desc_nulls_last(),
        F.col("_bronze_ingested_at").desc(),
        F.col("_source_file_path").asc()
    )
)

df_accounts_ranked = (
    df_accounts_standardised
    .withColumn(
        "RowNumber",
        F.row_number().over(account_window)
    )
)

df_accounts_deduplicated = (
    df_accounts_ranked
    .filter(
        (F.col("RowNumber") == 1) |
        is_missing("AccountID")
    )
    .drop("RowNumber")
)

df_accounts_duplicates = (
    df_accounts_ranked
    .filter(
        (F.col("RowNumber") > 1) &
        (~is_missing("AccountID"))
    )
    .withColumn(
        "DuplicateReason",
        F.lit("DUPLICATE_ACCOUNT_ID")
    )
)

print(
    "Deduplicated accounts:",
    df_accounts_deduplicated.count()
)

print(
    "Duplicate accounts:",
    df_accounts_duplicates.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Refrential integrity using left Join
# MAGIC
# MAGIC We want to retain all 1,500 accounts while adding indicators that tell us whether their customer and branch references are valid.

# COMMAND ----------

#Prepare reference indicators

df_customer_lookup = (
    df_customer_reference
    .withColumn(
        "CustomerReferenceExists",
        F.lit(True)
    )
)

df_branch_lookup = (
    df_branch_reference
    .withColumn(
        "BranchReferenceExists",
        F.lit(True)
    )
)

display(df_customer_lookup.limit(5))
display(df_branch_lookup.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC Join Account using reference dataset

# COMMAND ----------

df_accounts_enriched = (
    df_accounts_deduplicated

    .join(
        F.broadcast(df_customer_lookup),
        on="CustomerID",
        how="left"
    )

    .join(
        F.broadcast(df_branch_lookup),
        on="BranchID",
        how="left"
    )

    .withColumn(
        "CustomerReferenceExists",
        F.coalesce(
            F.col("CustomerReferenceExists"),
            F.lit(False)
        )
    )

    .withColumn(
        "BranchReferenceExists",
        F.coalesce(
            F.col("BranchReferenceExists"),
            F.lit(False)
        )
    )
)

display(
    df_accounts_enriched.select(
        "AccountID",
        "CustomerID",
        "BranchID",
        "CustomerReferenceExists",
        "BranchReferenceExists"
    ).limit(30)
)

# COMMAND ----------

display(
    df_accounts_enriched
    .groupBy(
        "CustomerReferenceExists",
        "BranchReferenceExists"
    )
    .count()
)

assert (
    df_accounts_enriched.count() ==
    df_accounts_deduplicated.count()
)

print("JOIN CARDINALITY VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Profile financial value before Validation

# COMMAND ----------

display(
    df_accounts_enriched
    .groupBy(
        "AccountType",
        "AccountStatus"
    )
    .agg(
        F.count("*").alias("TotalAccounts"),

        F.min("Balance").alias("MinBalance"),

        F.max("Balance").alias("MaxBalance"),

        F.min("CreditLimit").alias("MinCreditLimit"),

        F.max("CreditLimit").alias("MaxCreditLimit"),

        F.min("InterestRate").alias("MinInterestRate"),

        F.max("InterestRate").alias("MaxInterestRate")
    )
    .orderBy("AccountType", "AccountStatus")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Define Account quality rule

# COMMAND ----------

valid_account_types = [
    "CURRENT",
    "SAVINGS",
    "BUSINESS",
    "CREDIT"
]

valid_account_statuses = [
    "ACTIVE",
    "DORMANT",
    "CLOSED",
    "FROZEN"
]

valid_account_currencies = [
    "GBP",
    "USD",
    "EUR"
]

account_quality_rules = {

    "MISSING_ACCOUNT_ID":
        is_missing("AccountID"),

    "INVALID_CUSTOMER_REFERENCE":
        ~F.col("CustomerReferenceExists"),

    "INVALID_BRANCH_REFERENCE":
        ~F.col("BranchReferenceExists"),

    "INVALID_ACCOUNT_TYPE":
        is_missing("AccountType") |
        (~F.col("AccountType").isin(
            valid_account_types
        )),

    "INVALID_ACCOUNT_STATUS":
        is_missing("AccountStatus") |
        (~F.col("AccountStatus").isin(
            valid_account_statuses
        )),

    "INVALID_CURRENCY":
        is_missing("Currency") |
        (~F.col("Currency").isin(
            valid_account_currencies
        )),

    "MISSING_BALANCE":
        F.col("Balance").isNull(),

    "INVALID_CREDIT_LIMIT":
        F.col("CreditLimit").isNull() |
        (F.col("CreditLimit") < 0),

    "INVALID_INTEREST_RATE":
        F.col("InterestRate").isNull() |
        (~F.col("InterestRate").between(0, 100)),

    "INVALID_NON_CREDIT_BALANCE":
        (F.col("AccountType") != "CREDIT") &
        (F.col("Balance") < 0),

    "CREDIT_LIMIT_EXCEEDED":
        (F.col("AccountType") == "CREDIT") &
        (F.col("Balance") < -F.col("CreditLimit")),

    "INVALID_CREDIT_ACCOUNT_LIMIT":
        (F.col("AccountType") == "CREDIT") &
        (F.col("AccountStatus") != "CLOSED") &
        (F.col("CreditLimit") <= 0),

    "INVALID_CURRENT_SAVINGS_LIMIT":
        F.col("AccountType").isin(
            "CURRENT", "SAVINGS"
        ) &
        (F.col("CreditLimit") != 0),

    "INVALID_CLOSED_ACCOUNT_BALANCE":
        (F.col("AccountStatus") == "CLOSED") &
        (F.col("Balance") != 0),

    "INVALID_OPENING_DATE":
        F.col("OpeningDate").isNull() |
        (F.col("OpeningDate") > F.current_date()),

    "INVALID_LAST_UPDATED":
        F.col("LastUpdated").isNull() |
        (F.col("LastUpdated") < F.col("OpeningDate")) |
        (F.col("LastUpdated") > F.current_date()),

    "RESCUED_SOURCE_DATA":
        F.col("_rescued_data").isNotNull()
}

print(
    "Total account validation rules:",
    len(account_quality_rules)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Apply account quality Validation
# MAGIC
# MAGIC Reusable quality framework

# COMMAND ----------

df_accounts_validated = apply_quality_rules(
    df_accounts_enriched,
    account_quality_rules
)

display(
    df_accounts_validated.select(
        "AccountID",
        "CustomerID",
        "AccountType",
        "Balance",
        "CreditLimit",
        "CustomerReferenceExists",
        "BranchReferenceExists",
        "RejectionReasons",
        "DataQualityStatus"
    ).limit(30)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Seperate Clean and Rejected Account

# COMMAND ----------

df_accounts_clean, df_accounts_rejected = (
    split_quality_records(
        df_accounts_validated
    )
)

print(
    "Clean accounts:",
    df_accounts_clean.count()
)

print(
    "Rejected accounts:",
    df_accounts_rejected.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Analyse rejection reason

# COMMAND ----------

display(
    df_accounts_rejected
    .select(
        F.explode("RejectionReasons")
        .alias("RejectionReason")
    )
    .groupBy("RejectionReason")
    .agg(
        F.count("*").alias("TotalOccurrences")
    )
    .orderBy(
        F.col("TotalOccurrences").desc()
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Account reconcilliation

# COMMAND ----------

account_quality_audit = reconcile_quality(
    "Accounts",
    df_accounts_deduplicated,
    df_accounts_clean,
    df_accounts_rejected
)

display(
    spark.createDataFrame(
        [account_quality_audit]
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Automated Account quality Validation

# COMMAND ----------

bronze_account_count = df_accounts_bronze.count()

clean_account_count = df_accounts_clean.count()

rejected_account_count = df_accounts_rejected.count()

duplicate_account_count = df_accounts_duplicates.count()

difference = (
    bronze_account_count
    - clean_account_count
    - rejected_account_count
    - duplicate_account_count
)

assert bronze_account_count == 1500

assert clean_account_count == 1467

assert rejected_account_count == 33

assert duplicate_account_count == 0

assert difference == 0

assert (
    df_accounts_clean
    .select("AccountID")
    .distinct().count() == 1467
)

assert (
    df_accounts_clean.filter(
        (~F.col("CustomerReferenceExists")) |
        (~F.col("BranchReferenceExists"))
    ).count() == 0
)

print("ACCOUNT QUALITY VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist account Silver Delta tables
# MAGIC
# MAGIC Save clean accounts

# COMMAND ----------

(
    df_accounts_clean.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(account_silver_table)
)

print("Clean account table saved successfully.")

# COMMAND ----------

# MAGIC %md
# MAGIC Save rejected Account

# COMMAND ----------

(
    df_accounts_rejected.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(account_rejected_table)
)

print("Rejected account table saved successfully.")

# COMMAND ----------

# MAGIC %md
# MAGIC Save Duplicate Account

# COMMAND ----------

(
    df_accounts_duplicates.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(account_duplicate_table)
)

print("Duplicate account table saved successfully.")

# COMMAND ----------

# MAGIC %md
# MAGIC Verify Silver Table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TABLES IN financeflow.silver;

# COMMAND ----------

# MAGIC %md
# MAGIC Validate persisted record count

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     'Bronze Accounts' AS Dataset,
# MAGIC     COUNT(*) AS TotalRecords
# MAGIC FROM financeflow.bronze.accounts
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Silver Clean Accounts',
# MAGIC     COUNT(*)
# MAGIC FROM financeflow.silver.accounts
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Rejected Accounts',
# MAGIC     COUNT(*)
# MAGIC FROM financeflow.silver.accounts_rejected
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Duplicate Accounts',
# MAGIC     COUNT(*)
# MAGIC FROM financeflow.silver.accounts_duplicates;

# COMMAND ----------

# MAGIC %md
# MAGIC Trace rejected Account to rejected customer

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     c.CustomerID,
# MAGIC     c.FirstName,
# MAGIC     c.LastName,
# MAGIC     c.RejectionReasons AS CustomerRejectionReasons,
# MAGIC     COUNT(a.AccountID) AS AffectedAccounts
# MAGIC
# MAGIC FROM financeflow.silver.customers_rejected c
# MAGIC
# MAGIC INNER JOIN financeflow.silver.accounts_rejected a
# MAGIC     ON c.CustomerID = a.CustomerID
# MAGIC
# MAGIC GROUP BY
# MAGIC     c.CustomerID,
# MAGIC     c.FirstName,
# MAGIC     c.LastName,
# MAGIC     c.RejectionReasons
# MAGIC
# MAGIC ORDER BY AffectedAccounts DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Measure impact by original rejection reason

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC WITH CustomerImpact AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         c.CustomerID,
# MAGIC         a.AccountID,
# MAGIC         c.RejectionReasons
# MAGIC
# MAGIC     FROM financeflow.silver.customers_rejected c
# MAGIC
# MAGIC     INNER JOIN financeflow.silver.accounts_rejected a
# MAGIC         ON c.CustomerID = a.CustomerID
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     RejectionReason,
# MAGIC     COUNT(DISTINCT CustomerID) AS AffectedCustomers,
# MAGIC     COUNT(DISTINCT AccountID) AS AffectedAccounts
# MAGIC
# MAGIC FROM CustomerImpact
# MAGIC
# MAGIC LATERAL VIEW EXPLODE(RejectionReasons) r
# MAGIC AS RejectionReason
# MAGIC
# MAGIC GROUP BY RejectionReason
# MAGIC ORDER BY AffectedAccounts DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Analyse Acount by type and currency

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     AccountType,
# MAGIC     Currency,
# MAGIC     COUNT(*) AS TotalAccounts,
# MAGIC     SUM(Balance) AS TotalBalance,
# MAGIC     ROUND(AVG(Balance), 2) AS AverageBalance,
# MAGIC     SUM(CreditLimit) AS TotalCreditLimit
# MAGIC
# MAGIC FROM financeflow.silver.accounts
# MAGIC
# MAGIC GROUP BY AccountType, Currency
# MAGIC
# MAGIC ORDER BY AccountType, Currency;

# COMMAND ----------

# MAGIC %md
# MAGIC Calculate credit utilisation

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     AccountID,
# MAGIC     CustomerID,
# MAGIC     Currency,
# MAGIC     Balance,
# MAGIC     CreditLimit,
# MAGIC
# MAGIC     ROUND(
# MAGIC         TRY_DIVIDE(
# MAGIC             ABS(Balance),
# MAGIC             CreditLimit
# MAGIC         ) * 100,
# MAGIC         2
# MAGIC     ) AS CreditUtilisationPercentage
# MAGIC
# MAGIC FROM financeflow.silver.accounts
# MAGIC
# MAGIC WHERE AccountType = 'CREDIT'
# MAGIC     AND AccountStatus <> 'CLOSED'
# MAGIC     AND CreditLimit > 0
# MAGIC
# MAGIC ORDER BY CreditUtilisationPercentage DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Verify Persistent account data

# COMMAND ----------

df_saved_accounts = spark.table(
    account_silver_table
)

df_saved_account_rejected = spark.table(
    account_rejected_table
)

df_saved_account_duplicates = spark.table(
    account_duplicate_table
)

assert df_saved_accounts.count() == 1467

assert df_saved_account_rejected.count() == 33

assert df_saved_account_duplicates.count() == 0

assert (
    df_saved_accounts
    .select("AccountID")
    .distinct().count() == 1467
)

assert (
    df_saved_accounts
    .join(
        spark.table(customer_reference_table)
        .select("CustomerID"),
        on="CustomerID",
        how="left_anti"
    ).count() == 0
)

assert (
    df_saved_accounts
    .join(
        spark.table(branch_reference_table)
        .select("BranchID"),
        on="BranchID",
        how="left_anti"
    ).count() == 0
)

print("ACCOUNT SILVER PERSISTENCE: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Verify Delta History

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE HISTORY financeflow.silver.accounts;
