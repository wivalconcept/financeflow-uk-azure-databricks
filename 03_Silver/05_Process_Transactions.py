# Databricks notebook source
# MAGIC %md
# MAGIC Load project configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Load Data quality Utilities

# COMMAND ----------

# MAGIC %run ../00_Configuration/02_Data_Quality_Utilities

# COMMAND ----------

# MAGIC %md
# MAGIC Configure table names

# COMMAND ----------

from pyspark.sql.types import *
from decimal import Decimal

spark.conf.set(
    "spark.sql.session.timeZone",
    "UTC"
)

transaction_bronze_table = (
    f"{CATALOG_NAME}.{BRONZE_SCHEMA}.transactions"
)

transaction_silver_table = (
    f"{CATALOG_NAME}.{SILVER_SCHEMA}.transactions"
)

transaction_rejected_table = (
    f"{CATALOG_NAME}.{SILVER_SCHEMA}.transactions_rejected"
)

transaction_duplicate_table = (
    f"{CATALOG_NAME}.{SILVER_SCHEMA}.transactions_duplicates"
)

account_reference_table = (
    f"{CATALOG_NAME}.{SILVER_SCHEMA}.accounts"
)

customer_reference_table = (
    f"{CATALOG_NAME}.{SILVER_SCHEMA}.customers"
)

fx_reference_table = (
    f"{CATALOG_NAME}.{SILVER_SCHEMA}.exchange_rates"
)

print("Bronze:", transaction_bronze_table)
print("Silver:", transaction_silver_table)
print("Rejected:", transaction_rejected_table)
print("Duplicates:", transaction_duplicate_table)
print("Account reference:", account_reference_table)
print("Customer reference:", customer_reference_table)
print("FX reference:", fx_reference_table)

# COMMAND ----------

# MAGIC %md
# MAGIC Read Bronze transactions

# COMMAND ----------

df_transactions_bronze = spark.table(
    transaction_bronze_table
)

display(df_transactions_bronze.limit(10))

df_transactions_bronze.printSchema()

print(
    "Total Bronze transactions:",
    df_transactions_bronze.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Profile Bronze Transaction

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalTransactions,
# MAGIC
# MAGIC     COUNT(DISTINCT TransactionID)
# MAGIC         AS UniqueTransactions,
# MAGIC
# MAGIC     COUNT(*) - COUNT(DISTINCT TransactionID)
# MAGIC         AS DuplicateExcess,
# MAGIC
# MAGIC     COUNT_IF(AccountID IS NULL)
# MAGIC         AS MissingAccountID,
# MAGIC
# MAGIC     COUNT_IF(CustomerID IS NULL)
# MAGIC         AS MissingCustomerID,
# MAGIC
# MAGIC     COUNT_IF(Payment.Amount < 0)
# MAGIC         AS NegativeAmounts,
# MAGIC
# MAGIC     COUNT_IF(Payment.Amount = 0)
# MAGIC         AS ZeroAmounts,
# MAGIC
# MAGIC     COUNT_IF(Payment.Currency = 'XYZ')
# MAGIC         AS InvalidCurrencies,
# MAGIC
# MAGIC     COUNT_IF(TransactionTimestamp IS NULL)
# MAGIC         AS MissingTimestamps,
# MAGIC
# MAGIC     COUNT_IF(_rescued_data IS NOT NULL)
# MAGIC         AS RescuedRecords
# MAGIC
# MAGIC FROM financeflow.bronze.transactions;

# COMMAND ----------

# MAGIC %md
# MAGIC Profile Transaction Categories

# COMMAND ----------

for column_name in [
    "Payment.Currency",
    "Payment.TransactionType",
    "Payment.PaymentMethod",
    "Payment.Status",
    "Channel"
]:

    print(f"Profiling: {column_name}")

    display(
        df_transactions_bronze
        .groupBy(column_name)
        .count()
        .orderBy(F.col("count").desc())
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Flatten nested json structure

# COMMAND ----------

df_transactions_flattened = (
    df_transactions_bronze
    .select(

        "TransactionID",
        "AccountID",
        "CustomerID",
        "TransactionTimestamp",

        F.col("Payment.Amount")
        .alias("Amount"),

        F.col("Payment.Currency")
        .alias("Currency"),

        F.col("Payment.TransactionType")
        .alias("TransactionType"),

        F.col("Payment.PaymentMethod")
        .alias("PaymentMethod"),

        F.col("Payment.Status")
        .alias("TransactionStatus"),

        F.col("Merchant.MerchantID")
        .alias("MerchantID"),

        F.col("Merchant.MerchantName")
        .alias("MerchantName"),

        F.col("Merchant.Category")
        .alias("MerchantCategory"),

        F.col("Location.City")
        .alias("TransactionCity"),

        F.col("Location.Country")
        .alias("TransactionCountry"),

        "Channel",
        "RiskIndicators",
        "DeviceMetadata",
        "IngestionTimestamp",

        "_source_file_name",
        "_source_file_path",
        "_source_file_size",
        "_source_file_modified_at",
        "_bronze_ingested_at",
        "_rescued_data"
    )
)

display(df_transactions_flattened.limit(20))

df_transactions_flattened.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Validate Flattening

# COMMAND ----------

bronze_count = df_transactions_bronze.count()

flattened_count = df_transactions_flattened.count()

print("Bronze records:", bronze_count)

print("Flattened records:", flattened_count)

print(
    "Flattened columns:",
    len(df_transactions_flattened.columns)
)

print(
    "Record difference:",
    bronze_count - flattened_count
)

assert bronze_count == flattened_count

assert flattened_count == 50200

assert len(df_transactions_flattened.columns) == 24

print("TRANSACTION FLATTENING: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Standardise transaction columns

# COMMAND ----------

df_transactions_standardised = (
    df_transactions_flattened

    .withColumn(
        "TransactionID",
        standardise_text("TransactionID")
    )

    .withColumn(
        "AccountID",
        standardise_text("AccountID")
    )

    .withColumn(
        "CustomerID",
        standardise_text("CustomerID")
    )

    .withColumn(
        "Currency",
        standardise_text("Currency")
    )

    .withColumn(
        "TransactionType",
        standardise_text("TransactionType")
    )

    .withColumn(
        "PaymentMethod",
        standardise_text("PaymentMethod")
    )

    .withColumn(
        "TransactionStatus",
        standardise_text("TransactionStatus")
    )

    .withColumn(
        "Channel",
        standardise_text("Channel")
    )

    .withColumn(
        "MerchantID",
        standardise_text("MerchantID")
    )

    .withColumn(
        "MerchantCategory",
        standardise_text("MerchantCategory")
    )

    .withColumn(
        "TransactionCity",
        standardise_name("TransactionCity")
    )

    .withColumn(
        "TransactionCountry",
        standardise_text("TransactionCountry")
    )

    .withColumn(
        "TransactionDate",
        F.to_date("TransactionTimestamp")
    )
)

display(df_transactions_standardised.limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC Validate standardisation

# COMMAND ----------

display(
    df_transactions_standardised
    .groupBy("Channel")
    .count()
    .orderBy(F.col("count").desc())
)

display(
    df_transactions_standardised
    .groupBy("TransactionStatus")
    .count()
)

display(
    df_transactions_standardised
    .groupBy("Currency")
    .count()
)

assert df_transactions_standardised.count() == 50200

print("TRANSACTION STANDARDISATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Identify duplicate transaction ID

# COMMAND ----------

df_transaction_duplicate_keys = (
    df_transactions_standardised
    .groupBy("TransactionID")
    .count()
    .filter(F.col("count") > 1)
)

display(df_transaction_duplicate_keys)

print(
    "Duplicate transaction keys:",
    df_transaction_duplicate_keys.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Let's apply window based deduplication

# COMMAND ----------

transaction_window = (
    Window
    .partitionBy("TransactionID")
    .orderBy(
        F.col("IngestionTimestamp").desc_nulls_last(),
        F.col("_bronze_ingested_at").desc(),
        F.col("_source_file_path").asc()
    )
)

df_transactions_ranked = (
    df_transactions_standardised
    .withColumn(
        "RowNumber",
        F.row_number().over(transaction_window)
    )
)

df_transactions_deduplicated = (
    df_transactions_ranked
    .filter(
        (F.col("RowNumber") == 1) |
        is_missing("TransactionID")
    )
    .drop("RowNumber")
)

df_transactions_duplicates = (
    df_transactions_ranked
    .filter(
        (F.col("RowNumber") > 1) &
        (~is_missing("TransactionID"))
    )
    .withColumn(
        "DuplicateReason",
        F.lit("DUPLICATE_TRANSACTION_ID")
    )
)

print(
    "Deduplicated transactions:",
    df_transactions_deduplicated.count()
)

print(
    "Duplicate transactions:",
    df_transactions_duplicates.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Deduplication quality gate

# COMMAND ----------

standardised_count = (
    df_transactions_standardised.count()
)

deduplicated_count = (
    df_transactions_deduplicated.count()
)

duplicate_count = (
    df_transactions_duplicates.count()
)

assert standardised_count == 50200

assert deduplicated_count == 50000

assert duplicate_count == 200

assert (
    standardised_count ==
    deduplicated_count + duplicate_count
)

assert (
    df_transactions_deduplicated
    .select("TransactionID")
    .distinct().count() == 50000
)

print("TRANSACTION DEDUPLICATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Prepare Silver Account reference

# COMMAND ----------

df_transaction_account_reference = (
    spark.table(account_reference_table)
    .select(

        "AccountID",

        F.col("CustomerID")
        .alias("AccountCustomerID"),

        F.col("BranchID")
        .alias("AccountBranchID"),

        F.col("AccountType")
        .alias("ReferencedAccountType"),

        F.col("Currency")
        .alias("AccountCurrency"),

        F.col("AccountStatus")
        .alias("ReferencedAccountStatus"),

        F.col("OpeningDate")
        .alias("AccountOpeningDate")
    )
    .withColumn(
        "AccountReferenceExists",
        F.lit(True)
    )
)

display(
    df_transaction_account_reference.limit(10)
)

assert df_transaction_account_reference.count() == 1467

assert (
    df_transaction_account_reference
    .select("AccountID")
    .distinct().count() == 1467
)

print("ACCOUNT REFERENCE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Join Transaction with Silver Account

# COMMAND ----------

df_transactions_account_enriched = (
    df_transactions_deduplicated

    .join(
        F.broadcast(
            df_transaction_account_reference
        ),
        on="AccountID",
        how="left"
    )

    .withColumn(
        "AccountReferenceExists",
        F.coalesce(
            F.col("AccountReferenceExists"),
            F.lit(False)
        )
    )
)

assert (
    df_transactions_account_enriched.count() ==
    df_transactions_deduplicated.count()
)

display(
    df_transactions_account_enriched
    .groupBy("AccountReferenceExists")
    .count()
)

print("ACCOUNT JOIN CARDINALITY: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Recover missing Customer ID

# COMMAND ----------

df_transactions_customer_recovered = (
    df_transactions_account_enriched

    .withColumn(
        "OriginalCustomerID",
        F.col("CustomerID")
    )

    .withColumn(
        "CustomerIDRecovered",

        is_missing("CustomerID") &
        F.col("AccountCustomerID").isNotNull()
    )

    .withColumn(
        "CustomerID",

        F.when(
            F.col("CustomerIDRecovered"),
            F.col("AccountCustomerID")
        )
        .otherwise(F.col("CustomerID"))
    )
)

display(
    df_transactions_customer_recovered
    .filter(F.col("CustomerIDRecovered"))
    .select(
        "TransactionID",
        "AccountID",
        "OriginalCustomerID",
        "AccountCustomerID",
        "CustomerID",
        "CustomerIDRecovered"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Measure customer recover Success

# COMMAND ----------

display(
    df_transactions_customer_recovered
    .agg(

        F.count("*")
        .alias("TotalTransactions"),

        F.count_if(
            is_missing("OriginalCustomerID")
        )
        .alias("OriginalMissingCustomerIDs"),

        F.count_if(
            F.col("CustomerIDRecovered")
        )
        .alias("RecoveredCustomerIDs"),

        F.count_if(
            is_missing("CustomerID")
        )
        .alias("RemainingMissingCustomerIDs"),

        F.count_if(
            ~F.col("AccountReferenceExists")
        )
        .alias("InvalidAccountReferences"),

        F.count_if(
            F.col("AccountReferenceExists") &
            (~is_missing("CustomerID")) &
            (
                F.col("CustomerID") !=
                F.col("AccountCustomerID")
            )
        )
        .alias("CustomerAccountMismatches")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC load quarantined Account reference

# COMMAND ----------

df_rejected_account_reference = (
    spark.table(
        f"{CATALOG_NAME}.{SILVER_SCHEMA}.accounts_rejected"
    )
    .select("AccountID")
    .filter(~is_missing("AccountID"))
    .distinct()
    .withColumn(
        "AccountPreviouslyRejected",
        F.lit(True)
    )
)

print(
    "Quarantined account references:",
    df_rejected_account_reference.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Classify invalid account reference

# COMMAND ----------

df_transactions_account_classified = (
    df_transactions_customer_recovered

    .join(
        F.broadcast(
            df_rejected_account_reference
        ),
        on="AccountID",
        how="left"
    )

    .withColumn(
        "AccountPreviouslyRejected",
        F.coalesce(
            F.col("AccountPreviouslyRejected"),
            F.lit(False)
        )
    )

    .withColumn(
        "AccountReferenceStatus",

        F.when(
            is_missing("AccountID"),
            F.lit("MISSING_ACCOUNT_ID")
        )

        .when(
            F.col("AccountReferenceExists"),
            F.lit("VALID_ACCOUNT")
        )

        .when(
            F.col("AccountPreviouslyRejected"),
            F.lit("QUARANTINED_ACCOUNT")
        )

        .otherwise(
            F.lit("ACCOUNT_NOT_FOUND")
        )
    )
)

display(
    df_transactions_account_classified
    .groupBy("AccountReferenceStatus")
    .count()
    .orderBy(F.col("count").desc())
)

assert (
    df_transactions_account_classified.count()
    == 50000
)

# COMMAND ----------

# MAGIC %md
# MAGIC Prepare customer reference dataset

# COMMAND ----------

df_transaction_customer_reference = (
    spark.table(customer_reference_table)

    .select(
        "CustomerID",
        "CustomerSegment",
        "RiskRating",
        "CustomerStatus",
        "RequiresReview"
    )

    .withColumn(
        "CustomerReferenceExists",
        F.lit(True)
    )
)

assert (
    df_transaction_customer_reference.count()
    == 980
)

assert (
    df_transaction_customer_reference
    .select("CustomerID")
    .distinct().count() == 980
)

display(
    df_transaction_customer_reference.limit(10)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Enrich transaction with Customer Attribute

# COMMAND ----------

df_transactions_customer_enriched = (
    df_transactions_account_classified

    .join(
        F.broadcast(
            df_transaction_customer_reference
        ),
        on="CustomerID",
        how="left"
    )

    .withColumn(
        "CustomerReferenceExists",
        F.coalesce(
            F.col("CustomerReferenceExists"),
            F.lit(False)
        )
    )
)

assert (
    df_transactions_customer_enriched.count()
    == 50000
)

display(
    df_transactions_customer_enriched.select(
        "TransactionID",
        "AccountID",
        "CustomerID",
        "CustomerSegment",
        "RiskRating",
        "CustomerStatus",
        "AccountReferenceExists",
        "CustomerReferenceExists"
    ).limit(20)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate both Reference relationship

# COMMAND ----------

display(
    df_transactions_customer_enriched

    .groupBy(
        "AccountReferenceExists",
        "CustomerReferenceExists"
    )

    .count()

    .orderBy(F.col("count").desc())
)

# COMMAND ----------

# MAGIC %md
# MAGIC Prepare exchange rate dataset

# COMMAND ----------

df_transaction_fx_reference = (
    spark.table(fx_reference_table)

    .select(

        F.col("RateDate")
        .alias("TransactionDate"),

        "Currency",
        "RateToGBP",

        F.col("Source")
        .alias("ExchangeRateSource")
    )

    .withColumn(
        "ExchangeRateExists",
        F.lit(True)
    )
)

display(
    df_transaction_fx_reference.limit(10)
)

assert df_transaction_fx_reference.count() == 1095

assert (
    df_transaction_fx_reference
    .select(
        "TransactionDate",
        "Currency"
    )
    .distinct().count() == 1095
)

print("FX REFERENCE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Join Transaction with daily exchange rate

# COMMAND ----------

df_transactions_fx_enriched = (
    df_transactions_customer_enriched

    .join(
        F.broadcast(
            df_transaction_fx_reference
        ),

        on=[
            "TransactionDate",
            "Currency"
        ],

        how="left"
    )

    .withColumn(
        "ExchangeRateExists",

        F.coalesce(
            F.col("ExchangeRateExists"),
            F.lit(False)
        )
    )
)

display(
    df_transactions_fx_enriched.select(
        "TransactionID",
        "TransactionDate",
        "Amount",
        "Currency",
        "RateToGBP",
        "ExchangeRateExists"
    ).limit(20)
)

assert df_transactions_fx_enriched.count() == 50000

print("FX JOIN CARDINALITY: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Analyse exchange rate coverage

# COMMAND ----------

display(
    df_transactions_fx_enriched

    .groupBy(
        "Currency",
        "ExchangeRateExists"
    )

    .count()

    .orderBy(
        "Currency",
        "ExchangeRateExists"
    )
)

print(
    "Transactions without exchange rates:",

    df_transactions_fx_enriched
    .filter(
        ~F.col("ExchangeRateExists")
    )
    .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Lets covert transaction amount into GBP

# COMMAND ----------

df_transactions_gbp = (
    df_transactions_fx_enriched

    .withColumn(
        "AmountGBP",

        F.round(
            F.col("Amount") *
            F.col("RateToGBP"),
            2
        ).cast("decimal(20,2)")
    )

    .withColumn(
        "ReportingCurrency",
        F.lit("GBP")
    )
)

display(
    df_transactions_gbp.select(
        "TransactionID",
        "TransactionDate",
        "Currency",
        "Amount",
        "RateToGBP",
        "AmountGBP",
        "ReportingCurrency"
    ).limit(30)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate GBP conversion

# COMMAND ----------

display(
    df_transactions_gbp.agg(

        F.count("*")
        .alias("TotalTransactions"),

        F.count_if(
            F.col("ExchangeRateExists")
        )
        .alias("MatchedExchangeRates"),

        F.count_if(
            ~F.col("ExchangeRateExists")
        )
        .alias("MissingExchangeRates"),

        F.count_if(
            F.col("AmountGBP").isNotNull()
        )
        .alias("ConvertedTransactions"),

        F.count_if(
            (F.col("Currency") == "GBP") &
            (F.col("AmountGBP") != F.col("Amount"))
        )
        .alias("GBPConversionMismatches")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Profile business categories

# COMMAND ----------

for column_name in [
    "TransactionType",
    "PaymentMethod",
    "TransactionStatus",
    "Channel",
    "Currency"
]:

    print(f"Business categories: {column_name}")

    display(
        df_transactions_gbp
        .groupBy(column_name)
        .count()
        .orderBy(F.col("count").desc())
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Define Transaction Validation Rule

# COMMAND ----------

valid_transaction_types = [
    "DEBIT",
    "CREDIT"
]

valid_transaction_statuses = [
    "COMPLETED",
    "PENDING",
    "FAILED",
    "REVERSED"
]

valid_transaction_channels = [
    "MOBILE BANKING",
    "ONLINE BANKING",
    "ATM",
    "BRANCH",
    "POS"
]

valid_transaction_currencies = [
    "GBP",
    "USD",
    "EUR"
]

transaction_quality_rules = {

    "MISSING_TRANSACTION_ID":
        is_missing("TransactionID"),

    "MISSING_ACCOUNT_ID":
        is_missing("AccountID"),

    "ACCOUNT_NOT_FOUND":
        F.col("AccountReferenceStatus") ==
        "ACCOUNT_NOT_FOUND",

    "QUARANTINED_ACCOUNT":
        F.col("AccountReferenceStatus") ==
        "QUARANTINED_ACCOUNT",

    "MISSING_CUSTOMER_ID":
        is_missing("CustomerID"),

    "INVALID_CUSTOMER_REFERENCE":
        (~is_missing("CustomerID")) &
        (~F.col("CustomerReferenceExists")),

    "CUSTOMER_ACCOUNT_MISMATCH":
        F.col("AccountReferenceExists") &
        (~is_missing("CustomerID")) &
        (
            F.col("CustomerID") !=
            F.col("AccountCustomerID")
        ),

    "INVALID_TRANSACTION_TIMESTAMP":
        F.col("TransactionTimestamp").isNull() |
        (
            F.col("TransactionTimestamp") >
            F.current_timestamp()
        ),

    "TRANSACTION_BEFORE_ACCOUNT_OPENING":
        F.col("AccountReferenceExists") &
        (
            F.col("TransactionDate") <
            F.col("AccountOpeningDate")
        ),

    "INVALID_TRANSACTION_AMOUNT":
        F.col("Amount").isNull() |
        (F.col("Amount") <= 0),

    "INVALID_CURRENCY":
        is_missing("Currency") |
        (~F.col("Currency").isin(
            valid_transaction_currencies
        )),

    "INVALID_TRANSACTION_TYPE":
        is_missing("TransactionType") |
        (~F.col("TransactionType").isin(
            valid_transaction_types
        )),

    "INVALID_TRANSACTION_STATUS":
        is_missing("TransactionStatus") |
        (~F.col("TransactionStatus").isin(
            valid_transaction_statuses
        )),

    "INVALID_CHANNEL":
        is_missing("Channel") |
        (~F.col("Channel").isin(
            valid_transaction_channels
        )),

    "MISSING_PAYMENT_METHOD":
        is_missing("PaymentMethod"),

    "MISSING_EXCHANGE_RATE":
        ~F.col("ExchangeRateExists"),

    "INVALID_EXCHANGE_RATE":
        F.col("ExchangeRateExists") &
        (
            F.col("RateToGBP").isNull() |
            (F.col("RateToGBP") <= 0)
        ),

    "GBP_CONVERSION_FAILURE":
        F.col("ExchangeRateExists") &
        F.col("Amount").isNotNull() &
        F.col("AmountGBP").isNull(),

    "GBP_CONVERSION_MISMATCH":
        (F.col("Currency") == "GBP") &
        (
            F.col("AmountGBP") !=
            F.col("Amount")
        ),

    "RESCUED_SOURCE_DATA":
        F.col("_rescued_data").isNotNull()
}

print(
    "Total transaction quality rules:",
    len(transaction_quality_rules)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Apply reuseable quality Framework

# COMMAND ----------

df_transactions_validated = apply_quality_rules(
    df_transactions_gbp,
    transaction_quality_rules
)

display(
    df_transactions_validated.select(

        "TransactionID",
        "AccountID",
        "CustomerID",
        "Amount",
        "Currency",
        "AmountGBP",
        "AccountReferenceStatus",
        "CustomerIDRecovered",
        "ExchangeRateExists",
        "RejectionReasons",
        "DataQualityStatus"

    ).limit(30)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Seperate clean and rejected Transaction

# COMMAND ----------

df_transactions_clean, df_transactions_rejected = (
    split_quality_records(
        df_transactions_validated
    )
)

print(
    "Clean transactions:",
    df_transactions_clean.count()
)

print(
    "Rejected transactions:",
    df_transactions_rejected.count()
)

print(
    "Duplicate transactions:",
    df_transactions_duplicates.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Analyse Individual Rejected Reason

# COMMAND ----------

df_transaction_rejection_summary = (
    df_transactions_rejected

    .select(
        F.explode("RejectionReasons")
        .alias("RejectionReason")
    )

    .groupBy("RejectionReason")

    .agg(
        F.count("*")
        .alias("TotalOccurrences")
    )

    .orderBy(
        F.col("TotalOccurrences").desc()
    )
)

display(df_transaction_rejection_summary)

# COMMAND ----------

# MAGIC %md
# MAGIC Analyse Multiple Validation Failures

# COMMAND ----------

display(
    df_transactions_rejected

    .withColumn(
        "NumberOfFailures",
        F.size("RejectionReasons")
    )

    .groupBy("NumberOfFailures")

    .agg(
        F.count("*")
        .alias("TotalTransactions")
    )

    .orderBy("NumberOfFailures")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Check recovered transaction

# COMMAND ----------

display(
    df_transactions_validated

    .filter(
        F.col("CustomerIDRecovered")
    )

    .groupBy("DataQualityStatus")

    .agg(
        F.count("*")
        .alias("RecoveredTransactions")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Analyse Transaction quality by Status

# COMMAND ----------

display(
    df_transactions_validated

    .groupBy(
        "TransactionStatus",
        "DataQualityStatus"
    )

    .agg(
        F.count("*")
        .alias("TotalTransactions")
    )

    .orderBy(
        "TransactionStatus",
        "DataQualityStatus"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Execute reuseable reconciliation function

# COMMAND ----------

transaction_quality_audit = reconcile_quality(

    "Transactions",

    df_transactions_deduplicated,

    df_transactions_clean,

    df_transactions_rejected
)

display(
    spark.createDataFrame(
        [transaction_quality_audit]
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Automate reconciliation quality gate

# COMMAND ----------

bronze_transaction_count = (
    df_transactions_bronze.count()
)

clean_transaction_count = (
    df_transactions_clean.count()
)

rejected_transaction_count = (
    df_transactions_rejected.count()
)

duplicate_transaction_count = (
    df_transactions_duplicates.count()
)

transaction_difference = (

    bronze_transaction_count

    - clean_transaction_count

    - rejected_transaction_count

    - duplicate_transaction_count
)

assert bronze_transaction_count == 50200

assert duplicate_transaction_count == 200

assert (
    clean_transaction_count +
    rejected_transaction_count == 50000
)

assert transaction_difference == 0

assert (
    df_transactions_clean
    .select("TransactionID")
    .distinct().count()
    == clean_transaction_count
)

print("Bronze:", bronze_transaction_count)

print("Clean:", clean_transaction_count)

print("Rejected:", rejected_transaction_count)

print("Duplicates:", duplicate_transaction_count)

print("Difference:", transaction_difference)

print("TRANSACTION RECONCILIATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate Original currency amount

# COMMAND ----------

df_bronze_financial_totals = (
    df_transactions_flattened

    .withColumn(
        "Currency",
        standardise_text("Currency")
    )

    .groupBy("Currency")

    .agg(
        F.count("*")
        .alias("BronzeRecords"),

        F.sum("Amount")
        .alias("BronzeAmount")
    )
)

df_processed_transactions = (

    df_transactions_clean
    .select("Currency", "Amount")

    .unionByName(
        df_transactions_rejected
        .select("Currency", "Amount")
    )

    .unionByName(
        df_transactions_duplicates
        .select("Currency", "Amount")
    )
)

df_processed_financial_totals = (
    df_processed_transactions

    .groupBy("Currency")

    .agg(
        F.count("*")
        .alias("ProcessedRecords"),

        F.sum("Amount")
        .alias("ProcessedAmount")
    )
)

display(df_bronze_financial_totals)

display(df_processed_financial_totals)

# COMMAND ----------

# MAGIC %md
# MAGIC Compare bronze and processed financial totals

# COMMAND ----------

df_currency_reconciliation = (

    df_bronze_financial_totals

    .join(
        df_processed_financial_totals,
        on="Currency",
        how="full"
    )

    .withColumn(
        "RecordDifference",

        F.coalesce(F.col("BronzeRecords"), F.lit(0)) -
        F.coalesce(F.col("ProcessedRecords"), F.lit(0))
    )

    .withColumn(
        "AmountDifference",

        F.coalesce(F.col("BronzeAmount"), F.lit(0)) -
        F.coalesce(F.col("ProcessedAmount"), F.lit(0))
    )

    .withColumn(
        "ReconciliationStatus",

        F.when(
            (F.col("RecordDifference") == 0) &
            (F.col("AmountDifference") == 0),
            F.lit("PASSED")
        )
        .otherwise("FAILED")
    )
)

display(
    df_currency_reconciliation
    .orderBy("Currency")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Financial reconciliation quality gate

# COMMAND ----------

failed_currency_reconciliations = (

    df_currency_reconciliation

    .filter(
        F.col("ReconciliationStatus") != "PASSED"
    )

    .count()
)

assert failed_currency_reconciliations == 0

assert df_currency_reconciliation.count() == 4

print("ORIGINAL CURRENCY RECONCILIATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Independently recalculate GBP Amount

# COMMAND ----------

df_gbp_conversion_check = (

    df_transactions_clean

    .withColumn(
        "ExpectedAmountGBP",

        F.round(
            F.col("Amount") *
            F.col("RateToGBP"),
            2
        ).cast("decimal(20,2)")
    )

    .withColumn(
        "ConversionDifference",

        F.col("AmountGBP") -
        F.col("ExpectedAmountGBP")
    )
)

display(
    df_gbp_conversion_check.select(
        "TransactionID",
        "Currency",
        "Amount",
        "RateToGBP",
        "AmountGBP",
        "ExpectedAmountGBP",
        "ConversionDifference"
    ).limit(20)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Automated currency conversion validation

# COMMAND ----------

conversion_mismatches = (

    df_gbp_conversion_check

    .filter(
        ~F.col("AmountGBP").eqNullSafe(
            F.col("ExpectedAmountGBP")
        )
    )

    .count()
)

gbp_identity_mismatches = (

    df_transactions_clean

    .filter(
        (F.col("Currency") == "GBP") &

        (
            (~F.col("AmountGBP").eqNullSafe(
                F.col("Amount")
            )) |

            (F.col("RateToGBP") != 1)
        )
    )

    .count()
)

missing_converted_amounts = (

    df_transactions_clean

    .filter(
        F.col("AmountGBP").isNull()
    )

    .count()
)

print(
    "Conversion mismatches:",
    conversion_mismatches
)

print(
    "GBP identity mismatches:",
    gbp_identity_mismatches
)

print(
    "Missing converted amounts:",
    missing_converted_amounts
)

assert conversion_mismatches == 0

assert gbp_identity_mismatches == 0

assert missing_converted_amounts == 0

print("GBP CONVERSION VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Calculate GBP Financial Total

# COMMAND ----------

def get_gbp_financial_summary(df, dataset_name):

    return (

        df.agg(

            F.count("*")
            .alias("TotalRecords"),

            F.count("AmountGBP")
            .alias("ConvertedRecords"),

            F.count_if(
                F.col("AmountGBP").isNull()
            )
            .alias("UnconvertedRecords"),

            F.sum("AmountGBP")
            .alias("TotalAmountGBP")
        )

        .withColumn(
            "Dataset",
            F.lit(dataset_name)
        )

        .select(
            "Dataset",
            "TotalRecords",
            "ConvertedRecords",
            "UnconvertedRecords",
            "TotalAmountGBP"
        )
    )


df_deduplicated_gbp_summary = (
    get_gbp_financial_summary(
        df_transactions_gbp,
        "Deduplicated"
    )
)

df_clean_gbp_summary = (
    get_gbp_financial_summary(
        df_transactions_clean,
        "Clean"
    )
)

df_rejected_gbp_summary = (
    get_gbp_financial_summary(
        df_transactions_rejected,
        "Rejected"
    )
)

df_gbp_financial_summary = (

    df_deduplicated_gbp_summary

    .unionByName(df_clean_gbp_summary)

    .unionByName(df_rejected_gbp_summary)
)

display(df_gbp_financial_summary)

# COMMAND ----------

# MAGIC %md
# MAGIC Verify GBP financial reconciliation

# COMMAND ----------

financial_results = {

    row["Dataset"]: row.asDict()

    for row in
    df_gbp_financial_summary.collect()
}

deduplicated_gbp_total = (
    financial_results["Deduplicated"]
    ["TotalAmountGBP"]
)

clean_gbp_total = (
    financial_results["Clean"]
    ["TotalAmountGBP"]
)

rejected_gbp_total = (
    financial_results["Rejected"]
    ["TotalAmountGBP"]
)

gbp_financial_difference = (

    deduplicated_gbp_total

    - clean_gbp_total

    - rejected_gbp_total
)

print(
    f"Deduplicated GBP total: "
    f"£{deduplicated_gbp_total:,.2f}"
)

print(
    f"Clean GBP total: "
    f"£{clean_gbp_total:,.2f}"
)

print(
    f"Rejected GBP total: "
    f"£{rejected_gbp_total:,.2f}"
)

print(
    f"Financial difference: "
    f"£{gbp_financial_difference:,.2f}"
)

assert gbp_financial_difference == Decimal("0.00")

print("GBP FINANCIAL RECONCILIATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Register temporary views

# COMMAND ----------

df_transactions_gbp.createOrReplaceTempView(
    "tmp_transactions_gbp"
)

df_transactions_clean.createOrReplaceTempView(
    "tmp_transactions_clean"
)

df_transactions_rejected.createOrReplaceTempView(
    "tmp_transactions_rejected"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC WITH FinancialTotals AS (
# MAGIC
# MAGIC     SELECT
# MAGIC
# MAGIC         (
# MAGIC             SELECT SUM(AmountGBP)
# MAGIC             FROM tmp_transactions_gbp
# MAGIC         ) AS DeduplicatedGBP,
# MAGIC
# MAGIC         (
# MAGIC             SELECT SUM(AmountGBP)
# MAGIC             FROM tmp_transactions_clean
# MAGIC         ) AS CleanGBP,
# MAGIC
# MAGIC         (
# MAGIC             SELECT SUM(AmountGBP)
# MAGIC             FROM tmp_transactions_rejected
# MAGIC         ) AS RejectedGBP
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     DeduplicatedGBP,
# MAGIC     CleanGBP,
# MAGIC     RejectedGBP,
# MAGIC
# MAGIC     DeduplicatedGBP - CleanGBP - RejectedGBP
# MAGIC         AS FinancialDifference,
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN DeduplicatedGBP - CleanGBP - RejectedGBP = 0
# MAGIC         THEN 'PASSED'
# MAGIC         ELSE 'FAILED'
# MAGIC     END AS ReconciliationStatus
# MAGIC
# MAGIC FROM FinancialTotals;

# COMMAND ----------

# MAGIC %md
# MAGIC Completed transaction financial summary

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     COUNT(*) AS CompletedTransactions,
# MAGIC
# MAGIC     SUM(AmountGBP) AS TotalTransactionVolumeGBP,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN TransactionType = 'CREDIT'
# MAGIC             THEN AmountGBP
# MAGIC             ELSE 0
# MAGIC         END
# MAGIC     ) AS TotalCreditsGBP,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN TransactionType = 'DEBIT'
# MAGIC             THEN AmountGBP
# MAGIC             ELSE 0
# MAGIC         END
# MAGIC     ) AS TotalDebitsGBP,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN TransactionType = 'CREDIT'
# MAGIC             THEN AmountGBP
# MAGIC             WHEN TransactionType = 'DEBIT'
# MAGIC             THEN -AmountGBP
# MAGIC             ELSE 0
# MAGIC         END
# MAGIC     ) AS NetTransactionFlowGBP,
# MAGIC
# MAGIC     ROUND(
# MAGIC         AVG(AmountGBP),
# MAGIC         2
# MAGIC     ) AS AverageTransactionValueGBP
# MAGIC
# MAGIC FROM tmp_transactions_clean
# MAGIC
# MAGIC WHERE TransactionStatus = 'COMPLETED';

# COMMAND ----------

# MAGIC %md
# MAGIC Persist Silver transaction Delta tables

# COMMAND ----------

assert df_transactions_clean.count() == 48402

assert df_transactions_rejected.count() == 1598

assert df_transactions_duplicates.count() == 200

assert failed_currency_reconciliations == 0

assert conversion_mismatches == 0

assert gbp_identity_mismatches == 0

assert missing_converted_amounts == 0

assert gbp_financial_difference == Decimal("0.00")

assert (
    df_transactions_clean
    .filter(
        (~F.col("AccountReferenceExists")) |
        (~F.col("CustomerReferenceExists")) |
        (~F.col("ExchangeRateExists"))
    ).count() == 0
)

print("TRANSACTION PRE-PERSISTENCE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Save Clean Transactions

# COMMAND ----------

(
    df_transactions_clean.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(transaction_silver_table)
)

print("Clean transaction table saved successfully.")

# COMMAND ----------

# MAGIC %md
# MAGIC Save rejected transaction

# COMMAND ----------

(
    df_transactions_rejected.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(transaction_rejected_table)
)

print("Rejected transaction table saved successfully.")

# COMMAND ----------

# MAGIC %md
# MAGIC Save duplicate Transaction

# COMMAND ----------

(
    df_transactions_duplicates.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(transaction_duplicate_table)
)

print("Duplicate transaction table saved successfully.")

# COMMAND ----------

# MAGIC %md
# MAGIC Verify All Silver Table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TABLES IN financeflow.silver;

# COMMAND ----------

# MAGIC %md
# MAGIC Verify Persistent transaction count

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     'Bronze Transactions' AS Dataset,
# MAGIC     COUNT(*) AS TotalRecords
# MAGIC FROM financeflow.bronze.transactions
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Silver Clean Transactions',
# MAGIC     COUNT(*)
# MAGIC FROM financeflow.silver.transactions
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Rejected Transactions',
# MAGIC     COUNT(*)
# MAGIC FROM financeflow.silver.transactions_rejected
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Duplicate Transactions',
# MAGIC     COUNT(*)
# MAGIC FROM financeflow.silver.transactions_duplicates;

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect Delta table properties

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE DETAIL financeflow.silver.transactions;

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect Persistent table schema

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE TABLE financeflow.silver.transactions;

# COMMAND ----------

# MAGIC %md
# MAGIC Persistent Financial Reconciliation

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     'Clean Transactions' AS Dataset,
# MAGIC     COUNT(*) AS TotalRecords,
# MAGIC     COUNT(AmountGBP) AS ConvertedRecords,
# MAGIC     SUM(AmountGBP) AS TotalAmountGBP
# MAGIC
# MAGIC FROM financeflow.silver.transactions
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Rejected Transactions',
# MAGIC     COUNT(*),
# MAGIC     COUNT(AmountGBP),
# MAGIC     SUM(AmountGBP)
# MAGIC
# MAGIC FROM financeflow.silver.transactions_rejected;

# COMMAND ----------

# MAGIC %md
# MAGIC Verify persistent completed transaction KPIs

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     COUNT(*) AS CompletedTransactions,
# MAGIC
# MAGIC     SUM(AmountGBP) AS TotalTransactionVolumeGBP,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN TransactionType = 'CREDIT'
# MAGIC             THEN AmountGBP
# MAGIC             ELSE 0
# MAGIC         END
# MAGIC     ) AS TotalCreditsGBP,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN TransactionType = 'DEBIT'
# MAGIC             THEN AmountGBP
# MAGIC             ELSE 0
# MAGIC         END
# MAGIC     ) AS TotalDebitsGBP,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN TransactionType = 'CREDIT'
# MAGIC             THEN AmountGBP
# MAGIC             WHEN TransactionType = 'DEBIT'
# MAGIC             THEN -AmountGBP
# MAGIC             ELSE 0
# MAGIC         END
# MAGIC     ) AS NetTransactionFlowGBP,
# MAGIC
# MAGIC     ROUND(
# MAGIC         AVG(AmountGBP),
# MAGIC         2
# MAGIC     ) AS AverageTransactionValueGBP
# MAGIC
# MAGIC FROM financeflow.silver.transactions
# MAGIC
# MAGIC WHERE TransactionStatus = 'COMPLETED';

# COMMAND ----------

# MAGIC %md
# MAGIC Automated persistence quality gate

# COMMAND ----------

df_saved_transactions = spark.table(
    transaction_silver_table
)

df_saved_transactions_rejected = spark.table(
    transaction_rejected_table
)

df_saved_transactions_duplicates = spark.table(
    transaction_duplicate_table
)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate persistent records and financial amounts

# COMMAND ----------

assert df_saved_transactions.count() == 48402

assert df_saved_transactions_rejected.count() == 1598

assert df_saved_transactions_duplicates.count() == 200

assert (
    df_saved_transactions
    .select("TransactionID")
    .distinct().count() == 48402
)

assert (
    df_saved_transactions
    .filter(
        F.col("DataQualityStatus") != "PASSED"
    ).count() == 0
)

assert (
    df_saved_transactions_rejected
    .filter(
        F.col("DataQualityStatus") != "REJECTED"
    ).count() == 0
)

saved_clean_gbp = (
    df_saved_transactions
    .agg(F.sum("AmountGBP"))
    .first()[0]
)

saved_rejected_gbp = (
    df_saved_transactions_rejected
    .agg(F.sum("AmountGBP"))
    .first()[0]
)

assert saved_clean_gbp == Decimal("104310074.04")

assert saved_rejected_gbp == Decimal("2548795.86")

assert (
    saved_clean_gbp +
    saved_rejected_gbp
    == Decimal("106858869.90")
)

print("TRANSACTION SILVER PERSISTENCE: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate completed transaction baseline

# COMMAND ----------

completed_transaction_baseline = (
    df_saved_transactions

    .filter(
        F.col("TransactionStatus") == "COMPLETED"
    )

    .agg(

        F.count("*")
        .alias("CompletedTransactions"),

        F.sum("AmountGBP")
        .alias("TotalTransactionVolumeGBP")
    )

    .first()
)

assert (
    completed_transaction_baseline
    ["CompletedTransactions"] == 43600
)

assert (
    completed_transaction_baseline
    ["TotalTransactionVolumeGBP"]
    == Decimal("93953543.43")
)

print("COMPLETED TRANSACTION BASELINE: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Verify Delta transaction history

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE HISTORY financeflow.silver.transactions;

# COMMAND ----------

# MAGIC %md
# MAGIC Remove all temporary views

# COMMAND ----------

temporary_views = [

    "tmp_transactions_standardised",

    "tmp_transactions_gbp",

    "tmp_transactions_clean",

    "tmp_transactions_rejected"
]

for view_name in temporary_views:

    spark.catalog.dropTempView(view_name)

print("Temporary transaction views removed.")

# COMMAND ----------

# MAGIC %md
# MAGIC