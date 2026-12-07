# Databricks notebook source
# MAGIC %md
# MAGIC Load project configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Load data quality utilities

# COMMAND ----------

# MAGIC %run ../00_Configuration/02_Data_Quality_Utilities

# COMMAND ----------

# MAGIC %md
# MAGIC Import required Libraries
# MAGIC

# COMMAND ----------

import random

from datetime import (
    date,
    datetime,
    timedelta,
    timezone
)

from decimal import Decimal

from pyspark.sql import functions as F

from pyspark.sql.types import *

from pyspark.sql.window import Window

random.seed(RANDOM_SEED)

spark.conf.set(
    "spark.sql.session.timeZone",
    "UTC"
)

print("Transaction generation libraries loaded.")

# COMMAND ----------

# MAGIC %md
# MAGIC Configure incremental transaction batch

# COMMAND ----------

INCREMENTAL_BATCH_ID = "FINANCEFLOW_INC_001"

INCREMENTAL_BATCH_DATE = date(2026, 12, 1)

INITIAL_LOAD_DATE = date(2026, 11, 30)

transaction_bronze_table = (
    f"{CATALOG_NAME}.bronze.transactions"
)

transaction_silver_table = (
    f"{CATALOG_NAME}.silver.transactions"
)

transaction_rejected_table = (
    f"{CATALOG_NAME}.silver.transactions_rejected"
)

account_silver_table = (
    f"{CATALOG_NAME}.silver.accounts"
)

transaction_incremental_path = (
    f"{SOURCE_PATH}/transactions/incremental"
)

transaction_batch_path = (
    f"{transaction_incremental_path}/"
    f"{INCREMENTAL_BATCH_ID}"
)

print("Batch ID:", INCREMENTAL_BATCH_ID)

print("Batch Date:", INCREMENTAL_BATCH_DATE)

print("Destination:", transaction_batch_path)

# COMMAND ----------

# MAGIC %md
# MAGIC Read existing Delta tables

# COMMAND ----------

df_existing_bronze_transactions = spark.table(
    transaction_bronze_table
)

df_existing_silver_transactions = spark.table(
    transaction_silver_table
)

df_existing_rejected_transactions = spark.table(
    transaction_rejected_table
)

df_existing_silver_accounts = spark.table(
    account_silver_table
)

print(
    "Bronze Transactions:",
    df_existing_bronze_transactions.count()
)

print(
    "Clean Silver Transactions:",
    df_existing_silver_transactions.count()
)

print(
    "Rejected Transactions:",
    df_existing_rejected_transactions.count()
)

print(
    "Clean Silver Accounts:",
    df_existing_silver_accounts.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect Bronze transaction schema

# COMMAND ----------

df_existing_bronze_transactions.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Extract orginal source schema

# COMMAND ----------

transaction_source_columns = [

    "TransactionID",
    "AccountID",
    "CustomerID",
    "TransactionTimestamp",
    "Payment",
    "Merchant",
    "Location",
    "Channel",
    "RiskIndicators",
    "DeviceMetadata",
    "IngestionTimestamp"

]

df_transaction_source_reference = (

    df_existing_bronze_transactions

    .select(*transaction_source_columns)

)

incremental_transaction_schema = (
    df_transaction_source_reference.schema
)

print(
    incremental_transaction_schema.simpleString()
)

print(
    "Source business columns:",
    len(transaction_source_columns)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect Transaction ID

# COMMAND ----------

display(

    df_transaction_source_reference.agg(

        F.count("*").alias("TotalRecords"),

        F.countDistinct(
            "TransactionID"
        ).alias("UniqueTransactions"),

        F.min(
            "TransactionID"
        ).alias("FirstTransactionID"),

        F.max(
            "TransactionID"
        ).alias("LastTransactionID")

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Prepare eligible banking accounts
# MAGIC
# MAGIC
# MAGIC Select active accounts

# COMMAND ----------

df_eligible_transaction_accounts = (

    df_existing_silver_accounts

    .filter(
        F.col("AccountStatus") == "ACTIVE"
    )

    .select(

        "AccountID",
        "CustomerID",
        "BranchID",
        "AccountType",
        "Currency",
        "OpeningDate"

    )

    .orderBy("AccountID")

)

display(df_eligible_transaction_accounts)

print(

    "Eligible active accounts:",

    df_eligible_transaction_accounts.count()

)

# COMMAND ----------

# MAGIC %md
# MAGIC Analyse eligible account

# COMMAND ----------

display(

    df_eligible_transaction_accounts

    .groupBy("Currency")

    .agg(

        F.count("*").alias("TotalAccounts"),

        F.countDistinct(
            "CustomerID"
        ).alias("UniqueCustomers")

    )

    .orderBy(F.desc("TotalAccounts"))

)

# COMMAND ----------

# MAGIC %md
# MAGIC Analyse Silver transaction status

# COMMAND ----------

display(

    df_existing_silver_transactions

    .groupBy("TransactionStatus")

    .count()

    .orderBy(F.desc("count"))

)

# COMMAND ----------



# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     TransactionStatus,
# MAGIC
# MAGIC     COUNT(*) AS TotalTransactions
# MAGIC
# MAGIC FROM financeflow.silver.transactions
# MAGIC
# MAGIC GROUP BY TransactionStatus
# MAGIC
# MAGIC ORDER BY TotalTransactions DESC;

# COMMAND ----------

display(

    spark.table(
        f"{CATALOG_NAME}.silver.exchange_rates"
    )

    .agg(

        F.min("RateDate").alias("EarliestRateDate"),

        F.max("RateDate").alias("LatestRateDate"),

        F.countDistinct(
            "RateDate"
        ).alias("TotalRateDays")

    )

)

# COMMAND ----------

assert df_existing_bronze_transactions.count() == 50200

assert df_existing_silver_transactions.count() == 48402

assert df_existing_rejected_transactions.count() == 1598

assert df_existing_silver_accounts.count() == 1467

assert len(transaction_source_columns) == 11

assert (

    df_transaction_source_reference

    .select("TransactionID")

    .distinct()

    .count() == 50000

)

assert df_eligible_transaction_accounts.count() > 0

assert (

    df_eligible_transaction_accounts

    .select("Currency")

    .distinct()

    .count() == 3

)

assert (

    df_existing_silver_transactions

    .filter(
        F.col("TransactionStatus") == "PENDING"
    )

    .count() >= 400

)

print("INCREMENTAL TRANSACTION PREPARATION: PASSED")

print("SOURCE SCHEMA EXTRACTION: PASSED")

print("TRANSACTION BASELINE VALIDATION: PASSED")

print("ELIGIBLE ACCOUNT VALIDATION: PASSED")

print("EXCHANGE RATE EXTENSION REQUIRED: 2026-12-01")

print(
    "Eligible active accounts:",
    df_eligible_transaction_accounts.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Generating 4000 new active transaction
# MAGIC
# MAGIC Define transaction generation attributes

# COMMAND ----------

transaction_types = [
    "Debit",
    "Credit"
]

transaction_statuses = [
    "Completed",
    "Pending",
    "Failed",
    "Reversed"
]

transaction_channels = [

    "Mobile Banking",
    "Online Banking",
    "ATM",
    "Branch",
    "POS"

]

channel_payment_methods = {

    "Mobile Banking": [
        "Bank Transfer",
        "Direct Debit"
    ],

    "Online Banking": [
        "Bank Transfer",
        "Direct Debit"
    ],

    "ATM": [
        "Cash Withdrawal"
    ],

    "Branch": [
        "Cash",
        "Bank Transfer"
    ],

    "POS": [
        "Debit Card",
        "Credit Card"
    ]

}

transaction_cities = [

    "London",
    "Glasgow",
    "Manchester",
    "Birmingham",
    "Edinburgh",
    "Liverpool",
    "Leeds",
    "Bristol",
    "Cardiff",
    "Newcastle",
    "Nottingham",
    "Belfast"

]

print("Transaction attributes configured.")

# COMMAND ----------

# MAGIC %md
# MAGIC Retrieve existing merchant references

# COMMAND ----------

df_existing_merchants = (

    df_transaction_source_reference

    .filter(
        F.col("Merchant.MerchantID").isNotNull()
    )

    .select(

        F.col("Merchant.MerchantID").alias(
            "MerchantID"
        ),

        F.col("Merchant.MerchantName").alias(
            "MerchantName"
        ),

        F.col("Merchant.Category").alias(
            "Category"
        )

    )

    .distinct()

    .orderBy("MerchantID")

)

display(df_existing_merchants)

merchant_records = df_existing_merchants.collect()

print(
    "Existing merchants:",
    len(merchant_records)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Create a reusable transaction generator
# MAGIC
# MAGIC Define transaction generation function

# COMMAND ----------

def generate_transaction(
    transaction_number,
    account,
    transaction_date,
    ingestion_delay_minutes
):

    transaction_id = (
        f"TXN{transaction_number:08d}"
    )

    transaction_timestamp = (

        datetime.combine(
            transaction_date,
            datetime.min.time()
        )

        + timedelta(
            seconds=random.randint(0, 86399)
        )

    )

    ingestion_timestamp = (

        transaction_timestamp

        + timedelta(
            minutes=ingestion_delay_minutes
        )

    )

    # Generate transaction amount

    if random.random() < 0.95:

        amount = Decimal(
            random.randint(100, 200000)
        ) / Decimal("100")

    else:

        amount = Decimal(
            random.randint(200001, 5000000)
        ) / Decimal("100")

    amount = amount.quantize(
        Decimal("0.01")
    )

    # Select transaction type

    transaction_type = random.choices(

        transaction_types,

        weights=[75, 25],

        k=1

    )[0]

    # Select transaction status

    status = random.choices(

        transaction_statuses,

        weights=[90, 5, 3, 2],

        k=1

    )[0]

    # Select banking channel

    channel = random.choices(

        transaction_channels,

        weights=[40, 25, 10, 5, 20],

        k=1

    )[0]

    payment_method = random.choice(
        channel_payment_methods[channel]
    )

    # Maintain logical payment direction

    if channel in ["ATM", "POS"]:

        transaction_type = "Debit"

    if payment_method == "Direct Debit":

        transaction_type = "Debit"

    # Nested Payment structure

    payment = {

        "Amount": amount,

        "Currency": account["Currency"],

        "TransactionType": transaction_type,

        "PaymentMethod": payment_method,

        "Status": status

    }

    # Nested Merchant structure

    merchant = None

    if channel == "POS":

        selected_merchant = random.choice(
            merchant_records
        )

        merchant = {

            "MerchantID":
                selected_merchant["MerchantID"],

            "MerchantName":
                selected_merchant["MerchantName"],

            "Category":
                selected_merchant["Category"]

        }

    # Nested Location structure

    location = {

        "City": random.choice(transaction_cities),

        "Country": "United Kingdom"

    }

    # Generate simulated risk indicators

    risk_indicators = []

    if amount > Decimal("10000"):

        risk_indicators.append("HighValue")

    if random.random() < 0.03:

        risk_indicators.append("NewDevice")

    if random.random() < 0.02:

        risk_indicators.append("UnusualLocation")

    if random.random() < 0.01:

        risk_indicators.append("RapidTransactions")

    if channel == "POS" and random.random() < 0.02:

        risk_indicators.append("UnusualMerchant")

    # Generate device metadata

    if channel == "Mobile Banking":

        device_metadata = {

            "OS": random.choice([
                "Android",
                "iOS"
            ]),

            "AppVersion": random.choice([
                "2.1.0",
                "2.2.0",
                "2.3.0"
            ])

        }

    elif channel == "Online Banking":

        device_metadata = {

            "OS": random.choice([
                "Windows",
                "macOS",
                "Linux"
            ]),

            "Browser": random.choice([
                "Chrome",
                "Edge",
                "Safari",
                "Firefox"
            ])

        }

    else:

        device_metadata = {

            "TerminalID": (
                f"TERM{random.randint(1, 500):04d}"
            )

        }

    return {

        "TransactionID": transaction_id,

        "AccountID": account["AccountID"],

        "CustomerID": account["CustomerID"],

        "TransactionTimestamp":
            transaction_timestamp,

        "Payment": payment,

        "Merchant": merchant,

        "Location": location,

        "Channel": channel,

        "RiskIndicators": risk_indicators,

        "DeviceMetadata": device_metadata,

        "IngestionTimestamp":
            ingestion_timestamp

    }


print("Reusable transaction generator created.")

# COMMAND ----------

# MAGIC %md
# MAGIC Testing reuseable function

# COMMAND ----------

eligible_account_records = (

    df_eligible_transaction_accounts

    .orderBy("AccountID")

    .collect()

)

print(
    "Eligible accounts loaded:",
    len(eligible_account_records)
)

print(eligible_account_records[0])

# COMMAND ----------

required_variables = [

    "eligible_account_records",
    "merchant_records",
    "incremental_transaction_schema",
    "generate_transaction",
    "INCREMENTAL_BATCH_DATE",
    "RANDOM_SEED"

]

for variable in required_variables:

    print(
        variable,
        "AVAILABLE" if variable in globals()
        else "MISSING"
    )

# COMMAND ----------

random.seed(RANDOM_SEED)

sample_transaction = generate_transaction(

    transaction_number=50001,

    account=eligible_account_records[0],

    transaction_date=INCREMENTAL_BATCH_DATE,

    ingestion_delay_minutes=15

)

df_sample_transaction = spark.createDataFrame(

    [sample_transaction],

    schema=incremental_transaction_schema

)

display(df_sample_transaction)

df_sample_transaction.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Generate new transactions

# COMMAND ----------

random.seed(RANDOM_SEED)

new_transaction_records = []

for transaction_number in range(50001, 54001):

    selected_account = random.choice(
        eligible_account_records
    )

    transaction_record = generate_transaction(

        transaction_number=transaction_number,

        account=selected_account,

        transaction_date=INCREMENTAL_BATCH_DATE,

        ingestion_delay_minutes=random.randint(
            1, 120
        )

    )

    new_transaction_records.append(
        transaction_record
    )

print(

    "New transaction records generated:",

    len(new_transaction_records)

)

# COMMAND ----------

# MAGIC %md
# MAGIC Create new transaction dataframe

# COMMAND ----------

df_new_transactions = spark.createDataFrame(

    new_transaction_records,

    schema=incremental_transaction_schema

)

display(df_new_transactions.limit(20))

df_new_transactions.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect flattened transaction

# COMMAND ----------

display(

    df_new_transactions.select(

        "TransactionID",

        "AccountID",

        "CustomerID",

        "TransactionTimestamp",

        F.col("Payment.Amount").alias(
            "Amount"
        ),

        F.col("Payment.Currency").alias(
            "Currency"
        ),

        F.col("Payment.TransactionType").alias(
            "TransactionType"
        ),

        F.col("Payment.Status").alias(
            "TransactionStatus"
        ),

        "Channel",

        "IngestionTimestamp"

    )

    .orderBy("TransactionID")

    .limit(20)

)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate new transaction records

# COMMAND ----------

display(

    df_new_transactions.agg(

        F.count("*").alias("TotalTransactions"),

        F.countDistinct(
            "TransactionID"
        ).alias("UniqueTransactions"),

        F.countDistinct(
            "AccountID"
        ).alias("UniqueAccounts"),

        F.min(
            "TransactionID"
        ).alias("FirstTransactionID"),

        F.max(
            "TransactionID"
        ).alias("LastTransactionID"),

        F.min(
            "Payment.Amount"
        ).alias("MinimumAmount"),

        F.max(
            "Payment.Amount"
        ).alias("MaximumAmount")

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Check transaction ID Conflict

# COMMAND ----------

df_existing_transaction_ids = (

    df_existing_bronze_transactions

    .select("TransactionID")

    .distinct()

)

df_new_transaction_conflicts = (

    df_new_transactions

    .join(

        df_existing_transaction_ids,

        on="TransactionID",

        how="inner"

    )

)

print(

    "Existing transaction ID conflicts:",

    df_new_transaction_conflicts.count()

)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate account, customer and currency relationship

# COMMAND ----------

df_new_transaction_reference_check = (

    df_new_transactions.alias("txn")

    .join(

        df_eligible_transaction_accounts.alias("acc"),

        F.col("txn.AccountID")
        == F.col("acc.AccountID"),

        how="left"

    )

    .select(

        F.col("txn.TransactionID").alias(
            "TransactionID"
        ),

        F.col("txn.AccountID").alias(
            "AccountID"
        ),

        F.col("acc.AccountID").alias(
            "MatchedAccountID"
        ),

        F.col("txn.CustomerID").alias(
            "TransactionCustomerID"
        ),

        F.col("acc.CustomerID").alias(
            "AccountCustomerID"
        ),

        F.col("txn.Payment.Currency").alias(
            "TransactionCurrency"
        ),

        F.col("acc.Currency").alias(
            "AccountCurrency"
        ),

        F.col("txn.TransactionTimestamp").alias(
            "TransactionTimestamp"
        ),

        F.col("acc.OpeningDate").alias(
            "AccountOpeningDate"
        )

    )

)

display(

    df_new_transaction_reference_check.agg(

        F.count("*").alias(
            "TotalTransactions"
        ),

        F.count_if(

            F.col("MatchedAccountID").isNull()

        ).alias("InvalidAccounts"),

        F.count_if(

            ~F.col("TransactionCustomerID")
            .eqNullSafe(
                F.col("AccountCustomerID")
            )

        ).alias("CustomerMismatches"),

        F.count_if(

            ~F.col("TransactionCurrency")
            .eqNullSafe(
                F.col("AccountCurrency")
            )

        ).alias("CurrencyMismatches"),

        F.count_if(

            F.to_date("TransactionTimestamp")
            < F.col("AccountOpeningDate")

        ).alias("BeforeAccountOpening")

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate transaction and ingestion timestamps

# COMMAND ----------

df_new_transaction_timing = (

    df_new_transactions

    .withColumn(

        "IngestionDelayMinutes",

        (

            F.col("IngestionTimestamp").cast("long")

            - F.col("TransactionTimestamp").cast("long")

        ) / 60

    )

)

display(

    df_new_transaction_timing.agg(

        F.min(
            "IngestionDelayMinutes"
        ).alias("MinimumDelay"),

        F.max(
            "IngestionDelayMinutes"
        ).alias("MaximumDelay"),

        F.round(

            F.avg("IngestionDelayMinutes"),

            2

        ).alias("AverageDelay")

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Transaction Status Distribution

# COMMAND ----------

display(

    df_new_transactions

    .groupBy(

        F.col("Payment.Status").alias(
            "TransactionStatus"
        )

    )

    .count()

    .orderBy(F.desc("count"))

)

# COMMAND ----------

# MAGIC %md
# MAGIC Analyse transaction amounts by currency

# COMMAND ----------

display(

    df_new_transactions

    .groupBy(

        F.col("Payment.Currency").alias(
            "Currency"
        )

    )

    .agg(

        F.count("*").alias(
            "TotalTransactions"
        ),

        F.sum("Payment.Amount").alias(
            "TotalNativeAmount"
        ),

        F.round(

            F.avg("Payment.Amount"),

            2

        ).alias("AverageNativeAmount")

    )

    .orderBy("Currency")

)

# COMMAND ----------

# MAGIC %md
# MAGIC Register temporary view

# COMMAND ----------

df_new_transactions.createOrReplaceTempView(

    "tmp_incremental_new_transactions"

)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     Payment.Currency AS Currency,
# MAGIC
# MAGIC     COUNT(*) AS TotalTransactions,
# MAGIC
# MAGIC     SUM(Payment.Amount) AS TotalNativeAmount,
# MAGIC
# MAGIC     ROUND(
# MAGIC         AVG(Payment.Amount), 2
# MAGIC     ) AS AverageNativeAmount
# MAGIC
# MAGIC FROM tmp_incremental_new_transactions
# MAGIC
# MAGIC GROUP BY Payment.Currency
# MAGIC
# MAGIC ORDER BY Currency;

# COMMAND ----------

# MAGIC %md
# MAGIC Automated final validation
# MAGIC
# MAGIC Enforce transaction generation checks

# COMMAND ----------

assert df_new_transactions.count() == 4000

assert (

    df_new_transactions

    .select("TransactionID")

    .distinct()

    .count() == 4000

)

assert df_new_transaction_conflicts.count() == 0

assert (

    df_new_transactions.schema

    == incremental_transaction_schema

)

assert (

    df_new_transactions

    .filter(

        F.col("Payment.Amount").isNull()

        | (F.col("Payment.Amount") <= 0)

    )

    .count() == 0

)

assert (

    df_new_transactions

    .filter(

        F.col("TransactionTimestamp").isNull()

        | F.col("IngestionTimestamp").isNull()

        | (

            F.col("IngestionTimestamp")

            <= F.col("TransactionTimestamp")

        )

        | (

            F.to_date("TransactionTimestamp")

            != F.lit(INCREMENTAL_BATCH_DATE)

        )

    )

    .count() == 0

)

assert (

    df_new_transaction_reference_check

    .filter(

        F.col("MatchedAccountID").isNull()

        | F.col("AccountOpeningDate").isNull()

        | ~F.col("TransactionCustomerID")
            .eqNullSafe(
                F.col("AccountCustomerID")
            )

        | ~F.col("TransactionCurrency")
            .eqNullSafe(
                F.col("AccountCurrency")
            )

        | (

            F.to_date("TransactionTimestamp")

            < F.col("AccountOpeningDate")

        )

    )

    .count() == 0

)

print("NEW TRANSACTION GENERATION: PASSED")

print("TOTAL NEW TRANSACTIONS: 4000")

print("TRANSACTION ID CONFLICTS: 0")

print("REFERENTIAL INTEGRITY: PASSED")

print("TIMESTAMP VALIDATION: PASSED")

print("NESTED SCHEMA COMPATIBILITY: PASSED")

# COMMAND ----------

# MAGIC %sql
# MAGIC Select 400 existing pending transactions

# COMMAND ----------

df_transactions_to_update = (

    df_existing_silver_transactions

    .filter(
        F.col("TransactionStatus") == "PENDING"
    )

    .select("TransactionID")

    .distinct()

    .orderBy("TransactionID")

    .limit(400)

)

display(df_transactions_to_update.limit(10))

print(
    "Transactions selected for update:",
    df_transactions_to_update.count()
)

# COMMAND ----------

transaction_update_window = (

    Window

    .partitionBy("TransactionID")

    .orderBy(
        F.col("IngestionTimestamp").desc_nulls_last(),
        F.col("_bronze_ingested_at").desc_nulls_last(),
        F.col("_source_file_path").asc()
    )

)

df_original_transactions_to_update = (

    df_existing_bronze_transactions

    .join(
        df_transactions_to_update,
        on="TransactionID",
        how="inner"
    )

    .withColumn(
        "_row_number",
        F.row_number().over(
            transaction_update_window
        )
    )

    .filter(F.col("_row_number") == 1)

    .select(*transaction_source_columns)

)

print(
    "Original nested records retrieved:",
    df_original_transactions_to_update.count()
)

display(
    df_original_transactions_to_update.limit(5)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Create transaction update plan

# COMMAND ----------

update_plan_window = Window.orderBy(
    "TransactionID"
)

df_transaction_update_plan = (

    df_original_transactions_to_update

    .withColumn(
        "UpdateNumber",
        F.row_number().over(update_plan_window)
    )

    .withColumn(
        "OriginalStatus",
        F.col("Payment.Status")
    )

    .withColumn(
        "NewStatus",

        F.when(
            F.col("UpdateNumber") <= 320,
            F.lit("Completed")
        )

        .otherwise(
            F.lit("Failed")
        )
    )

)

display(

    df_transaction_update_plan

    .groupBy(
        "OriginalStatus",
        "NewStatus"
    )

    .count()

)

# COMMAND ----------

df_updated_transactions = (

    df_transaction_update_plan

    .withColumn(

        "Payment",

        F.col("Payment").withField(

            "Status",

            F.col("NewStatus")

        )

    )

    .withColumn(

        "IngestionTimestamp",

        F.greatest(

            F.lit(
                "2026-12-01 12:00:00"
            ).cast("timestamp"),

            F.col("IngestionTimestamp")
            + F.expr("INTERVAL 1 SECOND")

        )

    )

    .select(*transaction_source_columns)

)

display(df_updated_transactions.limit(10))

df_updated_transactions.printSchema()

# COMMAND ----------

df_transaction_update_comparison = (

    df_original_transactions_to_update.alias("old")

    .join(

        df_updated_transactions.alias("new"),

        on="TransactionID",

        how="inner"

    )

    .select(

        "TransactionID",

        F.col("old.Payment.Status").alias(
            "OriginalStatus"
        ),

        F.col("new.Payment.Status").alias(
            "UpdatedStatus"
        ),

        F.col("old.Payment.Amount").alias(
            "OriginalAmount"
        ),

        F.col("new.Payment.Amount").alias(
            "UpdatedAmount"
        ),

        F.col("old.IngestionTimestamp").alias(
            "OriginalIngestionTimestamp"
        ),

        F.col("new.IngestionTimestamp").alias(
            "UpdatedIngestionTimestamp"
        ),

        F.col("old.TransactionTimestamp").alias(
            "OriginalTransactionTimestamp"
        ),

        F.col("new.TransactionTimestamp").alias(
            "UpdatedTransactionTimestamp"
        )

    )

)

display(
    df_transaction_update_comparison.limit(20)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate Status transition

# COMMAND ----------

display(

    df_transaction_update_comparison

    .groupBy(
        "OriginalStatus",
        "UpdatedStatus"
    )

    .agg(

        F.count("*").alias(
            "TotalTransactions"
        )

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Check that financial status remains unchanged

# COMMAND ----------

display(

    df_transaction_update_comparison.agg(

        F.count("*").alias(
            "TotalUpdates"
        ),

        F.count_if(

            ~F.col("OriginalAmount").eqNullSafe(
                F.col("UpdatedAmount")
            )

        ).alias("AmountChanges"),

        F.count_if(

            ~F.col(
                "OriginalTransactionTimestamp"
            ).eqNullSafe(

                F.col(
                    "UpdatedTransactionTimestamp"
                )

            )

        ).alias("TransactionTimestampChanges"),

        F.count_if(

            F.col("UpdatedIngestionTimestamp")
            <= F.col("OriginalIngestionTimestamp")

        ).alias("InvalidIngestionTimestamps")

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate all unchanged business attribute

# COMMAND ----------

unchanged_transaction_columns = [

    column

    for column in transaction_source_columns

    if column not in [
        "Payment",
        "IngestionTimestamp"
    ]

]

unchanged_conditions = [

    F.col(f"old.{column}").eqNullSafe(
        F.col(f"new.{column}")
    )

    for column in unchanged_transaction_columns

    if column != "DeviceMetadata"

]

# Compare map entries in a consistent order

unchanged_conditions.append(

    F.sort_array(

        F.map_entries(
            F.col("old.DeviceMetadata")
        )

    ).eqNullSafe(

        F.sort_array(

            F.map_entries(
                F.col("new.DeviceMetadata")
            )

        )

    )

)

# Validate unchanged Payment fields

for field in [

    "Amount",
    "Currency",
    "TransactionType",
    "PaymentMethod"

]:

    unchanged_conditions.append(

        F.col(f"old.Payment.{field}").eqNullSafe(

            F.col(f"new.Payment.{field}")

        )

    )

from functools import reduce

all_attributes_unchanged = reduce(

    lambda left, right: left & right,

    unchanged_conditions

)

df_unexpected_transaction_changes = (

    df_original_transactions_to_update.alias("old")

    .join(

        df_updated_transactions.alias("new"),

        on="TransactionID",

        how="inner"

    )

    .filter(~all_attributes_unchanged)

)

print(

    "Unexpected attribute changes:",

    df_unexpected_transaction_changes.count()

)

# COMMAND ----------

# MAGIC %md
# MAGIC Register Tempory view

# COMMAND ----------

df_transaction_update_comparison.createOrReplaceTempView(

    "tmp_transaction_status_updates"

)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     OriginalStatus,
# MAGIC
# MAGIC     UpdatedStatus,
# MAGIC
# MAGIC     COUNT(*) AS TotalTransactions,
# MAGIC
# MAGIC     SUM(OriginalAmount) AS OriginalNativeAmount,
# MAGIC
# MAGIC     SUM(UpdatedAmount) AS UpdatedNativeAmount
# MAGIC
# MAGIC FROM tmp_transaction_status_updates
# MAGIC
# MAGIC GROUP BY
# MAGIC     OriginalStatus,
# MAGIC     UpdatedStatus
# MAGIC
# MAGIC ORDER BY TotalTransactions DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Automated Validation

# COMMAND ----------

assert df_updated_transactions.count() == 400

assert (

    df_updated_transactions

    .select("TransactionID")

    .distinct()

    .count() == 400

)

assert (

    df_transaction_update_comparison

    .filter(

        (F.upper("OriginalStatus") == "PENDING")

        &

        (F.upper("UpdatedStatus") == "COMPLETED")

    )

    .count() == 320

)

assert (

    df_transaction_update_comparison

    .filter(

        (F.upper("OriginalStatus") == "PENDING")

        &

        (F.upper("UpdatedStatus") == "FAILED")

    )

    .count() == 80

)

assert df_unexpected_transaction_changes.count() == 0

assert (

    df_transaction_update_comparison

    .filter(

        F.col("UpdatedIngestionTimestamp").isNull()

        | F.col("OriginalIngestionTimestamp").isNull()

        | (

            F.col("UpdatedIngestionTimestamp")

            <= F.col("OriginalIngestionTimestamp")

        )

    )

    .count() == 0

)

assert (

    df_updated_transactions.schema.simpleString()

    == incremental_transaction_schema.simpleString()

)

print("TRANSACTION STATUS UPDATE GENERATION: PASSED")

print("TOTAL EXISTING TRANSACTION UPDATES: 400")

print("PENDING TO COMPLETED: 320")

print("PENDING TO FAILED: 80")

print("UNCHANGED BUSINESS ATTRIBUTES: PASSED")

print("CDC TIMESTAMP VALIDATION: PASSED")

print("NESTED SCHEMA COMPATIBILITY: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Generate 300 late-arriving transactions
# MAGIC
# MAGIC Configure late-arriving transaction dates

# COMMAND ----------

LATE_TRANSACTION_COUNT = 300

LATE_TRANSACTION_START_DATE = date(
    2026, 11, 1
)

LATE_TRANSACTION_END_DATE = date(
    2026, 11, 30
)

late_transaction_days = (

    LATE_TRANSACTION_END_DATE

    - LATE_TRANSACTION_START_DATE

).days

print("Late transaction count:", LATE_TRANSACTION_COUNT)

print("Earliest date:", LATE_TRANSACTION_START_DATE)

print("Latest date:", LATE_TRANSACTION_END_DATE)

print("Ingestion date:", INCREMENTAL_BATCH_DATE)

# COMMAND ----------

# MAGIC %md
# MAGIC Prepare historical accounts

# COMMAND ----------

late_eligible_account_records = [

    account

    for account in eligible_account_records

    if account["OpeningDate"] is not None

    and account["OpeningDate"]
        <= LATE_TRANSACTION_END_DATE

]

print(

    "Eligible historical accounts:",

    len(late_eligible_account_records)

)

assert len(late_eligible_account_records) > 0

# COMMAND ----------

# MAGIC %md
# MAGIC Generate late-arriving transactions
# MAGIC
# MAGIC Generate 300 historical transaction records

# COMMAND ----------

random.seed(RANDOM_SEED + 1)

late_transaction_records = []

for transaction_number in range(54001, 54301):

    selected_account = random.choice(
        late_eligible_account_records
    )

    # Prevent transactions before account opening

    earliest_valid_date = max(

        LATE_TRANSACTION_START_DATE,

        selected_account["OpeningDate"]

    )

    available_days = (

        LATE_TRANSACTION_END_DATE

        - earliest_valid_date

    ).days

    historical_transaction_date = (

        earliest_valid_date

        + timedelta(

            days=random.randint(
                0, available_days
            )

        )

    )

    # Reuse the original transaction generator

    transaction_record = generate_transaction(

        transaction_number=transaction_number,

        account=selected_account,

        transaction_date=historical_transaction_date,

        ingestion_delay_minutes=1

    )

    # Override the ingestion timestamp

    transaction_record["IngestionTimestamp"] = (

        datetime.combine(

            INCREMENTAL_BATCH_DATE,

            datetime.min.time()

        )

        + timedelta(

            seconds=random.randint(0, 86399)

        )

    )

    late_transaction_records.append(
        transaction_record
    )

print(

    "Late-arriving transactions generated:",

    len(late_transaction_records)

)

# COMMAND ----------

# MAGIC %md
# MAGIC Create late arriving Data frame

# COMMAND ----------

df_late_transactions = spark.createDataFrame(

    late_transaction_records,

    schema=incremental_transaction_schema

)

display(df_late_transactions.limit(10))

df_late_transactions.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Calculate Ingestion delay

# COMMAND ----------

df_late_transaction_analysis = (

    df_late_transactions

    .withColumn(

        "TransactionDate",

        F.to_date("TransactionTimestamp")

    )

    .withColumn(

        "IngestionDate",

        F.to_date("IngestionTimestamp")

    )

    .withColumn(

        "DelayDays",

        F.datediff(

            F.col("IngestionDate"),

            F.col("TransactionDate")

        )

    )

    .withColumn(

        "DelayHours",

        F.round(

            (

                F.col("IngestionTimestamp").cast("long")

                - F.col("TransactionTimestamp").cast("long")

            ) / 3600,

            2

        )

    )

)

display(

    df_late_transaction_analysis

    .select(

        "TransactionID",
        "AccountID",
        "TransactionTimestamp",
        "IngestionTimestamp",
        "DelayDays",
        "DelayHours"

    )

    .orderBy(F.desc("DelayDays"))

    .limit(20)

)

# COMMAND ----------

# MAGIC %md
# MAGIC Summarize transaction delay

# COMMAND ----------

display(

    df_late_transaction_analysis.agg(

        F.count("*").alias(
            "TotalLateTransactions"
        ),

        F.min("TransactionDate").alias(
            "EarliestTransactionDate"
        ),

        F.max("TransactionDate").alias(
            "LatestTransactionDate"
        ),

        F.min("IngestionDate").alias(
            "EarliestIngestionDate"
        ),

        F.max("IngestionDate").alias(
            "LatestIngestionDate"
        ),

        F.min("DelayDays").alias(
            "MinimumDelayDays"
        ),

        F.max("DelayDays").alias(
            "MaximumDelayDays"
        ),

        F.round(

            F.avg("DelayDays"), 2

        ).alias("AverageDelayDays")

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Categorise Ingestion delay

# COMMAND ----------

df_late_transaction_analysis = (

    df_late_transaction_analysis

    .withColumn(

        "DelayCategory",

        F.when(

            F.col("DelayDays").between(1, 3),

            "01 - 1 to 3 Days"

        )

        .when(

            F.col("DelayDays").between(4, 7),

            "02 - 4 to 7 Days"

        )

        .when(

            F.col("DelayDays").between(8, 14),

            "03 - 8 to 14 Days"

        )

        .otherwise(

            "04 - 15 to 30 Days"

        )

    )

)

display(

    df_late_transaction_analysis

    .groupBy("DelayCategory")

    .count()

    .orderBy("DelayCategory")

)

# COMMAND ----------

# MAGIC %md
# MAGIC Register tempory view

# COMMAND ----------

df_late_transaction_analysis.createOrReplaceTempView(

    "tmp_late_arriving_transactions"

)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     DelayCategory,
# MAGIC
# MAGIC     COUNT(*) AS TotalTransactions,
# MAGIC
# MAGIC     ROUND(AVG(DelayHours), 2) AS AverageDelayHours,
# MAGIC
# MAGIC     MIN(DelayDays) AS MinimumDelayDays,
# MAGIC
# MAGIC     MAX(DelayDays) AS MaximumDelayDays
# MAGIC
# MAGIC FROM tmp_late_arriving_transactions
# MAGIC
# MAGIC GROUP BY DelayCategory
# MAGIC
# MAGIC ORDER BY DelayCategory;

# COMMAND ----------

# MAGIC %md
# MAGIC Check historical exchange rate

# COMMAND ----------

df_historical_exchange_rates = (

    spark.table(
        f"{CATALOG_NAME}.silver.exchange_rates"
    )

    .select(

        "RateDate",
        "Currency",
        "RateToGBP"

    )

)

df_late_transactions_fx = (

    df_late_transactions

    .withColumn(

        "TransactionDate",

        F.to_date("TransactionTimestamp")

    )

    .withColumn(

        "Currency",

        F.col("Payment.Currency")

    )

    .alias("txn")

    .join(

        df_historical_exchange_rates.alias("fx"),

        (

            F.col("txn.TransactionDate")

            == F.col("fx.RateDate")

        )

        &

        (

            F.col("txn.Currency")

            == F.col("fx.Currency")

        ),

        how="left"

    )

    .select(

        "txn.*",

        F.col("fx.RateToGBP").alias(
            "RateToGBP"
        )

    )

    .withColumn(

        "AmountGBP",

        F.round(

            F.col("Payment.Amount")

            * F.col("RateToGBP"),

            2

        ).cast("decimal(18,2)")

    )

)

display(

    df_late_transactions_fx.select(

        "TransactionID",
        "TransactionDate",
        "Currency",

        F.col("Payment.Amount").alias(
            "NativeAmount"
        ),

        "RateToGBP",
        "AmountGBP"

    ).limit(20)

)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate exchange rate

# COMMAND ----------

display(

    df_late_transactions_fx.agg(

        F.count("*").alias(
            "TotalTransactions"
        ),

        F.count_if(

            F.col("RateToGBP").isNotNull()

        ).alias("MatchedExchangeRates"),

        F.count_if(

            F.col("RateToGBP").isNull()

        ).alias("MissingExchangeRates")

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Analyse historical financial impact

# COMMAND ----------

display(

    df_late_transactions_fx

    .groupBy(

        F.date_format(

            "TransactionDate",

            "yyyy-MM"

        ).alias("ReportingMonth"),

        F.col("Payment.Status").alias(
            "TransactionStatus"
        )

    )

    .agg(

        F.count("*").alias(
            "TotalTransactions"
        ),

        F.sum("AmountGBP").alias(
            "TotalAmountGBP"
        )

    )

    .orderBy(

        "ReportingMonth",

        "TransactionStatus"

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Check transaction ID Conflicts

# COMMAND ----------

df_late_transaction_conflicts = (

    df_late_transactions

    .join(

        df_existing_transaction_ids,

        on="TransactionID",

        how="inner"

    )

)

df_late_new_transaction_overlap = (

    df_late_transactions

    .join(

        df_new_transactions.select(
            "TransactionID"
        ),

        on="TransactionID",

        how="inner"

    )

)

print(

    "Existing transaction conflicts:",

    df_late_transaction_conflicts.count()

)

print(

    "New transaction overlaps:",

    df_late_new_transaction_overlap.count()

)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate historical account references

# COMMAND ----------

df_late_account_reference_check = (

    df_late_transactions.alias("txn")

    .join(

        df_eligible_transaction_accounts.alias("acc"),

        F.col("txn.AccountID")

        == F.col("acc.AccountID"),

        how="left"

    )

    .filter(

        F.col("acc.AccountID").isNull()

        | F.col("acc.OpeningDate").isNull()

        | (

            F.to_date(
                F.col("txn.TransactionTimestamp")
            )

            < F.col("acc.OpeningDate")

        )

        | ~F.col("txn.CustomerID").eqNullSafe(

            F.col("acc.CustomerID")

        )

        | ~F.col("txn.Payment.Currency").eqNullSafe(

            F.col("acc.Currency")

        )

    )

)

print(

    "Invalid historical account references:",

    df_late_account_reference_check.count()

)

# COMMAND ----------

# MAGIC %md
# MAGIC Automated final validation

# COMMAND ----------

assert df_late_transactions.count() == 300

assert (

    df_late_transactions

    .select("TransactionID")

    .distinct()

    .count() == 300

)

assert df_late_transaction_conflicts.count() == 0

assert df_late_new_transaction_overlap.count() == 0

assert df_late_account_reference_check.count() == 0

assert (

    df_late_transaction_analysis

    .filter(

        F.col("TransactionDate").isNull()

        | F.col("IngestionDate").isNull()

        | ~F.col("TransactionDate").between(

            LATE_TRANSACTION_START_DATE,

            LATE_TRANSACTION_END_DATE

        )

        | (

            F.col("IngestionDate")

            != F.lit(INCREMENTAL_BATCH_DATE)

        )

        | (

            F.col("IngestionTimestamp")

            <= F.col("TransactionTimestamp")

        )

        | (F.col("DelayDays") < 1)

        | (F.col("DelayDays") > 30)

    )

    .count() == 0

)

assert (

    df_late_transactions

    .filter(

        F.col("Payment.Amount").isNull()

        | (F.col("Payment.Amount") <= 0)

    )

    .count() == 0

)

assert df_late_transactions_fx.count() == 300

assert (

    df_late_transactions_fx

    .filter(

        F.col("RateToGBP").isNull()

        | (F.col("RateToGBP") <= 0)

    )

    .count() == 0

)

assert (

    df_late_transactions.schema

    == incremental_transaction_schema

)

print("LATE-ARRIVING TRANSACTION GENERATION: PASSED")

print("TOTAL LATE-ARRIVING TRANSACTIONS: 300")

print("TRANSACTION ID CONFLICTS: 0")

print("HISTORICAL DATE VALIDATION: PASSED")

print("HISTORICAL ACCOUNT VALIDATION: PASSED")

print("EXCHANGE RATE COVERAGE: PASSED")

print("NESTED SCHEMA COMPATIBILITY: PASSED")

# COMMAND ----------

df_duplicate_new_transactions = (

    df_new_transactions

    .orderBy("TransactionID")

    .limit(50)

)

df_duplicate_updated_transactions = (

    df_updated_transactions

    .orderBy("TransactionID")

    .limit(30)

)

df_duplicate_late_transactions = (

    df_late_transactions

    .orderBy("TransactionID")

    .limit(20)

)

print(
    "New transaction duplicates:",
    df_duplicate_new_transactions.count()
)

print(
    "Status update duplicates:",
    df_duplicate_updated_transactions.count()
)

print(
    "Late transaction duplicates:",
    df_duplicate_late_transactions.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Combine duplicate records

# COMMAND ----------

df_duplicate_transactions = (

    df_duplicate_new_transactions

    .unionByName(
        df_duplicate_updated_transactions
    )

    .unionByName(
        df_duplicate_late_transactions
    )

)

print(

    "Total duplicate transactions:",

    df_duplicate_transactions.count()

)

display(df_duplicate_transactions.limit(10))

# COMMAND ----------

def canonicalise_transaction(df):

    return (

        df.select(*transaction_source_columns)

        .withColumn(

            "DeviceMetadata",

            F.sort_array(

                F.map_entries(
                    F.col("DeviceMetadata")
                )

            )

        )

    )


print("Canonical transaction function created.")

# COMMAND ----------

df_valid_transaction_events = (

    df_new_transactions

    .unionByName(
        df_updated_transactions
    )

    .unionByName(
        df_late_transactions
    )

)

print(

    "Original transaction events:",

    df_valid_transaction_events.count()

)

# COMMAND ----------

# MAGIC %md
# MAGIC Verify that every duplicate matches an original record

# COMMAND ----------

df_unmatched_duplicate_transactions = (

    canonicalise_transaction(
        df_duplicate_transactions
    )

    .exceptAll(

        canonicalise_transaction(
            df_valid_transaction_events
        )

    )

)

print(

    "Unmatched duplicate records:",

    df_unmatched_duplicate_transactions.count()

)

# COMMAND ----------

df_transaction_duplicate_test = (

    df_valid_transaction_events

    .unionByName(
        df_duplicate_transactions
    )

)

display(

    df_transaction_duplicate_test.agg(

        F.count("*").alias(
            "TotalIncomingRecords"
        ),

        F.countDistinct(
            "TransactionID"
        ).alias("UniqueTransactionIDs")

    )

)

# COMMAND ----------

df_detected_transaction_duplicates = (

    df_transaction_duplicate_test

    .groupBy("TransactionID")

    .count()

    .filter(F.col("count") > 1)

    .orderBy("TransactionID")

)

display(df_detected_transaction_duplicates)

print(

    "Transaction IDs with duplicates:",

    df_detected_transaction_duplicates.count()

)

# COMMAND ----------

df_exact_transaction_duplicate_groups = (

    canonicalise_transaction(
        df_transaction_duplicate_test
    )

    .groupBy(*transaction_source_columns)

    .count()

    .filter(F.col("count") > 1)

)

display(

    df_exact_transaction_duplicate_groups

    .select(

        "TransactionID",

        "TransactionTimestamp",

        "IngestionTimestamp",

        "count"

    )

    .orderBy("TransactionID")

)

print(

    "Exact duplicate groups:",

    df_exact_transaction_duplicate_groups.count()

)

# COMMAND ----------

# MAGIC %md
# MAGIC Register Temporary view

# COMMAND ----------

df_transaction_duplicate_test.createOrReplaceTempView(

    "tmp_incremental_transaction_duplicate_test"

)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     TransactionID,
# MAGIC
# MAGIC     COUNT(*) AS RecordCount
# MAGIC
# MAGIC FROM tmp_incremental_transaction_duplicate_test
# MAGIC
# MAGIC GROUP BY TransactionID
# MAGIC
# MAGIC HAVING COUNT(*) > 1
# MAGIC
# MAGIC ORDER BY TransactionID;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     COUNT(*) AS TotalIncomingRecords,
# MAGIC
# MAGIC     COUNT(DISTINCT TransactionID)
# MAGIC         AS UniqueTransactionIDs,
# MAGIC
# MAGIC     COUNT(*) - COUNT(DISTINCT TransactionID)
# MAGIC         AS ExcessRecords
# MAGIC
# MAGIC FROM tmp_incremental_transaction_duplicate_test;

# COMMAND ----------

# MAGIC %md
# MAGIC Enforce duplicate generation checks

# COMMAND ----------

assert df_duplicate_new_transactions.count() == 50

assert df_duplicate_updated_transactions.count() == 30

assert df_duplicate_late_transactions.count() == 20

assert df_duplicate_transactions.count() == 100

assert df_unmatched_duplicate_transactions.count() == 0

assert df_valid_transaction_events.count() == 4700

assert df_transaction_duplicate_test.count() == 4800

assert (

    df_transaction_duplicate_test

    .select("TransactionID")

    .distinct()

    .count() == 4700

)

assert df_detected_transaction_duplicates.count() == 100

assert df_exact_transaction_duplicate_groups.count() == 100

assert (

    df_exact_transaction_duplicate_groups

    .filter(F.col("count") != 2)

    .count() == 0

)

assert (

    df_duplicate_transactions.schema.simpleString()

    == incremental_transaction_schema.simpleString()

)

print("EXACT DUPLICATE GENERATION: PASSED")

print("TOTAL DUPLICATE TRANSACTIONS: 100")

print("EXACT RECORD MATCHING: PASSED")

print("DUPLICATE DETECTION: PASSED")

print("TOTAL INCOMING RECORDS: 4800")

print("UNIQUE TRANSACTION IDS: 4700")

print("NESTED SCHEMA COMPATIBILITY: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Select Base transaction

# COMMAND ----------

invalid_transaction_window = Window.orderBy(
    "TransactionID"
)

df_invalid_transaction_base = (

    df_new_transactions

    .orderBy("TransactionID")

    .limit(100)

    .withColumn(

        "InvalidRecordNumber",

        F.row_number().over(
            invalid_transaction_window
        )

    )

    .withColumn(

        "TransactionID",

        F.format_string(

            "TXN%08d",

            F.col("InvalidRecordNumber") + 54300

        )

    )

)

print(

    "Invalid transaction templates:",

    df_invalid_transaction_base.count()

)

# COMMAND ----------

# MAGIC %md
# MAGIC Assign data quality error categories

# COMMAND ----------

df_invalid_transaction_plan = (

    df_invalid_transaction_base

    .withColumn(

        "ErrorCategory",

        F.when(

            F.col("InvalidRecordNumber") <= 20,

            "NEGATIVE_AMOUNT"

        )

        .when(

            F.col("InvalidRecordNumber") <= 40,

            "ZERO_AMOUNT"

        )

        .when(

            F.col("InvalidRecordNumber") <= 60,

            "MISSING_ACCOUNT_ID"

        )

        .when(

            F.col("InvalidRecordNumber") <= 80,

            "ACCOUNT_NOT_FOUND"

        )

        .when(

            F.col("InvalidRecordNumber") <= 90,

            "INVALID_CURRENCY"

        )

        .otherwise(

            "MISSING_TRANSACTION_TIMESTAMP"

        )

    )

)

display(

    df_invalid_transaction_plan

    .groupBy("ErrorCategory")

    .count()

    .orderBy(F.desc("count"))

)

# COMMAND ----------

# MAGIC %md
# MAGIC Introduce data quality errors

# COMMAND ----------

df_invalid_transactions_with_errors = (

    df_invalid_transaction_plan

    .withColumn(

        "Payment",

        F.col("Payment").withField(

            "Amount",

            F.when(

                F.col("ErrorCategory") == "NEGATIVE_AMOUNT",

                -F.abs(F.col("Payment.Amount"))

            )

            .when(

                F.col("ErrorCategory") == "ZERO_AMOUNT",

                F.lit(0).cast("decimal(18,2)")

            )

            .otherwise(

                F.col("Payment.Amount")

            )

            .cast("decimal(18,2)")

        )

    )

)

print("Invalid transaction amounts introduced.")

# COMMAND ----------

df_invalid_transactions_with_errors = (

    df_invalid_transactions_with_errors

    .withColumn(

        "AccountID",

        F.when(

            F.col("ErrorCategory") == "MISSING_ACCOUNT_ID",

            F.lit(None).cast("string")

        )

        .when(

            F.col("ErrorCategory") == "ACCOUNT_NOT_FOUND",

            F.lit("ACC999999")

        )

        .otherwise(

            F.col("AccountID")

        )

    )

)

print("Invalid account references introduced.")

# COMMAND ----------

df_invalid_transactions_with_errors = (

    df_invalid_transactions_with_errors

    .withColumn(

        "Payment",

        F.col("Payment").withField(

            "Currency",

            F.when(

                F.col("ErrorCategory") == "INVALID_CURRENCY",

                F.lit("XYZ")

            )

            .otherwise(

                F.col("Payment.Currency")

            )

        )

    )

)

print("Invalid currencies introduced.")

# COMMAND ----------

df_invalid_transactions_with_errors = (

    df_invalid_transactions_with_errors

    .withColumn(

        "TransactionTimestamp",

        F.when(

            F.col("ErrorCategory")

            == "MISSING_TRANSACTION_TIMESTAMP",

            F.lit(None).cast("timestamp")

        )

        .otherwise(

            F.col("TransactionTimestamp")

        )

    )

)

print("Missing transaction timestamps introduced.")

# COMMAND ----------

display(

    df_invalid_transactions_with_errors

    .select(

        "TransactionID",

        "ErrorCategory",

        "AccountID",

        "CustomerID",

        F.col("Payment.Amount").alias("Amount"),

        F.col("Payment.Currency").alias("Currency"),

        "TransactionTimestamp"

    )

    .orderBy("TransactionID")

)

# COMMAND ----------

# MAGIC %md
# MAGIC Prepare flattened records for validation

# COMMAND ----------

df_invalid_transaction_validation = (

    df_invalid_transactions_with_errors

    .withColumn(

        "Amount",

        F.col("Payment.Amount")

    )

    .withColumn(

        "Currency",

        F.upper(
            F.trim(F.col("Payment.Currency"))
        )

    )

    .join(

        df_existing_silver_accounts

        .select(

            F.col("AccountID").alias(
                "MatchedAccountID"
            )

        ),

        F.col("AccountID") == F.col("MatchedAccountID"),

        how="left"

    )

)

display(

    df_invalid_transaction_validation

    .select(

        "TransactionID",

        "ErrorCategory",

        "AccountID",

        "MatchedAccountID",

        "Amount",

        "Currency",

        "TransactionTimestamp"

    )

    .limit(20)

)

# COMMAND ----------

incremental_transaction_quality_rules = {

    "INVALID_TRANSACTION_AMOUNT": (

        F.col("Amount").isNull()

        | (F.col("Amount") <= 0)

    ),

    "MISSING_ACCOUNT_ID": (

        is_missing("AccountID")

    ),

    "ACCOUNT_NOT_FOUND": (

        ~is_missing("AccountID")

        & F.col("MatchedAccountID").isNull()

    ),

    "INVALID_CURRENCY": (

        is_missing("Currency")

        | ~F.col("Currency").isin(
            "GBP", "USD", "EUR"
        )

    ),

    "INVALID_TRANSACTION_TIMESTAMP": (

        F.col("TransactionTimestamp").isNull()

    )

}

print(

    "Transaction quality rules configured:",

    len(incremental_transaction_quality_rules)

)

# COMMAND ----------

df_invalid_transactions_quality_checked = (

    apply_quality_rules(

        df_invalid_transaction_validation,

        incremental_transaction_quality_rules

    )

)

(

    df_invalid_transactions_passed,

    df_invalid_transactions_rejected

) = split_quality_records(

    df_invalid_transactions_quality_checked

)

print(

    "Passed records:",

    df_invalid_transactions_passed.count()

)

print(

    "Rejected records:",

    df_invalid_transactions_rejected.count()

)

# COMMAND ----------

display(

    df_invalid_transactions_rejected

    .withColumn(

        "RejectionReason",

        F.explode("RejectionReasons")

    )

    .groupBy("RejectionReason")

    .count()

    .orderBy(F.desc("count"))

)

# COMMAND ----------

invalid_transaction_quality_summary = (

    reconcile_quality(

        "Incremental Invalid Transactions",

        df_invalid_transaction_validation,

        df_invalid_transactions_passed,

        df_invalid_transactions_rejected

    )

)

display(

    spark.createDataFrame(

        [invalid_transaction_quality_summary]

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Create Temp view

# COMMAND ----------

df_invalid_transactions_quality_checked.createOrReplaceTempView(

    "tmp_incremental_invalid_transactions"

)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     DataQualityStatus,
# MAGIC
# MAGIC     COUNT(*) AS TotalRecords
# MAGIC
# MAGIC FROM tmp_incremental_invalid_transactions
# MAGIC
# MAGIC GROUP BY DataQualityStatus;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     RejectionReason,
# MAGIC
# MAGIC     COUNT(*) AS TotalRecords
# MAGIC
# MAGIC FROM tmp_incremental_invalid_transactions
# MAGIC
# MAGIC LATERAL VIEW EXPLODE(RejectionReasons)
# MAGIC     reasons AS RejectionReason
# MAGIC
# MAGIC GROUP BY RejectionReason
# MAGIC
# MAGIC ORDER BY TotalRecords DESC;

# COMMAND ----------

df_invalid_transactions = (

    df_invalid_transactions_with_errors

    .select(*transaction_source_columns)

)

df_invalid_transactions.printSchema()

print(

    "Invalid source records:",

    df_invalid_transactions.count()

)

print(

    "Source business columns:",

    len(df_invalid_transactions.columns)

)

# COMMAND ----------

df_invalid_transaction_conflicts = (

    df_invalid_transactions

    .join(

        df_existing_transaction_ids,

        on="TransactionID",

        how="inner"

    )

)

df_invalid_incremental_overlap = (

    df_invalid_transactions

    .join(

        df_valid_transaction_events.select(
            "TransactionID"
        ),

        on="TransactionID",

        how="inner"

    )

)

print(

    "Existing transaction conflicts:",

    df_invalid_transaction_conflicts.count()

)

print(

    "Incremental transaction overlaps:",

    df_invalid_incremental_overlap.count()

)

# COMMAND ----------

assert df_invalid_transactions.count() == 100

assert (

    df_invalid_transactions

    .select("TransactionID")

    .distinct()

    .count() == 100

)

assert df_invalid_transactions_passed.count() == 0

assert df_invalid_transactions_rejected.count() == 100

assert df_invalid_transaction_conflicts.count() == 0

assert df_invalid_incremental_overlap.count() == 0

assert (

    df_invalid_transactions.schema.simpleString()

    == incremental_transaction_schema.simpleString()

)

assert (

    invalid_transaction_quality_summary[
        "ReconciliationStatus"
    ] == "PASSED"

)

expected_rejection_counts = {

    "INVALID_TRANSACTION_AMOUNT": 40,

    "MISSING_ACCOUNT_ID": 20,

    "ACCOUNT_NOT_FOUND": 20,

    "INVALID_CURRENCY": 10,

    "INVALID_TRANSACTION_TIMESTAMP": 10

}

actual_rejection_counts = {

    row["RejectionReason"]: row["count"]

    for row in (

        df_invalid_transactions_rejected

        .withColumn(

            "RejectionReason",

            F.explode("RejectionReasons")

        )

        .groupBy("RejectionReason")

        .count()

        .collect()

    )

}

assert actual_rejection_counts == expected_rejection_counts

print("INVALID TRANSACTION GENERATION: PASSED")

print("TOTAL INVALID TRANSACTIONS: 100")

print("QUALITY RULE VALIDATION: PASSED")

print("REJECTION REASON VALIDATION: PASSED")

print("TRANSACTION ID CONFLICTS: 0")

print("QUALITY RECONCILIATION: PASSED")

print("NESTED SCHEMA COMPATIBILITY: PASSED")

# COMMAND ----------

assert df_invalid_transactions.count() == 100

assert (

    df_invalid_transactions

    .select("TransactionID")

    .distinct()

    .count() == 100

)

assert df_invalid_transactions_passed.count() == 0

assert df_invalid_transactions_rejected.count() == 100

assert df_invalid_transaction_conflicts.count() == 0

assert df_invalid_incremental_overlap.count() == 0

assert (

    df_invalid_transactions.schema.simpleString()

    == incremental_transaction_schema.simpleString()

)

assert (

    invalid_transaction_quality_summary[
        "ReconciliationStatus"
    ] == "PASSED"

)

expected_rejection_counts = {

    "INVALID_TRANSACTION_AMOUNT": 40,

    "MISSING_ACCOUNT_ID": 20,

    "ACCOUNT_NOT_FOUND": 20,

    "INVALID_CURRENCY": 10,

    "INVALID_TRANSACTION_TIMESTAMP": 10

}

actual_rejection_counts = {

    row["RejectionReason"]: row["count"]

    for row in (

        df_invalid_transactions_rejected

        .withColumn(

            "RejectionReason",

            F.explode("RejectionReasons")

        )

        .groupBy("RejectionReason")

        .count()

        .collect()

    )

}

assert actual_rejection_counts == expected_rejection_counts

print("INVALID TRANSACTION GENERATION: PASSED")

print("TOTAL INVALID TRANSACTIONS: 100")

print("QUALITY RULE VALIDATION: PASSED")

print("REJECTION REASON VALIDATION: PASSED")

print("TRANSACTION ID CONFLICTS: 0")

print("QUALITY RECONCILIATION: PASSED")

print("NESTED SCHEMA COMPATIBILITY: PASSED")

# COMMAND ----------

df_stale_transaction_candidates = (

    df_existing_silver_transactions

    .filter(
        F.col("TransactionStatus") == "COMPLETED"
    )

    .select("TransactionID")

    .distinct()

    .join(

        df_transactions_to_update,

        on="TransactionID",

        how="left_anti"

    )

)

print(

    "Potential stale transaction candidates:",

    df_stale_transaction_candidates.count()

)

# COMMAND ----------

df_stale_transaction_source = (

    df_existing_bronze_transactions

    .join(

        df_stale_transaction_candidates,

        on="TransactionID",

        how="inner"

    )

    .withColumn(

        "_row_number",

        F.row_number().over(
            transaction_update_window
        )

    )

    .filter(F.col("_row_number") == 1)

    .filter(

        F.upper(F.col("Payment.Status"))
        == "COMPLETED"

    )

    .filter(

        F.col("IngestionTimestamp")

        >= F.col("TransactionTimestamp")
        + F.expr("INTERVAL 1 MINUTE")

    )

    .select(*transaction_source_columns)

    .orderBy("TransactionID")

    .limit(100)

)

print(

    "Original transactions selected:",

    df_stale_transaction_source.count()

)

display(df_stale_transaction_source.limit(5))

# COMMAND ----------

df_stale_transaction_updates = (

    df_stale_transaction_source

    .withColumn(

        "Payment",

        F.col("Payment").withField(

            "Status",

            F.lit("Pending")

        )

    )

    .withColumn(

        "IngestionTimestamp",

        F.col("IngestionTimestamp")

        - F.expr("INTERVAL 30 SECONDS")

    )

    .select(*transaction_source_columns)

)

print(

    "Stale transaction updates generated:",

    df_stale_transaction_updates.count()

)

display(df_stale_transaction_updates.limit(10))

# COMMAND ----------

df_stale_transaction_comparison = (

    df_stale_transaction_source.alias("old")

    .join(

        df_stale_transaction_updates.alias("new"),

        on="TransactionID",

        how="inner"

    )

    .select(

        "TransactionID",

        F.col("old.Payment.Status").alias(
            "CurrentStatus"
        ),

        F.col("new.Payment.Status").alias(
            "IncomingStatus"
        ),

        F.col("old.Payment.Amount").alias(
            "CurrentAmount"
        ),

        F.col("new.Payment.Amount").alias(
            "IncomingAmount"
        ),

        F.col("old.TransactionTimestamp").alias(
            "TransactionTimestamp"
        ),

        F.col("old.IngestionTimestamp").alias(
            "CurrentSourceTimestamp"
        ),

        F.col("new.IngestionTimestamp").alias(
            "IncomingSourceTimestamp"
        )

    )

)

display(df_stale_transaction_comparison.limit(20))

# COMMAND ----------

df_stale_transaction_comparison = (

    df_stale_transaction_comparison

    .withColumn(

        "TimestampDifferenceSeconds",

        F.col("CurrentSourceTimestamp").cast("long")

        - F.col("IncomingSourceTimestamp").cast("long")

    )

)

display(

    df_stale_transaction_comparison.agg(

        F.count("*").alias("TotalRecords"),

        F.min(
            "TimestampDifferenceSeconds"
        ).alias("MinimumDifference"),

        F.max(
            "TimestampDifferenceSeconds"
        ).alias("MaximumDifference"),

        F.avg(
            "TimestampDifferenceSeconds"
        ).alias("AverageDifference")

    )

)

# COMMAND ----------

df_stale_transaction_decisions = (

    df_stale_transaction_comparison

    .withColumn(

        "CDCAction",

        F.when(

            F.col("IncomingSourceTimestamp")

            > F.col("CurrentSourceTimestamp"),

            "UPDATE"

        )

        .when(

            F.col("IncomingSourceTimestamp")

            < F.col("CurrentSourceTimestamp"),

            "IGNORE_STALE"

        )

        .otherwise(

            "REVIEW_SAME_TIMESTAMP"

        )

    )

)

display(

    df_stale_transaction_decisions

    .select(

        "TransactionID",

        "CurrentStatus",

        "IncomingStatus",

        "CurrentSourceTimestamp",

        "IncomingSourceTimestamp",

        "CDCAction"

    )

    .limit(20)

)

# COMMAND ----------

df_stale_transaction_decisions = (

    df_stale_transaction_comparison

    .withColumn(

        "CDCAction",

        F.when(

            F.col("IncomingSourceTimestamp")

            > F.col("CurrentSourceTimestamp"),

            "UPDATE"

        )

        .when(

            F.col("IncomingSourceTimestamp")

            < F.col("CurrentSourceTimestamp"),

            "IGNORE_STALE"

        )

        .otherwise(

            "REVIEW_SAME_TIMESTAMP"

        )

    )

)

display(

    df_stale_transaction_decisions

    .select(

        "TransactionID",

        "CurrentStatus",

        "IncomingStatus",

        "CurrentSourceTimestamp",

        "IncomingSourceTimestamp",

        "CDCAction"

    )

    .limit(20)

)

# COMMAND ----------

display(

    df_stale_transaction_decisions

    .groupBy("CDCAction")

    .count()

)

# COMMAND ----------

display(
    df_stale_transaction_decisions
    .groupBy("CDCAction")
    .count()
)

# COMMAND ----------

df_stale_update_overlap = (

    df_stale_transaction_updates

    .join(

        df_updated_transactions.select(
            "TransactionID"
        ),

        on="TransactionID",

        how="inner"

    )

)

print(

    "Overlap with legitimate updates:",

    df_stale_update_overlap.count()

)

# COMMAND ----------

df_stale_missing_references = (

    df_stale_transaction_updates

    .join(

        df_existing_silver_transactions.select(
            "TransactionID"
        ),

        on="TransactionID",

        how="left_anti"

    )

)

print(

    "Missing Silver transaction references:",

    df_stale_missing_references.count()

)

# COMMAND ----------

df_stale_unexpected_changes = (

    df_stale_transaction_source.alias("old")

    .join(

        df_stale_transaction_updates.alias("new"),

        on="TransactionID",

        how="inner"

    )

    .filter(~all_attributes_unchanged)

)

print(

    "Unexpected business attribute changes:",

    df_stale_unexpected_changes.count()

)

# COMMAND ----------

df_stale_transaction_decisions.createOrReplaceTempView(

    "tmp_stale_transaction_updates"

)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     CurrentStatus,
# MAGIC
# MAGIC     IncomingStatus,
# MAGIC
# MAGIC     CDCAction,
# MAGIC
# MAGIC     COUNT(*) AS TotalTransactions,
# MAGIC
# MAGIC     MIN(TimestampDifferenceSeconds)
# MAGIC         AS MinimumDifference,
# MAGIC
# MAGIC     MAX(TimestampDifferenceSeconds)
# MAGIC         AS MaximumDifference
# MAGIC
# MAGIC FROM tmp_stale_transaction_updates
# MAGIC
# MAGIC GROUP BY
# MAGIC
# MAGIC     CurrentStatus,
# MAGIC
# MAGIC     IncomingStatus,
# MAGIC
# MAGIC     CDCAction;

# COMMAND ----------

assert df_stale_transaction_updates.count() == 100

assert (

    df_stale_transaction_updates

    .select("TransactionID")

    .distinct()

    .count() == 100

)

assert df_stale_update_overlap.count() == 0

assert df_stale_missing_references.count() == 0

assert df_stale_unexpected_changes.count() == 0

assert (

    df_stale_transaction_decisions

    .filter(
        F.col("CDCAction") == "IGNORE_STALE"
    )

    .count() == 100

)

assert (

    df_stale_transaction_comparison

    .filter(

        F.col("CurrentSourceTimestamp").isNull()

        | F.col("IncomingSourceTimestamp").isNull()

        | (F.col("TimestampDifferenceSeconds") != 30)

        | (

            F.col("IncomingSourceTimestamp")

            <= F.col("TransactionTimestamp")

        )

    )

    .count() == 0

)

assert (

    df_stale_transaction_comparison

    .filter(

        (F.upper("CurrentStatus") == "COMPLETED")

        &

        (F.upper("IncomingStatus") == "PENDING")

    )

    .count() == 100

)

assert (

    df_stale_transaction_updates.schema.simpleString()

    == incremental_transaction_schema.simpleString()

)

print("STALE TRANSACTION GENERATION: PASSED")

print("TOTAL STALE TRANSACTIONS: 100")

print("CDC DECISION VALIDATION: PASSED")

print("EXISTING TRANSACTION REFERENCES: PASSED")

print("UNCHANGED BUSINESS ATTRIBUTES: PASSED")

print("TIMESTAMP VALIDATION: PASSED")

print("TRANSACTION UPDATE OVERLAPS: 0")

print("NESTED SCHEMA COMPATIBILITY: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Create the incremental batch manifest

# COMMAND ----------

transaction_batch_manifest = [

    ("NEW_TRANSACTION", 4000, "INSERT"),

    ("STATUS_UPDATE", 400, "UPDATE"),

    ("LATE_ARRIVING", 300, "INSERT"),

    ("EXACT_DUPLICATE", 100, "DEDUPLICATE"),

    ("INVALID_TRANSACTION", 100, "QUARANTINE"),

    ("STALE_UPDATE", 100, "IGNORE_STALE")

]

df_transaction_batch_manifest = spark.createDataFrame(

    transaction_batch_manifest,

    [
        "RecordCategory",
        "ExpectedRecords",
        "ExpectedAction"
    ]

)

display(df_transaction_batch_manifest)

# COMMAND ----------

# MAGIC %md
# MAGIC Combine all six transaction DataFrames

# COMMAND ----------

transaction_event_groups = [

    ("NEW_TRANSACTION", df_new_transactions),

    ("STATUS_UPDATE", df_updated_transactions),

    ("LATE_ARRIVING", df_late_transactions),

    ("EXACT_DUPLICATE", df_duplicate_transactions),

    ("INVALID_TRANSACTION", df_invalid_transactions),

    ("STALE_UPDATE", df_stale_transaction_updates)

]

from functools import reduce

df_incremental_transactions_labelled = reduce(

    lambda left, right: left.unionByName(right),

    [

        df.withColumn(
            "RecordCategory",
            F.lit(category)
        )

        for category, df in transaction_event_groups

    ]

)

print(

    "Total incremental transaction records:",

    df_incremental_transactions_labelled.count()

)

# COMMAND ----------

# MAGIC %md
# MAGIC Reconcile actual records against the manifest

# COMMAND ----------

df_actual_transaction_counts = (

    df_incremental_transactions_labelled

    .groupBy("RecordCategory")

    .agg(

        F.count("*").alias("ActualRecords")

    )

)

df_transaction_batch_reconciliation = (

    df_transaction_batch_manifest

    .join(

        df_actual_transaction_counts,

        on="RecordCategory",

        how="full_outer"

    )

    .withColumn(

        "Difference",

        F.coalesce(F.col("ActualRecords"), F.lit(0))

        - F.coalesce(F.col("ExpectedRecords"), F.lit(0))

    )

    .withColumn(

        "ReconciliationStatus",

        F.when(

            F.col("ExpectedRecords").isNotNull()

            & F.col("ActualRecords").isNotNull()

            & (F.col("Difference") == 0),

            "PASSED"

        ).otherwise("FAILED")

    )

)

display(df_transaction_batch_reconciliation)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate the complete source dataset
# MAGIC
# MAGIC Remove internal testing columns

# COMMAND ----------

df_incremental_transactions = (

    df_incremental_transactions_labelled

    .select(*transaction_source_columns)

)

df_incremental_transactions.printSchema()

print(

    "Total source columns:",

    len(df_incremental_transactions.columns)

)

print(

    "Total source records:",

    df_incremental_transactions.count()

)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate unique transaction IDs

# COMMAND ----------

display(

    df_incremental_transactions.agg(

        F.count("*").alias("TotalRecords"),

        F.countDistinct("TransactionID").alias(
            "UniqueTransactionIDs"
        ),

        (

            F.count("*")

            - F.countDistinct("TransactionID")

        ).alias("ExcessRecords")

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Distinguish new and existing transaction IDs

# COMMAND ----------

df_incremental_unique_ids = (

    df_incremental_transactions

    .select("TransactionID")

    .distinct()

)

df_incremental_new_ids = (

    df_incremental_unique_ids

    .join(

        df_existing_transaction_ids,

        on="TransactionID",

        how="left_anti"

    )

)

df_incremental_existing_ids = (

    df_incremental_unique_ids

    .join(

        df_existing_transaction_ids,

        on="TransactionID",

        how="inner"

    )

)

print(

    "New unique transaction IDs:",

    df_incremental_new_ids.count()

)

print(

    "Existing unique transaction IDs:",

    df_incremental_existing_ids.count()

)

# COMMAND ----------

# MAGIC %md
# MAGIC Verify exact duplicate records

# COMMAND ----------

df_final_exact_duplicate_groups = (

    canonicalise_transaction(
        df_incremental_transactions
    )

    .groupBy(*transaction_source_columns)

    .count()

    .filter(F.col("count") > 1)

)

display(

    df_final_exact_duplicate_groups.agg(

        F.count("*").alias("DuplicateGroups"),

        F.sum(

            F.col("count") - 1

        ).alias("ExcessDuplicateRecords")

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Analyse expected incremental processing actions
# MAGIC
# MAGIC Summarise expected CDC actions

# COMMAND ----------

df_expected_transaction_actions = (

    df_transaction_batch_reconciliation

    .groupBy("ExpectedAction")

    .agg(

        F.sum("ActualRecords").alias("TotalRecords")

    )

    .withColumn(

        "Percentage",

        F.round(

            F.col("TotalRecords") / 5000 * 100,

            2

        )

    )

    .orderBy(F.desc("TotalRecords"))

)

display(df_expected_transaction_actions)

# COMMAND ----------

# MAGIC %md
# MAGIC Register the temporary view in a Python cell

# COMMAND ----------

df_incremental_transactions_labelled.createOrReplaceTempView(

    "tmp_incremental_transaction_batch"

)

# COMMAND ----------

# MAGIC %md
# MAGIC Analyse the batch using SQL

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     RecordCategory,
# MAGIC
# MAGIC     COUNT(*) AS TotalRecords,
# MAGIC
# MAGIC     COUNT(DISTINCT TransactionID)
# MAGIC         AS UniqueTransactionIDs,
# MAGIC
# MAGIC     ROUND(COUNT(*) * 100.0 / 5000, 2)
# MAGIC         AS Percentage
# MAGIC
# MAGIC FROM tmp_incremental_transaction_batch
# MAGIC
# MAGIC GROUP BY RecordCategory
# MAGIC
# MAGIC ORDER BY TotalRecords DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Automated batch validation

# COMMAND ----------

assert df_incremental_transactions.count() == 5000

assert df_incremental_unique_ids.count() == 4900

assert df_incremental_new_ids.count() == 4400

assert df_incremental_existing_ids.count() == 500

assert df_final_exact_duplicate_groups.count() == 100

assert (

    df_final_exact_duplicate_groups

    .filter(F.col("count") != 2)

    .count() == 0

)

assert df_transaction_batch_reconciliation.count() == 6

assert (

    df_transaction_batch_reconciliation

    .filter(F.col("ReconciliationStatus") != "PASSED")

    .count() == 0

)

assert (

    df_incremental_transactions.schema.simpleString()

    == incremental_transaction_schema.simpleString()

)

assert (

    df_incremental_transactions

    .filter(is_missing("TransactionID"))

    .count() == 0

)

print("INCREMENTAL TRANSACTION BATCH: PASSED")

print("TOTAL SOURCE RECORDS: 5000")

print("UNIQUE TRANSACTION IDS: 4900")

print("NEW TRANSACTION IDS: 4400")

print("EXISTING TRANSACTION IDS: 500")

print("EXACT DUPLICATES: 100")

print("BATCH RECONCILIATION: PASSED")

print("NESTED SCHEMA VALIDATION: PASSED")

print("PUBLICATION STATUS: READY")

# COMMAND ----------

# MAGIC %md
# MAGIC Publish incremental transactions to ADLS
# MAGIC
# MAGIC Verify the destination path

# COMMAND ----------

print("Batch ID:", INCREMENTAL_BATCH_ID)

print("Batch date:", INCREMENTAL_BATCH_DATE)

print("Destination path:", transaction_batch_path)

# COMMAND ----------

# MAGIC %md
# MAGIC Write the nested JSON source file

# COMMAND ----------

(

    df_incremental_transactions

    .coalesce(1)

    .write

    .format("json")

    .mode("errorifexists")

    .option("ignoreNullFields", "false")

    .option("compression", "none")

    .save(transaction_batch_path)

)

print("Incremental transaction batch published successfully.")

# COMMAND ----------

# MAGIC %md
# MAGIC Verify the published files

# COMMAND ----------

display(

    dbutils.fs.ls(transaction_batch_path)

)

# COMMAND ----------

# MAGIC %md
# MAGIC Read the published JSON

# COMMAND ----------

df_published_incremental_transactions = (

    spark.read

    .format("json")

    .schema(incremental_transaction_schema)

    .option("mode", "FAILFAST")

    .option("multiLine", "false")

    .load(transaction_batch_path)

)

print(

    "Published transaction records:",

    df_published_incremental_transactions.count()

)

display(df_published_incremental_transactions.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Verify complete source-to-file equality

# COMMAND ----------

df_missing_published_transactions = (

    canonicalise_transaction(
        df_incremental_transactions
    )

    .exceptAll(

        canonicalise_transaction(
            df_published_incremental_transactions
        )

    )

)

df_unexpected_published_transactions = (

    canonicalise_transaction(
        df_published_incremental_transactions
    )

    .exceptAll(

        canonicalise_transaction(
            df_incremental_transactions
        )

    )

)

print(

    "Missing published records:",

    df_missing_published_transactions.count()

)

print(

    "Unexpected published records:",

    df_unexpected_published_transactions.count()

)

# COMMAND ----------

# MAGIC %md
# MAGIC Verify Bronze and Silver remain unchanged

# COMMAND ----------

bronze_transaction_count = spark.table(

    transaction_bronze_table

).count()

silver_transaction_count = spark.table(

    transaction_silver_table

).count()

rejected_transaction_count = spark.table(

    transaction_rejected_table

).count()

print("Bronze transactions:", bronze_transaction_count)

print("Silver transactions:", silver_transaction_count)

print("Rejected transactions:", rejected_transaction_count)

assert bronze_transaction_count == 50200

assert silver_transaction_count == 48402

assert rejected_transaction_count == 1598

# COMMAND ----------

# MAGIC %md
# MAGIC Final publication quality gate

# COMMAND ----------

assert df_published_incremental_transactions.count() == 5000

assert df_missing_published_transactions.count() == 0

assert df_unexpected_published_transactions.count() == 0

assert (

    df_published_incremental_transactions.schema.simpleString()

    == incremental_transaction_schema.simpleString()

)

print("INCREMENTAL TRANSACTION PUBLICATION: PASSED")

print("BATCH ID:", INCREMENTAL_BATCH_ID)

print("PUBLISHED RECORDS: 5000")

print("SOURCE-TO-FILE RECONCILIATION: PASSED")

print("NESTED SCHEMA VALIDATION: PASSED")

print("EXISTING BRONZE AND SILVER COUNTS: UNCHANGED")

print("STATUS: READY FOR INCREMENTAL INGESTION")