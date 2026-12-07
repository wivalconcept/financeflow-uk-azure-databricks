# Databricks notebook source
# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

import random
import json

from datetime import date, datetime, timedelta
from decimal import Decimal

from pyspark.sql import functions as F

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DecimalType,
    DateType,
    TimestampType,
    BooleanType,
    ArrayType,
    MapType
)

random.seed(RANDOM_SEED)

# COMMAND ----------

account_path = f"{SOURCE_PATH}/accounts/initial"

transaction_output_path = (
    f"{SOURCE_PATH}/transactions/initial"
)

df_account_reference = spark.read.parquet(
    account_path
)

display(df_account_reference.limit(10))

print(
    "Available accounts:",
    df_account_reference.count()
)

# COMMAND ----------

payment_schema = StructType([
    StructField("Amount", DecimalType(18, 2), True),
    StructField("Currency", StringType(), True),
    StructField("TransactionType", StringType(), True),
    StructField("PaymentMethod", StringType(), True),
    StructField("Status", StringType(), True)
])

# COMMAND ----------

merchant_schema = StructType([
    StructField("MerchantID", StringType(), True),
    StructField("MerchantName", StringType(), True),
    StructField("Category", StringType(), True)
])

# COMMAND ----------

location_schema = StructType([
    StructField("City", StringType(), True),
    StructField("Country", StringType(), True)
])

# COMMAND ----------

transaction_schema = StructType([
    StructField("TransactionID", StringType(), True),
    StructField("AccountID", StringType(), True),
    StructField("CustomerID", StringType(), True),
    StructField("TransactionTimestamp", TimestampType(), True),

    StructField("Payment", payment_schema, True),

    StructField("Merchant", merchant_schema, True),

    StructField("Location", location_schema, True),

    StructField("Channel", StringType(), True),

    StructField(
        "RiskIndicators",
        ArrayType(StringType()),
        True
    ),

    StructField(
        "DeviceMetadata",
        MapType(StringType(), StringType()),
        True
    ),

    StructField("IngestionTimestamp", TimestampType(), True)
])

print(transaction_schema.simpleString())

# COMMAND ----------

spark.conf.set("spark.sql.session.timeZone", "UTC")

account_references = (
    df_account_reference
    .filter(F.col("AccountStatus") == "Active")
    .select(
        "AccountID",
        "CustomerID",
        "Currency",
        "OpeningDate",
        "AccountType"
    )
    .orderBy("AccountID")
    .collect()
)

print("Eligible active accounts:", len(account_references))

assert len(account_references) > 0

print(account_references[:3])

# COMMAND ----------

REFERENCE_DATE = date(2026, 11, 30)

START_DATE = REFERENCE_DATE - timedelta(days=364)

print("Transaction start date:", START_DATE)
print("Transaction end date:", REFERENCE_DATE)

print(
    "Total days:",
    (REFERENCE_DATE - START_DATE).days + 1
)

# COMMAND ----------

# MAGIC %md
# MAGIC Transaction Reference data

# COMMAND ----------

random.seed(RANDOM_SEED)

transaction_types = ["Debit", "Credit"]

payment_methods = [
    "Debit Card",
    "Credit Card",
    "Bank Transfer",
    "Direct Debit",
    "Cash"
]

transaction_statuses = [
    "Completed",
    "Pending",
    "Failed",
    "Reversed"
]

channels = [
    "Mobile Banking",
    "Online Banking",
    "ATM",
    "Branch",
    "POS"
]

risk_indicators = [
    "HighValue",
    "NewDevice",
    "UnusualLocation",
    "RapidTransactions",
    "UnusualMerchant"
]

cities = [
    "London", "Glasgow", "Manchester",
    "Birmingham", "Edinburgh", "Liverpool",
    "Leeds", "Bristol", "Cardiff", "Belfast"
]

# COMMAND ----------

# MAGIC %md
# MAGIC Merchant reference data

# COMMAND ----------

merchants = [
    ("MER001", "Tesco", "Groceries"),
    ("MER002", "Amazon", "Online Retail"),
    ("MER003", "Shell", "Fuel"),
    ("MER004", "Asda", "Groceries"),
    ("MER005", "British Airways", "Travel"),
    ("MER006", "Netflix", "Entertainment"),
    ("MER007", "Uber", "Transport"),
    ("MER008", "Boots", "Healthcare"),
    ("MER009", "Currys", "Electronics"),
    ("MER010", "Costa Coffee", "Food and Drink"),
    ("MER011", "Premier Inn", "Accommodation"),
    ("MER012", "Vodafone", "Telecommunications"),
    ("MER013", "Next", "Clothing"),
    ("MER014", "IKEA", "Home and Furniture"),
    ("MER015", "Sainsburys", "Groceries")
]

# COMMAND ----------

# MAGIC %md
# MAGIC Generate Transaction

# COMMAND ----------

from datetime import timezone

random.seed(RANDOM_SEED)

transactions = []

for i in range(1, 50001):

    account = random.choice(account_references)

    transaction_id = f"TXN{i:08d}"

    # Ensure transactions occur after account opening
    earliest_date = max(
        START_DATE,
        account.OpeningDate
    )

    available_days = (
        REFERENCE_DATE - earliest_date
    ).days

    transaction_date = earliest_date + timedelta(
        days=random.randint(0, available_days)
    )

    transaction_timestamp = datetime.combine(
        transaction_date,
        datetime.min.time()
    ).replace(tzinfo=timezone.utc) + timedelta(
        seconds=random.randint(0, 86399)
    )

    # Generate transaction type
    transaction_type = random.choices(
        transaction_types,
        weights=[75, 25]
    )[0]

    # Generate transaction amount
    if random.random() < 0.95:

        amount = Decimal(
            random.randint(100, 200000)
        ) / Decimal("100")

    else:

        amount = Decimal(
            random.randint(200001, 5000000)
        ) / Decimal("100")

    currency = account.Currency

    status = random.choices(
        transaction_statuses,
        weights=[90, 5, 3, 2]
    )[0]

    channel = random.choices(
        channels,
        weights=[40, 25, 10, 5, 20]
    )[0]

    # Select payment method based on channel
    if channel == "ATM":
        payment_method = "Cash"

    elif channel == "POS":
        payment_method = random.choice([
            "Debit Card",
            "Credit Card"
        ])

    elif channel == "Branch":
        payment_method = random.choice([
            "Cash",
            "Bank Transfer"
        ])

    else:
        payment_method = random.choice([
            "Bank Transfer",
            "Direct Debit",
            "Debit Card",
            "Credit Card"
        ])

    payment = (
        amount,
        currency,
        transaction_type,
        payment_method,
        status
    )

    # Merchant information for card transactions
    if payment_method in ["Debit Card", "Credit Card"]:
        merchant = random.choice(merchants)
    else:
        merchant = (None, None, None)

    location = (
        random.choice(cities),
        "United Kingdom"
    )

    # Generate risk indicators
    flags = []

    if amount > Decimal("10000"):
        flags.append("HighValue")

    if random.random() < 0.03:
        flags.append("NewDevice")

    if random.random() < 0.02:
        flags.append("UnusualLocation")

    if random.random() < 0.01:
        flags.append("RapidTransactions")

    if random.random() < 0.02:
        flags.append("UnusualMerchant")

    # Generate flexible device metadata
    if channel == "Mobile Banking":

        device_metadata = {
            "DeviceType": "Mobile",
            "OperatingSystem": random.choice([
                "Android", "iOS"
            ]),
            "AppVersion": random.choice([
                "2.1", "2.2", "2.3"
            ])
        }

    elif channel == "Online Banking":

        device_metadata = {
            "DeviceType": "Desktop",
            "OperatingSystem": random.choice([
                "Windows", "macOS", "Linux"
            ]),
            "Browser": random.choice([
                "Chrome", "Edge", "Firefox", "Safari"
            ])
        }

    else:

        device_metadata = {
            "DeviceType": "Terminal",
            "TerminalID": f"TERM{random.randint(1, 500):04d}"
        }

    # Simulate ingestion delay
    ingestion_timestamp = (
        transaction_timestamp
        + timedelta(
            minutes=random.randint(1, 120)
        )
    )

    transactions.append((
        transaction_id,
        account.AccountID,
        account.CustomerID,
        transaction_timestamp,
        payment,
        merchant,
        location,
        channel,
        flags,
        device_metadata,
        ingestion_timestamp
    ))

print("Transactions generated:", len(transactions))

# COMMAND ----------

df_transactions = spark.createDataFrame(
    transactions,
    schema=transaction_schema
)

display(df_transactions.limit(10))

# COMMAND ----------

df_transactions.printSchema()

# COMMAND ----------

df_transaction_quality = df_transactions.agg(

    F.count("*").alias("TotalTransactions"),

    F.countDistinct("TransactionID")
    .alias("UniqueTransactions"),

    F.countDistinct("AccountID")
    .alias("UniqueAccounts"),

    F.countDistinct("CustomerID")
    .alias("UniqueCustomers"),

    F.countDistinct("Payment.Currency")
    .alias("TotalCurrencies"),

    F.min("TransactionTimestamp")
    .alias("EarliestTransaction"),

    F.max("TransactionTimestamp")
    .alias("LatestTransaction"),

    F.sum(
        F.when(
            F.col("Payment.Amount") <= 0, 1
        ).otherwise(0)
    ).alias("InvalidAmounts")
)

display(df_transaction_quality)

# COMMAND ----------

df_transactions.createOrReplaceTempView(
    "Transactions_Source"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     Payment.Currency AS Currency,
# MAGIC     COUNT(*) AS TotalTransactions,
# MAGIC     ROUND(SUM(Payment.Amount), 2) AS TotalAmount,
# MAGIC     ROUND(AVG(Payment.Amount), 2) AS AverageAmount
# MAGIC FROM Transactions_Source
# MAGIC GROUP BY Payment.Currency
# MAGIC ORDER BY TotalTransactions DESC;

# COMMAND ----------

quality = df_transaction_quality.first()

assert quality.TotalTransactions == 50000

assert quality.UniqueTransactions == 50000

assert quality.TotalCurrencies == 3

assert quality.InvalidAmounts == 0

print("Transaction generation validation passed.")

# COMMAND ----------

df_transactions_dirty = (
    df_transactions

    # Missing AccountID
    .withColumn(
        "AccountID",
        F.when(
            F.col("TransactionID").between(
                "TXN00000001", "TXN00000100"
            ),
            F.lit(None).cast("string")
        ).otherwise(F.col("AccountID"))
    )

    # Negative transaction amount
    .withColumn(
        "Payment",
        F.col("Payment").withField(
            "Amount",
            F.when(
                F.col("TransactionID").between(
                    "TXN00000101", "TXN00000200"
                ),
                -F.col("Payment.Amount")
            ).otherwise(F.col("Payment.Amount"))
        )
    )

    # Zero transaction amount
    .withColumn(
        "Payment",
        F.col("Payment").withField(
            "Amount",
            F.when(
                F.col("TransactionID").between(
                    "TXN00000201", "TXN00000300"
                ),
                F.lit(0).cast("decimal(18,2)")
            ).otherwise(F.col("Payment.Amount"))
        )
    )

    # Invalid currency
    .withColumn(
        "Payment",
        F.col("Payment").withField(
            "Currency",
            F.when(
                F.col("TransactionID").between(
                    "TXN00000301", "TXN00000350"
                ),
                F.lit("XYZ")
            ).otherwise(F.col("Payment.Currency"))
        )
    )

    # Unmatched AccountID
    .withColumn(
        "AccountID",
        F.when(
            F.col("TransactionID").between(
                "TXN00000351", "TXN00000450"
            ),
            F.lit("ACC999999")
        ).otherwise(F.col("AccountID"))
    )

    # Missing transaction timestamp
    .withColumn(
        "TransactionTimestamp",
        F.when(
            F.col("TransactionID").between(
                "TXN00000451", "TXN00000500"
            ),
            F.lit(None).cast("timestamp")
        ).otherwise(F.col("TransactionTimestamp"))
    )

    # Inconsistent channel formatting
    .withColumn(
        "Channel",
        F.when(
            F.col("TransactionID").between(
                "TXN00000501", "TXN00000700"
            ),
            F.concat(
                F.lit("  "),
                F.lower(F.col("Channel")),
                F.lit("  ")
            )
        ).otherwise(F.col("Channel"))
    )

    # Missing CustomerID
    .withColumn(
        "CustomerID",
        F.when(
            F.col("TransactionID").between(
                "TXN00000701", "TXN00000800"
            ),
            F.lit(None).cast("string")
        ).otherwise(F.col("CustomerID"))
    )
)

print("Data quality issues introduced.")

# COMMAND ----------

df_transaction_duplicates = (
    df_transactions_dirty
    .filter(
        F.col("TransactionID").between(
            "TXN00000801",
            "TXN00001000"
        )
    )
)

df_transactions_raw = (
    df_transactions_dirty
    .unionByName(df_transaction_duplicates)
)

print(
    "Total raw transactions:",
    df_transactions_raw.count()
)

# COMMAND ----------

df_raw_quality = df_transactions_raw.agg(

    F.count("*").alias("TotalRecords"),

    F.countDistinct("TransactionID")
    .alias("UniqueTransactions"),

    F.sum(
        F.col("AccountID").isNull().cast("int")
    ).alias("MissingAccountID"),

    F.sum(
        (F.col("Payment.Amount") < 0).cast("int")
    ).alias("NegativeAmounts"),

    F.sum(
        (F.col("Payment.Amount") == 0).cast("int")
    ).alias("ZeroAmounts"),

    F.sum(
        (~F.col("Payment.Currency")
         .isin("GBP", "USD", "EUR")).cast("int")
    ).alias("InvalidCurrencies"),

    F.sum(
        (F.col("AccountID") == "ACC999999")
        .cast("int")
    ).alias("UnmatchedAccounts"),

    F.sum(
        F.col("TransactionTimestamp")
        .isNull().cast("int")
    ).alias("MissingTimestamps"),

    F.sum(
        (F.col("Channel") != F.trim(F.col("Channel")))
        .cast("int")
    ).alias("InconsistentChannels"),

    F.sum(
        F.col("CustomerID").isNull().cast("int")
    ).alias("MissingCustomerID")
)

df_raw_quality = df_raw_quality.withColumn(
    "DuplicateRecords",
    F.col("TotalRecords") - F.col("UniqueTransactions")
)

display(df_raw_quality)

# COMMAND ----------

df_transactions_raw.createOrReplaceTempView(
    "Transactions_Raw"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalRecords,
# MAGIC     COUNT(DISTINCT TransactionID) AS UniqueTransactions,
# MAGIC     COUNT(*) - COUNT(DISTINCT TransactionID)
# MAGIC         AS DuplicateRecords,
# MAGIC     COUNT_IF(AccountID IS NULL) AS MissingAccountID,
# MAGIC     COUNT_IF(Payment.Amount < 0) AS NegativeAmounts,
# MAGIC     COUNT_IF(Payment.Amount = 0) AS ZeroAmounts,
# MAGIC     COUNT_IF(Payment.Currency NOT IN ('GBP','USD','EUR'))
# MAGIC         AS InvalidCurrencies,
# MAGIC     COUNT_IF(AccountID = 'ACC999999')
# MAGIC         AS UnmatchedAccounts,
# MAGIC     COUNT_IF(TransactionTimestamp IS NULL)
# MAGIC         AS MissingTimestamps,
# MAGIC     COUNT_IF(Channel <> TRIM(Channel))
# MAGIC         AS InconsistentChannels,
# MAGIC     COUNT_IF(CustomerID IS NULL)
# MAGIC         AS MissingCustomerID
# MAGIC FROM Transactions_Raw;

# COMMAND ----------

# MAGIC %md
# MAGIC Flatten the nested structure

# COMMAND ----------

df_transactions_flat = df_transactions_raw.select(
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

    F.col("Location.City").alias("City"),
    F.col("Location.Country").alias("Country"),

    "Channel",
    "RiskIndicators",
    "DeviceMetadata",
    "IngestionTimestamp"
)

display(df_transactions_flat.limit(10))

df_transactions_flat.printSchema()

# COMMAND ----------

print("Original columns:", len(df_transactions_raw.columns))
print("Flattened columns:", len(df_transactions_flat.columns))
print("Total records:", df_transactions_flat.count())

# COMMAND ----------

# MAGIC %md
# MAGIC Processing Array

# COMMAND ----------

df_risk_indicators = (
    df_transactions_raw
    .select(
        "TransactionID",
        "AccountID",
        "RiskIndicators"
    )
    .withColumn(
        "RiskIndicator",
        F.explode("RiskIndicators")
    )
    .drop("RiskIndicators")
)

display(df_risk_indicators.limit(20))

# COMMAND ----------

display(
    df_risk_indicators
    .groupBy("RiskIndicator")
    .count()
    .orderBy(F.desc("count"))
)

# COMMAND ----------

df_risk_outer = df_transactions_raw.select(
    "TransactionID",
    F.explode_outer("RiskIndicators")
    .alias("RiskIndicator")
)

df_risk_position = df_transactions_raw.select(
    "TransactionID",
    F.posexplode("RiskIndicators")
    .alias("Position", "RiskIndicator")
)

display(df_risk_outer.limit(10))

display(df_risk_position.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Extract Value from MapType column

# COMMAND ----------

df_device_details = df_transactions_raw.select(
    "TransactionID",
    "Channel",

    F.col("DeviceMetadata")["DeviceType"]
    .alias("DeviceType"),

    F.col("DeviceMetadata")["OperatingSystem"]
    .alias("OperatingSystem"),

    F.col("DeviceMetadata")["Browser"]
    .alias("Browser"),

    F.col("DeviceMetadata")["AppVersion"]
    .alias("AppVersion"),

    F.col("DeviceMetadata")["TerminalID"]
    .alias("TerminalID")
)

display(df_device_details.limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC Convert Structure to json

# COMMAND ----------

df_json_strings = df_transactions_raw.select(
    "TransactionID",

    F.to_json("Payment")
    .alias("PaymentJSON"),

    F.to_json("RiskIndicators")
    .alias("RiskJSON"),

    F.to_json("DeviceMetadata")
    .alias("DeviceJSON")
)

display(df_json_strings.limit(10))

df_json_strings.printSchema()

# COMMAND ----------

df_json_parsed = df_json_strings.select(
    "TransactionID",

    F.from_json(
        "PaymentJSON",
        payment_schema
    ).alias("Payment"),

    F.from_json(
        "RiskJSON",
        ArrayType(StringType())
    ).alias("RiskIndicators"),

    F.from_json(
        "DeviceJSON",
        MapType(StringType(), StringType())
    ).alias("DeviceMetadata")
)

display(df_json_parsed.limit(10))

df_json_parsed.printSchema()

# COMMAND ----------

transaction_output_path = (
    "/Volumes/financeflow/raw/source_files/"
    "transactions/initial"
)

(
    df_transactions_raw.write
    .mode("overwrite")
    .option("ignoreNullFields", "false")
    .option("compression", "none")
    .json(transaction_output_path)
)

print("Transaction JSON files written successfully.")

# COMMAND ----------

display(
    dbutils.fs.ls(transaction_output_path)
)

# COMMAND ----------

df_transactions_readback = (
    spark.read
    .schema(transaction_schema)
    .option("mode", "FAILFAST")
    .option("multiLine", "false")
    .json(transaction_output_path)
)

display(df_transactions_readback.limit(10))

df_transactions_readback.printSchema()

# COMMAND ----------

quality = df_transactions_readback.agg(
    F.count("*").alias("TotalRecords"),

    F.countDistinct("TransactionID")
    .alias("UniqueTransactions"),

    F.sum(
        F.col("AccountID").isNull().cast("int")
    ).alias("MissingAccountID"),

    F.sum(
        (F.col("Payment.Amount") < 0).cast("int")
    ).alias("NegativeAmounts")
).first()

print(quality)

assert quality.TotalRecords == 50200
assert quality.UniqueTransactions == 50000
assert quality.MissingAccountID == 100
assert quality.NegativeAmounts == 100

assert (
    df_transactions_readback.dtypes
    == df_transactions_raw.dtypes
)

print("Transaction JSON validation passed.")

# COMMAND ----------

quality = df_transactions_readback.agg(
    F.count("*").alias("TotalRecords"),

    F.countDistinct("TransactionID")
    .alias("UniqueTransactions"),

    F.sum(
        F.col("AccountID").isNull().cast("int")
    ).alias("MissingAccountID"),

    F.sum(
        (F.col("Payment.Amount") < 0).cast("int")
    ).alias("NegativeAmounts")
).first()

print(quality)

assert quality.TotalRecords == 50200
assert quality.UniqueTransactions == 50000
assert quality.MissingAccountID == 100
assert quality.NegativeAmounts == 100

assert (
    df_transactions_readback.dtypes
    == df_transactions_raw.dtypes
)

print("Transaction JSON validation passed.")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalRecords,
# MAGIC     COUNT(DISTINCT TransactionID) AS UniqueTransactions,
# MAGIC     COUNT(*) - COUNT(DISTINCT TransactionID)
# MAGIC         AS DuplicateRecords
# MAGIC FROM read_files(
# MAGIC     '/Volumes/financeflow/raw/source_files/transactions/initial/',
# MAGIC     format => 'json'
# MAGIC );