# Databricks notebook source
# MAGIC %md
# MAGIC Load project configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Load quality Utilities

# COMMAND ----------

# MAGIC %run ../00_Configuration/02_Data_Quality_Utilities

# COMMAND ----------

# MAGIC %md
# MAGIC Import Libraries

# COMMAND ----------

from datetime import date, timedelta
from decimal import Decimal
from pyspark.sql import functions as F
from pyspark.sql.types import *

import random

random.seed(RANDOM_SEED)

spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

# MAGIC %md
# MAGIC Configure Incremental exchange rate

# COMMAND ----------

INCREMENTAL_BATCH_ID = "FINANCEFLOW_INC_001"

INCREMENTAL_BATCH_DATE = date(2026, 12, 1)

exchange_rate_bronze_table = (
    f"{CATALOG_NAME}.bronze.exchange_rates"
)

exchange_rate_silver_table = (
    f"{CATALOG_NAME}.silver.exchange_rates"
)

exchange_rate_source_path = (
    f"{SOURCE_PATH}/exchange_rates"
)

exchange_rate_batch_path = (
    f"{exchange_rate_source_path}/{INCREMENTAL_BATCH_ID}"
)

print("Batch ID:", INCREMENTAL_BATCH_ID)

print("Batch date:", INCREMENTAL_BATCH_DATE)

print("Destination:", exchange_rate_batch_path)

# COMMAND ----------

# MAGIC %md
# MAGIC REad existing Bronze and Silver table

# COMMAND ----------

df_existing_bronze_fx = spark.table(
    exchange_rate_bronze_table
)

df_existing_silver_fx = spark.table(
    exchange_rate_silver_table
)

print(
    "Bronze exchange rate records:",
    df_existing_bronze_fx.count()
)

print(
    "Silver exchange rate records:",
    df_existing_silver_fx.count()
)

display(df_existing_silver_fx.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Identify the latest exchange rate dates

# COMMAND ----------

latest_exchange_rate_date = (

    df_existing_silver_fx

    .agg(

        F.max("RateDate").alias("LatestRateDate")

    )

    .first()["LatestRateDate"]

)

print(
    "Latest available exchange rate date:",
    latest_exchange_rate_date
)

assert latest_exchange_rate_date == date(2026, 11, 30)

assert (

    latest_exchange_rate_date + timedelta(days=1)

    == INCREMENTAL_BATCH_DATE

)

# COMMAND ----------

# MAGIC %md
# MAGIC Retrieve the latest currency rates

# COMMAND ----------

df_latest_exchange_rates = (

    df_existing_silver_fx

    .filter(

        F.col("RateDate") == latest_exchange_rate_date

    )

    .select(

        "RateDate",
        "Currency",
        "RateToGBP"

    )

    .orderBy("Currency")

)

display(df_latest_exchange_rates)

# COMMAND ----------

# MAGIC %md
# MAGIC Convert the rates into a Python dictionary

# COMMAND ----------

previous_exchange_rates = {

    row["Currency"]: row["RateToGBP"]

    for row in df_latest_exchange_rates.collect()

}

print(previous_exchange_rates)

assert set(previous_exchange_rates.keys()) == {
    "GBP", "USD", "EUR"
}

assert previous_exchange_rates["GBP"] == Decimal("1.000000")

assert all(
    rate > 0
    for rate in previous_exchange_rates.values()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Generate the next day's exchange rates

# COMMAND ----------

random.seed(RANDOM_SEED + 2)

usd_movement = Decimal(
    str(random.uniform(-0.002, 0.002))
)

eur_movement = Decimal(
    str(random.uniform(-0.0015, 0.0015))
)

new_usd_rate = min(

    Decimal("0.900000"),

    max(

        Decimal("0.700000"),

        previous_exchange_rates["USD"] + usd_movement

    )

).quantize(Decimal("0.000001"))

new_eur_rate = min(

    Decimal("0.950000"),

    max(

        Decimal("0.750000"),

        previous_exchange_rates["EUR"] + eur_movement

    )

).quantize(Decimal("0.000001"))

incremental_exchange_rates = {

    "GBP": Decimal("1.000000"),

    "USD": new_usd_rate,

    "EUR": new_eur_rate

}

print("Previous rates:", previous_exchange_rates)

print("New rates:", incremental_exchange_rates)

# COMMAND ----------

# MAGIC %md
# MAGIC Compare previous and new rates

# COMMAND ----------

exchange_rate_comparison = [

    (

        currency,

        previous_exchange_rates[currency],

        incremental_exchange_rates[currency],

        incremental_exchange_rates[currency]
        - previous_exchange_rates[currency]

    )

    for currency in ["GBP", "USD", "EUR"]

]

df_exchange_rate_comparison = spark.createDataFrame(

    exchange_rate_comparison,

    """
    Currency STRING,
    PreviousRate DECIMAL(12,6),
    NewRate DECIMAL(12,6),
    RateMovement DECIMAL(12,6)
    """

)

display(df_exchange_rate_comparison)

# COMMAND ----------

# MAGIC %md
# MAGIC Define the original nested source schema

# COMMAND ----------

incremental_fx_schema = StructType([

    StructField(
        "RateDate",
        DateType(),
        False
    ),

    StructField(
        "BaseCurrency",
        StringType(),
        False
    ),

    StructField(

        "Rates",

        MapType(
            StringType(),
            DecimalType(12, 6)
        ),

        False

    ),

    StructField(
        "Source",
        StringType(),
        False
    )

])

print(incremental_fx_schema.simpleString())

# COMMAND ----------

# MAGIC %md
# MAGIC Create the incremental exchange rate DataFrame

# COMMAND ----------

incremental_fx_records = [

    (

        INCREMENTAL_BATCH_DATE,

        "GBP",

        incremental_exchange_rates,

        "FinanceFlow Synthetic FX"

    )

]

df_incremental_fx = spark.createDataFrame(

    incremental_fx_records,

    schema=incremental_fx_schema

)

display(df_incremental_fx)

df_incremental_fx.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Flatten the exchange rate map

# COMMAND ----------

df_incremental_fx_flattened = (

    df_incremental_fx

    .select(

        "RateDate",

        "BaseCurrency",

        F.explode("Rates").alias(
            "Currency",
            "RateToGBP"
        ),

        "Source"

    )

)

display(df_incremental_fx_flattened)

# COMMAND ----------

# MAGIC %md
# MAGIC Check for existing exchange rate conflicts

# COMMAND ----------

df_incremental_fx_conflicts = (

    df_incremental_fx_flattened

    .join(

        df_existing_silver_fx.select(
            "RateDate",
            "Currency"
        ),

        on=["RateDate", "Currency"],

        how="inner"

    )

)

print(

    "Existing exchange rate conflicts:",

    df_incremental_fx_conflicts.count()

)

# COMMAND ----------

# MAGIC %md
# MAGIC Automated Validation

# COMMAND ----------

assert df_incremental_fx.count() == 1

assert df_incremental_fx_flattened.count() == 3

assert df_incremental_fx_conflicts.count() == 0

assert (

    df_incremental_fx_flattened

    .filter(

        F.col("RateToGBP").isNull()

        | (F.col("RateToGBP") <= 0)

    )

    .count() == 0

)

assert incremental_exchange_rates["GBP"] == Decimal("1.000000")

assert abs(

    incremental_exchange_rates["USD"]
    - previous_exchange_rates["USD"]

) <= Decimal("0.002000")

assert abs(

    incremental_exchange_rates["EUR"]
    - previous_exchange_rates["EUR"]

) <= Decimal("0.001500")

assert (

    df_incremental_fx_flattened

    .filter(

        F.col("RateDate") != F.lit(INCREMENTAL_BATCH_DATE)

    )

    .count() == 0

)

assert (

    df_incremental_fx.schema.simpleString()

    == df_existing_bronze_fx.select(

        "RateDate",
        "BaseCurrency",
        "Rates",
        "Source"

    ).schema.simpleString()

)

print("INCREMENTAL EXCHANGE RATE GENERATION: PASSED")

print("SOURCE RECORDS: 1")

print("CURRENCY RECORDS: 3")

print("DAILY RATE MOVEMENT: PASSED")

print("EXISTING RATE CONFLICTS: 0")

print("SCHEMA COMPATIBILITY: PASSED")

print("PUBLICATION STATUS: READY")

# COMMAND ----------

# MAGIC %md
# MAGIC Verify destination path

# COMMAND ----------

print("Batch ID:", INCREMENTAL_BATCH_ID)

print("Batch date:", INCREMENTAL_BATCH_DATE)

print("Destination:", exchange_rate_batch_path)

# COMMAND ----------

# MAGIC %md
# MAGIC Publish exchange rate json

# COMMAND ----------

(
    df_incremental_fx
    .coalesce(1)
    .write
    .format("json")
    .mode("errorifexists")
    .option("ignoreNullFields", "false")
    .option("dateFormat", "yyyy-MM-dd")
    .option("compression", "none")
    .save(exchange_rate_batch_path)
)

print("Incremental exchange rates published successfully.")

# COMMAND ----------

# MAGIC %md
# MAGIC Verify Published file

# COMMAND ----------

display(
    dbutils.fs.ls(exchange_rate_batch_path)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Read Published exchange rate record

# COMMAND ----------

df_published_incremental_fx = (
    spark.read
    .format("json")
    .schema(incremental_fx_schema)
    .option("mode", "FAILFAST")
    .option("dateFormat", "yyyy-MM-dd")
    .load(exchange_rate_batch_path)
)

display(df_published_incremental_fx)

print(
    "Published exchange rate records:",
    df_published_incremental_fx.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Verify source to file equality

# COMMAND ----------

def canonicalise_fx(df):

    return df.withColumn(
        "Rates",
        F.sort_array(
            F.map_entries("Rates")
        )
    )


missing_fx_records = (
    canonicalise_fx(df_incremental_fx)
    .exceptAll(
        canonicalise_fx(df_published_incremental_fx)
    )
    .count()
)

unexpected_fx_records = (
    canonicalise_fx(df_published_incremental_fx)
    .exceptAll(
        canonicalise_fx(df_incremental_fx)
    )
    .count()
)

print("Missing records:", missing_fx_records)

print("Unexpected records:", unexpected_fx_records)

assert missing_fx_records == 0

assert unexpected_fx_records == 0

# COMMAND ----------

# MAGIC %md
# MAGIC Combine historical and incremental exchange rates

# COMMAND ----------

df_published_fx_flattened = (
    df_published_incremental_fx
    .select(
        "RateDate",
        F.explode("Rates").alias(
            "Currency",
            "RateToGBP"
        )
    )
)

df_available_exchange_rates = (
    df_existing_silver_fx
    .select(
        "RateDate",
        "Currency",
        "RateToGBP"
    )
    .unionByName(
        df_published_fx_flattened
    )
)

print(
    "Total available currency rates:",
    df_available_exchange_rates.count()
)

assert df_available_exchange_rates.count() == 1098

assert (
    df_available_exchange_rates
    .groupBy("RateDate", "Currency")
    .count()
    .filter(F.col("count") != 1)
    .count() == 0
)

# COMMAND ----------

# MAGIC %md
# MAGIC Read and Publish incremental transaction

# COMMAND ----------

transaction_batch_path = (
    f"{SOURCE_PATH}/transactions/incremental/"
    f"{INCREMENTAL_BATCH_ID}"
)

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

transaction_source_schema = (
    spark.table(
        f"{CATALOG_NAME}.bronze.transactions"
    )
    .select(*transaction_source_columns)
    .schema
)

df_incoming_transactions = (
    spark.read
    .format("json")
    .schema(transaction_source_schema)
    .option("mode", "FAILFAST")
    .option("multiLine", "false")
    .load(transaction_batch_path)
)

print(
    "Incoming transaction records:",
    df_incoming_transactions.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Prepare transaction currency requirements

# COMMAND ----------

df_transaction_fx_requirements = (
    df_incoming_transactions
    .select(
        "TransactionID",
        "TransactionTimestamp",
        F.to_date(
            "TransactionTimestamp"
        ).alias("TransactionDate"),
        F.upper(
            F.trim(F.col("Payment.Currency"))
        ).alias("Currency"),
        F.col("Payment.Amount").alias("Amount")
    )
)

display(
    df_transaction_fx_requirements.limit(10)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Join transactions with available exchange rates

# COMMAND ----------

df_incremental_fx_coverage = (
    df_transaction_fx_requirements.alias("txn")
    .join(
        df_available_exchange_rates.alias("fx"),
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
        F.col("fx.RateToGBP").alias("RateToGBP")
    )
    .withColumn(
        "FXCoverageStatus",
        F.when(
            F.col("RateToGBP").isNotNull(),
            "MATCHED"
        ).otherwise("MISSING")
    )
)

display(df_incremental_fx_coverage.limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC Summarise exchange rate coverage

# COMMAND ----------

display(
    df_incremental_fx_coverage
    .groupBy("FXCoverageStatus")
    .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Investigate missing exchange rates

# COMMAND ----------

df_missing_incremental_fx = (
    df_incremental_fx_coverage
    .filter(
        F.col("FXCoverageStatus") == "MISSING"
    )
    .withColumn(
        "MissingFXReason",
        F.when(
            F.col("TransactionDate").isNull(),
            "MISSING_TRANSACTION_DATE"
        )
        .when(
            F.col("Currency").isNull()
            | ~F.col("Currency").isin(
                "GBP", "USD", "EUR"
            ),
            "INVALID_CURRENCY"
        )
        .otherwise(
            "EXCHANGE_RATE_NOT_AVAILABLE"
        )
    )
)

display(
    df_missing_incremental_fx
    .groupBy("MissingFXReason")
    .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Verify December currency coverage

# COMMAND ----------

display(
    df_incremental_fx_coverage
    .filter(
        F.col("TransactionDate")
        == F.lit(INCREMENTAL_BATCH_DATE)
    )
    .groupBy(
        "TransactionDate",
        "Currency",
        "FXCoverageStatus"
    )
    .agg(
        F.count("*").alias("TotalRecords"),
        F.first("RateToGBP").alias("RateToGBP")
    )
    .orderBy("Currency")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Register Temporary view

# COMMAND ----------

df_incremental_fx_coverage.createOrReplaceTempView(
    "tmp_incremental_fx_coverage"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     Currency,
# MAGIC     COUNT(*) AS TotalRecords,
# MAGIC
# MAGIC     COUNT_IF(RateToGBP IS NOT NULL)
# MAGIC         AS MatchedRecords,
# MAGIC
# MAGIC     COUNT_IF(RateToGBP IS NULL)
# MAGIC         AS UnmatchedRecords,
# MAGIC
# MAGIC     ROUND(
# MAGIC         COUNT_IF(RateToGBP IS NOT NULL)
# MAGIC         * 100.0 / COUNT(*),
# MAGIC         2
# MAGIC     ) AS CoveragePercentage
# MAGIC
# MAGIC FROM tmp_incremental_fx_coverage
# MAGIC
# MAGIC GROUP BY Currency
# MAGIC
# MAGIC ORDER BY Currency;

# COMMAND ----------

# MAGIC %md
# MAGIC Automated Validation

# COMMAND ----------

assert df_published_incremental_fx.count() == 1

assert missing_fx_records == 0

assert unexpected_fx_records == 0

assert df_available_exchange_rates.count() == 1098

assert df_incoming_transactions.count() == 5000

assert df_incremental_fx_coverage.count() == 5000

assert (
    df_incremental_fx_coverage
    .filter(F.col("FXCoverageStatus") == "MATCHED")
    .count() == 4980
)

assert df_missing_incremental_fx.count() == 20

expected_missing_fx_reasons = {
    "INVALID_CURRENCY": 10,
    "MISSING_TRANSACTION_DATE": 10
}

actual_missing_fx_reasons = {
    row["MissingFXReason"]: row["count"]
    for row in (
        df_missing_incremental_fx
        .groupBy("MissingFXReason")
        .count()
        .collect()
    )
}

assert (
    actual_missing_fx_reasons
    == expected_missing_fx_reasons
)

assert spark.table(
    exchange_rate_bronze_table
).count() == 365

assert spark.table(
    exchange_rate_silver_table
).count() == 1095

print("INCREMENTAL FX PUBLICATION: PASSED")

print("SOURCE-TO-FILE RECONCILIATION: PASSED")

print("AVAILABLE CURRENCY RATES: 1098")

print("INCOMING TRANSACTIONS: 5000")

print("MATCHED EXCHANGE RATES: 4980")

print("EXPECTED UNMATCHED RECORDS: 20")

print("UNEXPECTED MISSING EXCHANGE RATES: 0")

print("DEPENDENCY VALIDATION: PASSED")

print("EXISTING BRONZE AND SILVER: UNCHANGED")

print("STATUS: READY FOR INCREMENTAL BRONZE INGESTION")