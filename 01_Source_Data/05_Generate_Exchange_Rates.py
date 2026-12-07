# Databricks notebook source
# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

import random

from datetime import date, timedelta
from decimal import Decimal

from pyspark.sql import functions as F

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DateType,
    DecimalType,
    MapType
)

random.seed(RANDOM_SEED)

# COMMAND ----------

exchange_rate_schema = StructType([

    StructField("RateDate", DateType(), False),

    StructField("BaseCurrency", StringType(), False),

    StructField(
        "Rates",
        MapType(
            StringType(),
            DecimalType(12, 6)
        ),
        False
    ),

    StructField("Source", StringType(), False)
])

# COMMAND ----------

random.seed(RANDOM_SEED)

REFERENCE_DATE = date(2026, 11, 30)

START_DATE = REFERENCE_DATE - timedelta(days=364)

exchange_rates = []

usd_rate = Decimal("0.790000")
eur_rate = Decimal("0.860000")

for i in range(365):

    rate_date = START_DATE + timedelta(days=i)

    # Simulate daily exchange rate movements
    usd_movement = (
        Decimal(random.randint(-2000, 2000))
        / Decimal("1000000")
    )

    eur_movement = (
        Decimal(random.randint(-1500, 1500))
        / Decimal("1000000")
    )

    usd_rate = usd_rate + usd_movement
    eur_rate = eur_rate + eur_movement

    # Keep synthetic rates within defined boundaries
    usd_rate = max(
        Decimal("0.70"),
        min(Decimal("0.90"), usd_rate)
    )

    eur_rate = max(
        Decimal("0.75"),
        min(Decimal("0.95"), eur_rate)
    )

    rates = {
        "GBP": Decimal("1.000000"),

        "USD": usd_rate.quantize(
            Decimal("0.000001")
        ),

        "EUR": eur_rate.quantize(
            Decimal("0.000001")
        )
    }

    exchange_rates.append((
        rate_date,
        BASE_CURRENCY,
        rates,
        "FinanceFlow Synthetic FX"
    ))

print("Daily exchange rates generated:", len(exchange_rates))

# COMMAND ----------

df_exchange_rates = spark.createDataFrame(
    exchange_rates,
    schema=exchange_rate_schema
)

display(df_exchange_rates.orderBy("RateDate").limit(10))

df_exchange_rates.printSchema()

# COMMAND ----------

df_exchange_rates_flat = (
    df_exchange_rates.select(
        "RateDate",
        "BaseCurrency",

        F.explode("Rates").alias(
            "Currency",
            "RateToGBP"
        ),

        "Source"
    )
)

display(
    df_exchange_rates_flat
    .orderBy("RateDate", "Currency")
    .limit(15)
)

# COMMAND ----------

print("Daily records:", df_exchange_rates.count())

print(
    "Flattened records:",
    df_exchange_rates_flat.count()
)

# COMMAND ----------

df_fx_quality = df_exchange_rates_flat.agg(

    F.count("*").alias("TotalRates"),

    F.countDistinct("RateDate")
    .alias("UniqueDates"),

    F.countDistinct("Currency")
    .alias("UniqueCurrencies"),

    F.min("RateDate").alias("StartDate"),

    F.max("RateDate").alias("EndDate"),

    F.sum(
        (F.col("RateToGBP") <= 0).cast("int")
    ).alias("InvalidRates"),

    F.sum(
        (
            (F.col("Currency") == "GBP")
            & (F.col("RateToGBP") != 1)
        ).cast("int")
    ).alias("InvalidGBPRates")
)

display(df_fx_quality)

# COMMAND ----------

df_fx_duplicates = (
    df_exchange_rates_flat
    .groupBy("RateDate", "Currency")
    .count()
    .filter(F.col("count") > 1)
)

display(df_fx_duplicates)

assert df_fx_duplicates.count() == 0

# COMMAND ----------

quality = df_fx_quality.first()

assert quality.TotalRates == 1095
assert quality.UniqueDates == 365
assert quality.UniqueCurrencies == 3
assert quality.InvalidRates == 0
assert quality.InvalidGBPRates == 0
assert quality.StartDate == START_DATE
assert quality.EndDate == REFERENCE_DATE

print("Exchange rate validation passed.")

# COMMAND ----------

df_exchange_rates.createOrReplaceTempView(
    "Exchange_Rates_Source"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     RateDate,
# MAGIC     BaseCurrency,
# MAGIC     Currency,
# MAGIC     RateToGBP,
# MAGIC     Source
# MAGIC FROM Exchange_Rates_Source,
# MAGIC LATERAL EXPLODE(Rates) AS r(Currency, RateToGBP)
# MAGIC ORDER BY RateDate, Currency
# MAGIC LIMIT 15;

# COMMAND ----------

exchange_rate_output_path = (
    f"{SOURCE_PATH}/exchange_rates"
)

(
    df_exchange_rates.coalesce(1)
    .write
    .mode("overwrite")
    .option("ignoreNullFields", "false")
    .option("dateFormat", "yyyy-MM-dd")
    .json(exchange_rate_output_path)
)

print("Exchange rate JSON written successfully.")

# COMMAND ----------

display(
    dbutils.fs.ls(exchange_rate_output_path)
)

# COMMAND ----------

df_fx_readback = (
    spark.read
    .schema(exchange_rate_schema)
    .option("mode", "FAILFAST")
    .json(exchange_rate_output_path)
)

display(df_fx_readback.limit(10))

assert df_fx_readback.count() == 365

assert (
    df_fx_readback
    .select(F.explode("Rates"))
    .count() == 1095
)

print("Exchange rate JSON readback successful.")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalDailyRecords,
# MAGIC     COUNT(DISTINCT RateDate) AS UniqueDates
# MAGIC FROM read_files(
# MAGIC     '/Volumes/financeflow/raw/source_files/exchange_rates/',
# MAGIC     format => 'json'
# MAGIC );