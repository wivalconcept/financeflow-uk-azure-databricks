# Databricks notebook source
# MAGIC %md
# MAGIC Import Project Configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Import reusable quality utilities

# COMMAND ----------

# MAGIC %run ../00_Configuration/02_Data_Quality_Utilities

# COMMAND ----------

# MAGIC %md
# MAGIC Configuring table name

# COMMAND ----------

fx_bronze_table = (
    f"{CATALOG_NAME}.{BRONZE_SCHEMA}.exchange_rates"
)

fx_silver_table = (
    f"{CATALOG_NAME}.{SILVER_SCHEMA}.exchange_rates"
)

fx_rejected_table = (
    f"{CATALOG_NAME}.{SILVER_SCHEMA}.exchange_rates_rejected"
)

fx_duplicate_table = (
    f"{CATALOG_NAME}.{SILVER_SCHEMA}.exchange_rates_duplicates"
)

print("Bronze:", fx_bronze_table)
print("Silver:", fx_silver_table)
print("Rejected:", fx_rejected_table)
print("Duplicates:", fx_duplicate_table)

# COMMAND ----------

# MAGIC %md
# MAGIC Read bronze exchange rates

# COMMAND ----------

df_fx_bronze = spark.table(
    fx_bronze_table
)

display(df_fx_bronze.limit(10))

df_fx_bronze.printSchema()

print(
    "Bronze exchange rate records:",
    df_fx_bronze.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Profile exchange rate data set

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalRecords,
# MAGIC
# MAGIC     COUNT(DISTINCT RateDate)
# MAGIC         AS UniqueDates,
# MAGIC
# MAGIC     MIN(RateDate)
# MAGIC         AS EarliestDate,
# MAGIC
# MAGIC     MAX(RateDate)
# MAGIC         AS LatestDate,
# MAGIC
# MAGIC     COUNT(DISTINCT BaseCurrency)
# MAGIC         AS BaseCurrencies,
# MAGIC
# MAGIC     SUM(SIZE(Rates))
# MAGIC         AS TotalCurrencyRates,
# MAGIC
# MAGIC     COUNT_IF(_rescued_data IS NOT NULL)
# MAGIC         AS RescuedRecords
# MAGIC
# MAGIC FROM financeflow.bronze.exchange_rates;

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect Map keys and Values

# COMMAND ----------

display(
    df_fx_bronze.select(
        "RateDate",
        "BaseCurrency",

        F.map_keys("Rates")
        .alias("AvailableCurrencies"),

        F.map_values("Rates")
        .alias("ExchangeRateValues"),

        F.size("Rates")
        .alias("CurrencyCount")
    ).limit(10)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Extract individual currency rate

# COMMAND ----------

display(
    df_fx_bronze.select(
        "RateDate",

        F.element_at("Rates", "GBP")
        .alias("GBP_Rate"),

        F.element_at("Rates", "USD")
        .alias("USD_Rate"),

        F.element_at("Rates", "EUR")
        .alias("EUR_Rate")

    ).orderBy("RateDate").limit(10)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Explode nested MAP

# COMMAND ----------

df_fx_flattened = (
    df_fx_bronze.select(

        "RateDate",
        "BaseCurrency",
        "Source",

        F.explode_outer("Rates")
        .alias("Currency", "RateToGBP"),

        "_source_file_name",
        "_source_file_path",
        "_source_file_size",
        "_source_file_modified_at",
        "_bronze_ingested_at",
        "_rescued_data"
    )
)

display(
    df_fx_flattened
    .orderBy("RateDate", "Currency")
    .limit(20)
)

print(
    "Flattened exchange rate records:",
    df_fx_flattened.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC INspect flattened schema

# COMMAND ----------

df_fx_flattened.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Composite-key deduplication

# COMMAND ----------

df_fx_standardised = (
    df_fx_flattened

    .withColumn(
        "Currency",
        standardise_text("Currency")
    )

    .withColumn(
        "BaseCurrency",
        standardise_text("BaseCurrency")
    )

    .withColumn(
        "Source",
        F.trim(F.col("Source"))
    )
)

display(df_fx_standardised.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Identify Duplicate composite key

# COMMAND ----------

df_fx_duplicate_keys = (
    df_fx_standardised
    .groupBy("RateDate", "Currency")
    .agg(
        F.count("*").alias("RecordCount")
    )
    .filter(F.col("RecordCount") > 1)
)

display(df_fx_duplicate_keys)

print(
    "Duplicate composite keys:",
    df_fx_duplicate_keys.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Lets Apply composite key deduplications

# COMMAND ----------

fx_window = (
    Window
    .partitionBy("RateDate", "Currency")
    .orderBy(
        F.col("_source_file_modified_at").desc_nulls_last(),
        F.col("_bronze_ingested_at").desc(),
        F.col("_source_file_path").asc()
    )
)

df_fx_ranked = (
    df_fx_standardised
    .withColumn(
        "RowNumber",
        F.row_number().over(fx_window)
    )
)

missing_fx_key = (
    F.col("RateDate").isNull() |
    is_missing("Currency")
)

df_fx_deduplicated = (
    df_fx_ranked
    .filter(
        (F.col("RowNumber") == 1) |
        missing_fx_key
    )
    .drop("RowNumber")
)

df_fx_duplicates = (
    df_fx_ranked
    .filter(
        (F.col("RowNumber") > 1) &
        (~missing_fx_key)
    )
    .withColumn(
        "DuplicateReason",
        F.lit("DUPLICATE_EXCHANGE_RATE_KEY")
    )
)

print(
    "Deduplicated exchange rates:",
    df_fx_deduplicated.count()
)

print(
    "Duplicate exchange rates:",
    df_fx_duplicates.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Create a temporary view

# COMMAND ----------

df_fx_standardised.createOrReplaceTempView(
    "tmp_fx_standardised"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     RateDate,
# MAGIC     Currency,
# MAGIC     COUNT(*) AS RecordCount
# MAGIC FROM tmp_fx_standardised
# MAGIC GROUP BY RateDate, Currency
# MAGIC HAVING COUNT(*) > 1;

# COMMAND ----------

# MAGIC %md
# MAGIC Profile Currency Value

# COMMAND ----------

display(
    df_fx_deduplicated
    .groupBy("Currency", "BaseCurrency")
    .agg(
        F.count("*").alias("TotalRates"),
        F.min("RateToGBP").alias("MinimumRate"),
        F.max("RateToGBP").alias("MaximumRate"),
        F.avg("RateToGBP").alias("AverageRate")
    )
    .orderBy("Currency")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Exchange Rate quality rules

# COMMAND ----------

from decimal import Decimal

valid_currencies = ["GBP", "USD", "EUR"]

fx_quality_rules = {

    "INVALID_RATE_DATE":
        F.col("RateDate").isNull() |
        (F.col("RateDate") > F.current_date()),

    "INVALID_CURRENCY":
        is_missing("Currency") |
        (~F.col("Currency").isin(valid_currencies)),

    "INVALID_BASE_CURRENCY":
        is_missing("BaseCurrency") |
        (F.col("BaseCurrency") != BASE_CURRENCY),

    "INVALID_EXCHANGE_RATE":
        F.col("RateToGBP").isNull() |
        (F.col("RateToGBP") <= 0),

    "INVALID_GBP_RATE":
        (F.col("Currency") == "GBP") &
        (F.col("RateToGBP") !=
         F.lit(Decimal("1.000000"))),

    "MISSING_RATE_SOURCE":
        is_missing("Source"),

    "RESCUED_SOURCE_DATA":
        F.col("_rescued_data").isNotNull()
}

print(
    "Total exchange rate quality rules:",
    len(fx_quality_rules)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Apply reuseable quality validation

# COMMAND ----------

df_fx_validated = apply_quality_rules(
    df_fx_deduplicated,
    fx_quality_rules
)

display(
    df_fx_validated.select(
        "RateDate",
        "Currency",
        "BaseCurrency",
        "RateToGBP",
        "RejectionReasons",
        "DataQualityStatus"
    ).limit(30)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Seperate clean and rejected record

# COMMAND ----------

df_fx_clean, df_fx_rejected = (
    split_quality_records(
        df_fx_validated
    )
)

print(
    "Clean exchange rates:",
    df_fx_clean.count()
)

print(
    "Rejected exchange rates:",
    df_fx_rejected.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate daily currency coverage

# COMMAND ----------

df_fx_daily_coverage = (
    df_fx_clean
    .groupBy("RateDate")
    .agg(
        F.countDistinct("Currency")
        .alias("CurrencyCount"),

        F.sort_array(
            F.collect_set("Currency")
        ).alias("AvailableCurrencies")
    )
    .withColumn(
        "CoverageStatus",
        F.when(
            F.col("CurrencyCount") == 3,
            F.lit("COMPLETE")
        ).otherwise("INCOMPLETE")
    )
)

display(
    df_fx_daily_coverage
    .groupBy("CoverageStatus")
    .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Check for missing dates

# COMMAND ----------

df_expected_dates = spark.sql("""
    SELECT EXPLODE(
        SEQUENCE(
            DATE '2025-12-01',
            DATE '2026-11-30',
            INTERVAL 1 DAY
        )
    ) AS RateDate
""")

df_missing_fx_dates = (
    df_expected_dates
    .join(
        df_fx_daily_coverage.select("RateDate"),
        on="RateDate",
        how="left_anti"
    )
)

display(df_missing_fx_dates)

print(
    "Missing exchange rate dates:",
    df_missing_fx_dates.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Check for missing dates

# COMMAND ----------

df_expected_dates = spark.sql("""
    SELECT EXPLODE(
        SEQUENCE(
            DATE '2025-12-01',
            DATE '2026-11-30',
            INTERVAL 1 DAY
        )
    ) AS RateDate
""")

df_missing_fx_dates = (
    df_expected_dates
    .join(
        df_fx_daily_coverage.select("RateDate"),
        on="RateDate",
        how="left_anti"
    )
)

display(df_missing_fx_dates)

print(
    "Missing exchange rate dates:",
    df_missing_fx_dates.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Calculate the expected flattened count

# COMMAND ----------

expected_flattened_count = (
    df_fx_bronze
    .agg(
        F.sum(
            F.when(
                F.col("Rates").isNull() |
                (F.size("Rates") == 0),
                1
            ).otherwise(
                F.size("Rates")
            )
        ).alias("ExpectedFlattenedRecords")
    )
    .first()["ExpectedFlattenedRecords"]
)

print(
    "Expected flattened records:",
    expected_flattened_count
)

print(
    "Actual flattened records:",
    df_fx_flattened.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Apply reusable reconcilliation

# COMMAND ----------

fx_quality_audit = reconcile_quality(
    "Exchange Rates",
    df_fx_deduplicated,
    df_fx_clean,
    df_fx_rejected
)

display(
    spark.createDataFrame(
        [fx_quality_audit]
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Automated exchange rate validation

# COMMAND ----------

bronze_fx_count = df_fx_bronze.count()

flattened_fx_count = df_fx_flattened.count()

clean_fx_count = df_fx_clean.count()

rejected_fx_count = df_fx_rejected.count()

duplicate_fx_count = df_fx_duplicates.count()

difference = (
    flattened_fx_count
    - clean_fx_count
    - rejected_fx_count
    - duplicate_fx_count
)

assert bronze_fx_count == 365

assert expected_flattened_count == flattened_fx_count

assert flattened_fx_count == 1095

assert clean_fx_count == 1095

assert rejected_fx_count == 0

assert duplicate_fx_count == 0

assert difference == 0

assert (
    df_fx_clean
    .select("RateDate", "Currency")
    .distinct().count() == clean_fx_count
)

assert df_missing_fx_dates.count() == 0

assert (
    df_fx_daily_coverage
    .filter(F.col("CoverageStatus") == "INCOMPLETE")
    .count() == 0
)

print("EXCHANGE RATE QUALITY VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist exchange rate Silver Delta tables
# MAGIC
# MAGIC Save clean exchange rates

# COMMAND ----------

(
    df_fx_clean.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(fx_silver_table)
)

print("Clean exchange rate table saved successfully.")

# COMMAND ----------

# MAGIC %md
# MAGIC Save rejected exchange rate

# COMMAND ----------

(
    df_fx_rejected.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(fx_rejected_table)
)

print("Rejected exchange rate table saved successfully.")


# COMMAND ----------

# MAGIC %md
# MAGIC Save duplicate exchange rate

# COMMAND ----------

(
    df_fx_duplicates.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(fx_duplicate_table)
)

print("Duplicate exchange rate table saved successfully.")

# COMMAND ----------

spark.catalog.dropTempView(
    "tmp_fx_standardised"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TABLES IN financeflow.silver;

# COMMAND ----------

# MAGIC %md
# MAGIC Validate persistent record counts

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     'Bronze Exchange Rates' AS Dataset,
# MAGIC     COUNT(*) AS TotalRecords
# MAGIC FROM financeflow.bronze.exchange_rates
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Silver Clean Exchange Rates',
# MAGIC     COUNT(*)
# MAGIC FROM financeflow.silver.exchange_rates
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Rejected Exchange Rates',
# MAGIC     COUNT(*)
# MAGIC FROM financeflow.silver.exchange_rates_rejected
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Duplicate Exchange Rates',
# MAGIC     COUNT(*)
# MAGIC FROM financeflow.silver.exchange_rates_duplicates;

# COMMAND ----------

# MAGIC %md
# MAGIC Verify Silver schema

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE TABLE financeflow.silver.exchange_rates;

# COMMAND ----------

# MAGIC %md
# MAGIC Exchange rate analytical queries
# MAGIC
# MAGIC Exchange rate statistics

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     Currency,
# MAGIC     COUNT(*) AS TotalRates,
# MAGIC     MIN(RateToGBP) AS MinimumRate,
# MAGIC     MAX(RateToGBP) AS MaximumRate,
# MAGIC     ROUND(AVG(RateToGBP), 6) AS AverageRate
# MAGIC FROM financeflow.silver.exchange_rates
# MAGIC GROUP BY Currency
# MAGIC ORDER BY Currency;

# COMMAND ----------

# MAGIC %md
# MAGIC Analyse monthly exchange rates

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     DATE_FORMAT(RateDate, 'yyyy-MM') AS RateMonth,
# MAGIC     Currency,
# MAGIC     ROUND(AVG(RateToGBP), 6) AS AverageMonthlyRate,
# MAGIC     MIN(RateToGBP) AS MinimumRate,
# MAGIC     MAX(RateToGBP) AS MaximumRate
# MAGIC FROM financeflow.silver.exchange_rates
# MAGIC GROUP BY
# MAGIC     DATE_FORMAT(RateDate, 'yyyy-MM'),
# MAGIC     Currency
# MAGIC ORDER BY RateMonth, Currency;

# COMMAND ----------

# MAGIC %md
# MAGIC Calculating daily exchange rate using LAG()

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC WITH DailyRates AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         RateDate,
# MAGIC         Currency,
# MAGIC         RateToGBP,
# MAGIC
# MAGIC         LAG(RateToGBP) OVER (
# MAGIC             PARTITION BY Currency
# MAGIC             ORDER BY RateDate
# MAGIC         ) AS PreviousDayRate
# MAGIC
# MAGIC     FROM financeflow.silver.exchange_rates
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     RateDate,
# MAGIC     Currency,
# MAGIC     RateToGBP,
# MAGIC     PreviousDayRate,
# MAGIC
# MAGIC     ROUND(
# MAGIC         RateToGBP - PreviousDayRate,
# MAGIC         6
# MAGIC     ) AS DailyRateChange,
# MAGIC
# MAGIC     ROUND(
# MAGIC         TRY_DIVIDE(
# MAGIC             RateToGBP - PreviousDayRate,
# MAGIC             PreviousDayRate
# MAGIC         ) * 100,
# MAGIC         4
# MAGIC     ) AS DailyPercentageChange
# MAGIC
# MAGIC FROM DailyRates
# MAGIC ORDER BY Currency, RateDate;

# COMMAND ----------

# MAGIC %md
# MAGIC Automate quality Test

# COMMAND ----------

df_saved_fx = spark.table(fx_silver_table)

df_saved_fx_rejected = spark.table(
    fx_rejected_table
)

df_saved_fx_duplicates = spark.table(
    fx_duplicate_table
)

assert df_saved_fx.count() == 1095

assert df_saved_fx_rejected.count() == 0

assert df_saved_fx_duplicates.count() == 0

assert (
    df_saved_fx
    .select("RateDate", "Currency")
    .distinct().count() == 1095
)

assert (
    df_saved_fx
    .select("RateDate")
    .distinct().count() == 365
)

assert (
    df_saved_fx
    .select("Currency")
    .distinct().count() == 3
)

assert (
    df_saved_fx.filter(
        F.col("RateToGBP").isNull() |
        (F.col("RateToGBP") <= 0)
    ).count() == 0
)

assert (
    df_saved_fx.filter(
        (F.col("Currency") == "GBP") &
        (F.col("RateToGBP") != 1)
    ).count() == 0
)

print("EXCHANGE RATE SILVER PERSISTENCE: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Verify Delta History

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE HISTORY financeflow.silver.exchange_rates;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     'Version 0' AS TableVersion,
# MAGIC     COUNT(*) AS TotalRecords
# MAGIC FROM financeflow.silver.exchange_rates
# MAGIC VERSION AS OF 0
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Version 1' AS TableVersion,
# MAGIC     COUNT(*) AS TotalRecords
# MAGIC FROM financeflow.silver.exchange_rates
# MAGIC VERSION AS OF 1;

# COMMAND ----------

business_columns = [
    "RateDate",
    "Currency",
    "BaseCurrency",
    "RateToGBP",
    "Source"
]

df_version_0 = (
    spark.read
    .option("versionAsOf", 0)
    .table("financeflow.silver.exchange_rates")
    .select(*business_columns)
)

df_version_1 = (
    spark.read
    .option("versionAsOf", 1)
    .table("financeflow.silver.exchange_rates")
    .select(*business_columns)
)

difference_0_to_1 = (
    df_version_0.exceptAll(df_version_1).count()
)

difference_1_to_0 = (
    df_version_1.exceptAll(df_version_0).count()
)

print("Version 0 to 1 difference:", difference_0_to_1)
print("Version 1 to 0 difference:", difference_1_to_0)

assert difference_0_to_1 == 0
assert difference_1_to_0 == 0

print("BUSINESS DATA CONSISTENCY: PASSED")