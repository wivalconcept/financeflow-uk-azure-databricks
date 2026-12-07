# Databricks notebook source
# MAGIC %md
# MAGIC Configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Configure Gold Tables

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable
from datetime import date

spark.conf.set("spark.sql.session.timeZone", "UTC")

GOLD_SCHEMA = "gold"

GOLD_PATH = f"{CATALOG_NAME}.{GOLD_SCHEMA}"

REPORTING_CURRENCY = "GBP"

UNKNOWN_KEY = "UNKNOWN"

DATE_START = date(2025, 1, 1)
DATE_END = date(2027, 12, 31)

GOLD_TABLES = {
    "date": f"{GOLD_PATH}.dim_date",
    "customer": f"{GOLD_PATH}.dim_customer",
    "account": f"{GOLD_PATH}.dim_account",
    "branch": f"{GOLD_PATH}.dim_branch",
    "transactions": f"{GOLD_PATH}.fact_transactions"
}

for name, table in GOLD_TABLES.items():
    print(f"{name.upper()}: {table}")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate Silver readiness

# COMMAND ----------

silver_manifest = [
    ("customers", 1100),
    ("customers_history", 1150),
    ("accounts", 1500),
    ("branches", 30),
    ("transactions", 53800),
    ("exchange_rates", 1098)
]

results = []

for table, expected in silver_manifest:

    actual = spark.table(
        f"{CATALOG_NAME}.silver.{table}"
    ).count()

    results.append((
        table,
        expected,
        actual,
        "PASSED" if actual == expected else "FAILED"
    ))

df_gold_readiness = spark.createDataFrame(
    results,
    """
    Dataset STRING,
    ExpectedRecords LONG,
    ActualRecords LONG,
    ValidationStatus STRING
    """
)

display(df_gold_readiness)

assert (
    df_gold_readiness
    .filter("ValidationStatus = 'FAILED'")
    .count() == 0
)

print("GOLD READINESS VALIDATION: PASSED")
print("STATUS: READY FOR DIMENSIONAL MODELLING")