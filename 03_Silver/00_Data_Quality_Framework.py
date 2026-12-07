# Databricks notebook source
# MAGIC %md
# MAGIC Load project configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Import Libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import *

from datetime import datetime, timezone

import uuid

spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

# MAGIC %md
# MAGIC Verify Bronze Tables

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TABLES IN financeflow.bronze;

# COMMAND ----------

# MAGIC %md
# MAGIC Verify Bronze record count

# COMMAND ----------

bronze_tables = [
    "customers",
    "branches",
    "accounts",
    "transactions",
    "exchange_rates"
]

for table in bronze_tables:

    full_table_name = (
        f"{CATALOG_NAME}.{BRONZE_SCHEMA}.{table}"
    )

    record_count = spark.table(
        full_table_name
    ).count()

    print(f"{table}: {record_count:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC Verify Silver Schema

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TABLES IN financeflow.silver;

# COMMAND ----------

# MAGIC %md
# MAGIC Defining Standardisation function

# COMMAND ----------

def standardise_text(column_name):
    return F.upper(
        F.trim(F.col(column_name))
    )


def standardise_name(column_name):
    return F.initcap(
        F.trim(F.col(column_name))
    )


def is_missing(column_name):
    return (
        F.col(column_name).isNull() |
        (F.trim(F.col(column_name).cast("string")) == "")
    )

print("Standardisation functions created.")

# COMMAND ----------

# MAGIC %md
# MAGIC Creating a reusable data quality validation function

# COMMAND ----------

def apply_quality_rules(df, rules):

    rejection_reasons = [
        F.when(
            F.coalesce(condition, F.lit(False)),
            F.lit(reason)
        )
        for reason, condition in rules.items()
    ]

    return (
        df.withColumn(
            "RejectionReasons",
            F.filter(
                F.array(*rejection_reasons),
                lambda x: x.isNotNull()
            )
        )
        .withColumn(
            "DataQualityStatus",
            F.when(
                F.size("RejectionReasons") == 0,
                F.lit("PASSED")
            ).otherwise("REJECTED")
        )
        .withColumn(
            "_silver_processed_at",
            F.current_timestamp()
        )
    )

print("Data quality validation function created.")

# COMMAND ----------

# MAGIC %md
# MAGIC Creating a quarantine function

# COMMAND ----------

def split_quality_records(df):

    df_clean = df.filter(
        F.col("DataQualityStatus") == "PASSED"
    )

    df_rejected = df.filter(
        F.col("DataQualityStatus") == "REJECTED"
    )

    return df_clean, df_rejected

print("Quarantine function created.")

# COMMAND ----------

# MAGIC %md
# MAGIC Creating a reusable reconcilliation function

# COMMAND ----------

def reconcile_quality(
    dataset_name,
    df_input,
    df_clean,
    df_rejected
):

    input_count = df_input.count()
    clean_count = df_clean.count()
    rejected_count = df_rejected.count()

    difference = (
        input_count - clean_count - rejected_count
    )

    quality_rate = (
        round(clean_count / input_count * 100, 2)
        if input_count > 0
        else None
    )

    return {
        "DatasetName": dataset_name,
        "InputRecords": input_count,
        "CleanRecords": clean_count,
        "RejectedRecords": rejected_count,
        "Difference": difference,
        "QualityRate": quality_rate,
        "ReconciliationStatus": (
            "PASSED" if difference == 0 else "FAILED"
        )
    }

print("Reconciliation function created.")

# COMMAND ----------

# MAGIC %md
# MAGIC Testing our framework;
# MAGIC
# MAGIC Creating testing data

# COMMAND ----------

test_data = [
    ("C001", " John ", 35, "Low"),
    ("C002", "Sarah", -5, "Medium"),
    ("C003", "Michael", 42, "Unknown"),
    ("C004", None, 29, "High"),
    ("C005", "Emma", 31, "Low"),
    ("C006", "David", -10, "Unknown")
]

test_schema = """
    CustomerID STRING,
    FirstName STRING,
    Age INT,
    RiskRating STRING
"""

df_quality_test = spark.createDataFrame(
    test_data,
    schema=test_schema
)

display(df_quality_test)

# COMMAND ----------

# MAGIC %md
# MAGIC Standadise and define validation rule

# COMMAND ----------

df_test_standardised = (
    df_quality_test
    .withColumn(
        "FirstName",
        standardise_name("FirstName")
    )
    .withColumn(
        "RiskRating",
        standardise_text("RiskRating")
    )
)

test_rules = {
    "MISSING_CUSTOMER_ID":
        is_missing("CustomerID"),

    "MISSING_FIRST_NAME":
        is_missing("FirstName"),

    "INVALID_AGE":
        F.col("Age").isNull() |
        (~F.col("Age").between(18, 120)),

    "INVALID_RISK_RATING":
        is_missing("RiskRating") |
        (~F.col("RiskRating").isin(
            "LOW", "MEDIUM", "HIGH"
        ))
}

# COMMAND ----------

# MAGIC %md
# MAGIC Apply quality frame work

# COMMAND ----------

df_test_validated = apply_quality_rules(
    df_test_standardised,
    test_rules
)

display(
    df_test_validated.orderBy("CustomerID")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Separate clean and rejected records

# COMMAND ----------

df_test_clean, df_test_rejected = (
    split_quality_records(df_test_validated)
)

print("Clean records:", df_test_clean.count())
print("Rejected records:", df_test_rejected.count())

display(df_test_clean)
display(df_test_rejected)

# COMMAND ----------

# MAGIC %md
# MAGIC Run reconcilliation

# COMMAND ----------

test_audit = reconcile_quality(
    "Customer Quality Test",
    df_quality_test,
    df_test_clean,
    df_test_rejected
)

display(
    spark.createDataFrame([test_audit])
)

# COMMAND ----------

df_test_validated.createOrReplaceTempView(
    "Quality_Framework_Test"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     RejectionReason,
# MAGIC     COUNT(*) AS TotalOccurrences
# MAGIC FROM Quality_Framework_Test
# MAGIC LATERAL VIEW EXPLODE(RejectionReasons) r
# MAGIC AS RejectionReason
# MAGIC GROUP BY RejectionReason
# MAGIC ORDER BY TotalOccurrences DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Automated framework testing

# COMMAND ----------

assert df_test_clean.count() == 2

assert df_test_rejected.count() == 4

assert test_audit["Difference"] == 0

assert test_audit["QualityRate"] == 33.33

assert test_audit["ReconciliationStatus"] == "PASSED"

assert (
    df_test_validated
    .filter(F.col("CustomerID") == "C006")
    .select(F.size("RejectionReasons"))
    .first()[0] == 2
)

print("DATA QUALITY FRAMEWORK: ALL TESTS PASSED")