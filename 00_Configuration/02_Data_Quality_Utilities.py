# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

# MAGIC %md
# MAGIC Standardisation Function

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

# COMMAND ----------

# MAGIC %md
# MAGIC Data quality Validation Function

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

# COMMAND ----------

# MAGIC %md
# MAGIC Quarantine Function

# COMMAND ----------

def split_quality_records(df):

    df_clean = df.filter(
        F.col("DataQualityStatus") == "PASSED"
    )

    df_rejected = df.filter(
        F.col("DataQualityStatus") == "REJECTED"
    )

    return df_clean, df_rejected

# COMMAND ----------

# MAGIC %md
# MAGIC Reconciliation Function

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

# COMMAND ----------

# MAGIC %md
# MAGIC Confirm utility functions are available

# COMMAND ----------

print("FinanceFlow Data Quality Utilities loaded.")