# Databricks notebook source
# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

source_manifest = [
    ("Customers", "customers/initial", "csv", 1020),
    ("Branches", "branches", "csv", 30),
    ("Accounts", "accounts/initial", "parquet", 1500),
    ("Transactions", "transactions/initial", "json", 50200),
    ("Exchange Rates", "exchange_rates", "json", 365)
]

# COMMAND ----------

from pyspark.sql import functions as F

validation_results = []

for dataset, directory, file_format, expected in source_manifest:

    path = f"{SOURCE_PATH}/{directory}"

    reader = (
        spark.read
        .format(file_format)
        .option("pathGlobFilter", f"*.{file_format}")
    )

    if file_format == "csv":
        reader = reader.option("header", "true")

    df = reader.load(path)

    actual = df.count()

    difference = actual - expected

    status = "PASSED" if difference == 0 else "FAILED"

    validation_results.append((
        dataset,
        file_format.upper(),
        expected,
        actual,
        difference,
        status
    ))

df_validation = spark.createDataFrame(
    validation_results,
    [
        "Dataset",
        "FileFormat",
        "ExpectedRecords",
        "ActualRecords",
        "Difference",
        "ValidationStatus"
    ]
)

display(df_validation)

# COMMAND ----------

failed_datasets = (
    df_validation
    .filter(F.col("ValidationStatus") == "FAILED")
    .count()
)

assert failed_datasets == 0, "Source validation failed"

print("All five source datasets validated successfully.")
print("FinanceFlow source data is ready for Bronze ingestion.")

# COMMAND ----------

# MAGIC %md
# MAGIC Validation using Spark Sql

# COMMAND ----------

df_validation.createOrReplaceTempView(
    "FinanceFlow_Source_Validation"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalDatasets,
# MAGIC     SUM(ExpectedRecords) AS TotalExpectedRecords,
# MAGIC     SUM(ActualRecords) AS TotalActualRecords,
# MAGIC     SUM(Difference) AS TotalDifference,
# MAGIC     COUNT_IF(ValidationStatus = 'PASSED') AS PassedDatasets,
# MAGIC     COUNT_IF(ValidationStatus = 'FAILED') AS FailedDatasets
# MAGIC FROM FinanceFlow_Source_Validation;