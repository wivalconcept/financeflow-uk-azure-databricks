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
    DecimalType,
    DateType
)

random.seed(RANDOM_SEED)

# COMMAND ----------

# MAGIC %md
# MAGIC Define Account schema

# COMMAND ----------

account_schema = StructType([
    StructField("AccountID", StringType(), False),
    StructField("CustomerID", StringType(), True),
    StructField("BranchID", StringType(), True),
    StructField("AccountType", StringType(), True),
    StructField("Currency", StringType(), True),
    StructField("Balance", DecimalType(18, 2), True),
    StructField("CreditLimit", DecimalType(18, 2), True),
    StructField("InterestRate", DecimalType(5, 2), True),
    StructField("OpeningDate", DateType(), True),
    StructField("AccountStatus", StringType(), True),
    StructField("LastUpdated", DateType(), True)
])

print(account_schema.simpleString())

# COMMAND ----------

print(0.1 + 0.2)

# COMMAND ----------

customer_path = f"{SOURCE_PATH}/customers/initial"

branch_path = f"{SOURCE_PATH}/branches"

account_output_path = f"{SOURCE_PATH}/accounts/initial"

print("Customers:", customer_path)
print("Branches:", branch_path)
print("Accounts:", account_output_path)

# COMMAND ----------

df_customer_reference = (
    spark.read
    .option("header", "true")
    .option("pathGlobFilter", "*.csv")
    .csv(customer_path)
    .select("CustomerID")
    .filter(F.col("CustomerID").isNotNull())
    .distinct()
)

display(df_customer_reference.limit(10))

# COMMAND ----------

df_branch_reference = (
    spark.read
    .option("header", "true")
    .option("pathGlobFilter", "*.csv")
    .csv(branch_path)
    .select("BranchID")
    .filter(F.col("BranchID").isNotNull())
    .distinct()
)

display(df_branch_reference.limit(10))

# COMMAND ----------

customer_ids = [
    row.CustomerID
    for row in df_customer_reference
    .orderBy("CustomerID")
    .collect()
]

branch_ids = [
    row.BranchID
    for row in df_branch_reference
    .orderBy("BranchID")
    .collect()
]

print("Available customers:", len(customer_ids))
print("Available branches:", len(branch_ids))

print("\nSample customer IDs:", customer_ids[:5])
print("Sample branch IDs:", branch_ids[:5])

# COMMAND ----------

assert len(customer_ids) == 1000
assert len(branch_ids) == 30

assert len(set(customer_ids)) == 1000
assert len(set(branch_ids)) == 30

print("All reference data validation checks passed.")

# COMMAND ----------

customer_id = random.choice(customer_ids)

branch_id = random.choice(branch_ids)

# COMMAND ----------

account_types = [
    "Current",
    "Savings",
    "Business",
    "Credit"
]

account_type_weights = [45, 30, 15, 10]

currencies = ["GBP", "USD", "EUR"]

currency_weights = [80, 10, 10]

account_statuses = [
    "Active",
    "Dormant",
    "Closed",
    "Frozen"
]

status_weights = [85, 8, 5, 2]

REFERENCE_DATE = date(2026, 11, 30)

random.seed(RANDOM_SEED)

# COMMAND ----------

customer_dates = {
    row.CustomerID: row.CustomerSince
    for row in (
        spark.read
        .option("header", "true")
        .csv(customer_path)
        .select(
            "CustomerID",
            F.to_date("CustomerSince").alias("CustomerSince")
        )
        .distinct()
        .collect()
    )
}

branch_dates = {
    row.BranchID: row.OpeningDate
    for row in (
        spark.read
        .option("header", "true")
        .csv(branch_path)
        .select(
            "BranchID",
            F.to_date("OpeningDate").alias("OpeningDate")
        )
        .distinct()
        .collect()
    )
}

print("Customer dates:", len(customer_dates))
print("Branch dates:", len(branch_dates))

# COMMAND ----------

accounts = []

random.seed(RANDOM_SEED)

for i in range(1, 1501):

    account_id = f"ACC{i:06d}"

    # Give every customer at least one account
    if i <= len(customer_ids):
        customer_id = customer_ids[i - 1]
    else:
        customer_id = random.choice(customer_ids)

    branch_id = random.choice(branch_ids)

    account_type = random.choices(
        account_types,
        weights=account_type_weights,
        k=1
    )[0]

    currency = random.choices(
        currencies,
        weights=currency_weights,
        k=1
    )[0]

    account_status = random.choices(
        account_statuses,
        weights=status_weights,
        k=1
    )[0]

    # Financial attributes
    if account_type == "Current":

        balance = random.randint(0, 1500000)
        credit_limit = 0
        interest_rate = 0

    elif account_type == "Savings":

        balance = random.randint(10000, 10000000)
        credit_limit = 0
        interest_rate = random.randint(150, 500)

    elif account_type == "Business":

        balance = random.randint(100000, 25000000)
        credit_limit = random.randint(0, 5000000)
        interest_rate = 0

    else:

        credit_limit = random.randint(50000, 1500000)
        balance = -random.randint(0, credit_limit)
        interest_rate = random.randint(1500, 2999)

    if account_status == "Closed":
        balance = 0
        credit_limit = 0
        interest_rate = 0

    # Maintain chronological integrity
    earliest_date = max(
        customer_dates[customer_id],
        branch_dates[branch_id]
    )

    available_days = (
        REFERENCE_DATE - earliest_date
    ).days

    opening_date = earliest_date + timedelta(
        days=random.randint(0, available_days)
    )

    last_updated = REFERENCE_DATE - timedelta(
        days=random.randint(
            0,
            min(30, (REFERENCE_DATE - opening_date).days)
        )
    )

    accounts.append((
        account_id,
        customer_id,
        branch_id,
        account_type,
        currency,
        Decimal(balance) / Decimal("100"),
        Decimal(credit_limit) / Decimal("100"),
        Decimal(interest_rate) / Decimal("100"),
        opening_date,
        account_status,
        last_updated
    ))

# COMMAND ----------

df_accounts = spark.createDataFrame(
    accounts,
    schema=account_schema
)

display(df_accounts.limit(20))

# COMMAND ----------

df_accounts.printSchema()

# COMMAND ----------

df_account_quality = df_accounts.agg(
    F.count("*").alias("TotalAccounts"),

    F.countDistinct("AccountID")
    .alias("UniqueAccounts"),

    F.countDistinct("CustomerID")
    .alias("UniqueCustomers"),

    F.countDistinct("BranchID")
    .alias("UniqueBranches"),

    F.countDistinct("Currency")
    .alias("TotalCurrencies"),

    F.countDistinct("AccountType")
    .alias("TotalAccountTypes")
)

display(df_account_quality)

# COMMAND ----------

df_accounts.createOrReplaceTempView("Accounts_Source")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     AccountType,
# MAGIC     Currency,
# MAGIC     COUNT(*) AS TotalAccounts,
# MAGIC     SUM(Balance) AS TotalBalance,
# MAGIC     ROUND(AVG(Balance), 2) AS AverageBalance
# MAGIC FROM Accounts_Source
# MAGIC GROUP BY AccountType, Currency
# MAGIC ORDER BY AccountType, Currency;

# COMMAND ----------

assert df_accounts.count() == 1500

assert df_accounts.select(
    "AccountID"
).distinct().count() == 1500

assert df_accounts.select(
    "CustomerID"
).distinct().count() == 1000

assert df_accounts.filter(
    F.col("LastUpdated") < F.col("OpeningDate")
).count() == 0

print("All account generation validation checks passed.")

# COMMAND ----------

df_unmatched_customers = df_accounts.join(
    df_customer_reference,
    on="CustomerID",
    how="left_anti"
)

display(df_unmatched_customers)

print(
    "Unmatched customers:",
    df_unmatched_customers.count()
)

# COMMAND ----------

df_unmatched_branches = df_accounts.join(
    df_branch_reference,
    on="BranchID",
    how="left_anti"
)

display(df_unmatched_branches)

print(
    "Unmatched branches:",
    df_unmatched_branches.count()
)

# COMMAND ----------

df_invalid_accounts = df_accounts.filter(

    (~F.col("AccountType").isin(
        "Current", "Savings", "Business", "Credit"
    ))

    | (~F.col("Currency").isin("GBP", "USD", "EUR"))

    | (F.col("CreditLimit") < 0)

    | (~F.col("InterestRate").between(0, 30))

    | (
        (F.col("AccountType") != "Credit")
        & (F.col("Balance") < 0)
    )

    | (
        (F.col("AccountType") == "Credit")
        & (
            (F.col("Balance") < -F.col("CreditLimit"))
            | (F.col("Balance") > 0)
        )
    )

    | (
        (F.col("AccountStatus") == "Closed")
        & (
            (F.col("Balance") != 0)
            | (F.col("CreditLimit") != 0)
            | (F.col("InterestRate") != 0)
        )
    )

    | (F.col("OpeningDate") > F.lit(REFERENCE_DATE))

    | (F.col("LastUpdated") < F.col("OpeningDate"))

    | (F.col("LastUpdated") > F.lit(REFERENCE_DATE))
)

display(df_invalid_accounts)

print(
    "Invalid account records:",
    df_invalid_accounts.count()
)

# COMMAND ----------

df_account_nulls = df_accounts.select([
    F.count(
        F.when(F.col(c).isNull(), 1)
    ).alias(c)
    for c in df_accounts.columns
])

display(df_account_nulls)

# COMMAND ----------

df_customer_reference.createOrReplaceTempView(
    "Customer_Reference"
)

df_branch_reference.createOrReplaceTempView(
    "Branch_Reference"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT a.*
# MAGIC FROM Accounts_Source a
# MAGIC LEFT ANTI JOIN Customer_Reference c
# MAGIC ON a.CustomerID = c.CustomerID;

# COMMAND ----------

df_unmatched_branches = df_accounts.join(
    df_branch_reference,
    on="BranchID",
    how="left_anti"
)

display(df_unmatched_branches)

print(
    "Unmatched branches:",
    df_unmatched_branches.count()
)

# COMMAND ----------

df_invalid_accounts = df_accounts.filter(

    (~F.col("AccountType").isin(
        "Current", "Savings", "Business", "Credit"
    ))

    | (~F.col("Currency").isin("GBP", "USD", "EUR"))

    | (F.col("CreditLimit") < 0)

    | (~F.col("InterestRate").between(0, 30))

    | (
        (F.col("AccountType") != "Credit")
        & (F.col("Balance") < 0)
    )

    | (
        (F.col("AccountType") == "Credit")
        & (
            (F.col("Balance") < -F.col("CreditLimit"))
            | (F.col("Balance") > 0)
        )
    )

    | (
        (F.col("AccountStatus") == "Closed")
        & (
            (F.col("Balance") != 0)
            | (F.col("CreditLimit") != 0)
            | (F.col("InterestRate") != 0)
        )
    )

    | (F.col("OpeningDate") > F.lit(REFERENCE_DATE))

    | (F.col("LastUpdated") < F.col("OpeningDate"))

    | (F.col("LastUpdated") > F.lit(REFERENCE_DATE))
)

display(df_invalid_accounts)

print(
    "Invalid account records:",
    df_invalid_accounts.count()
)

# COMMAND ----------

df_account_nulls = df_accounts.select([
    F.count(
        F.when(F.col(c).isNull(), 1)
    ).alias(c)
    for c in df_accounts.columns
])

display(df_account_nulls)

# COMMAND ----------

df_customer_reference.createOrReplaceTempView(
    "Customer_Reference"
)

df_branch_reference.createOrReplaceTempView(
    "Branch_Reference"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT a.*
# MAGIC FROM Accounts_Source a
# MAGIC LEFT ANTI JOIN Customer_Reference c
# MAGIC ON a.CustomerID = c.CustomerID;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT a.*
# MAGIC FROM Accounts_Source a
# MAGIC LEFT ANTI JOIN Branch_Reference b
# MAGIC ON a.BranchID = b.BranchID;

# COMMAND ----------

assert df_accounts.count() == 1500

assert df_unmatched_customers.count() == 0

assert df_unmatched_branches.count() == 0

assert df_invalid_accounts.count() == 0

assert sum(df_account_nulls.first()) == 0

print("All account data quality checks passed.")
print("Accounts are ready for Parquet storage.")

# COMMAND ----------

account_output_path = f"{SOURCE_PATH}/accounts/initial"

(
    df_accounts.write
    .mode("overwrite")
    .option("compression", "snappy")
    .parquet(account_output_path)
)

print("Accounts successfully written to Parquet.")
print(account_output_path)

# COMMAND ----------

display(dbutils.fs.ls(account_output_path))

# COMMAND ----------

parquet_files = [
    file
    for file in dbutils.fs.ls(account_output_path)
    if file.name.endswith(".parquet")
]

total_parquet_bytes = sum(
    file.size for file in parquet_files
)

print("Number of Parquet files:", len(parquet_files))

print("Total size in bytes:", total_parquet_bytes)

print(
    "Total size in KB:",
    round(total_parquet_bytes / 1024, 2)
)

# COMMAND ----------

df_accounts_readback = (
    spark.read
    .parquet(account_output_path)
)

display(df_accounts_readback.limit(20))

# COMMAND ----------

df_accounts_readback.printSchema()

# COMMAND ----------

print(
    "Column names and data types preserved:",
    df_accounts.dtypes == df_accounts_readback.dtypes
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalAccounts,
# MAGIC     COUNT(DISTINCT AccountID) AS UniqueAccounts,
# MAGIC     COUNT(DISTINCT CustomerID) AS UniqueCustomers,
# MAGIC     COUNT(DISTINCT BranchID) AS UniqueBranches
# MAGIC FROM read_files(
# MAGIC     '/Volumes/financeflow/raw/source_files/accounts/initial/',
# MAGIC     format => 'parquet'
# MAGIC );

# COMMAND ----------

account_output_path = (
    "/Volumes/financeflow/raw/source_files/accounts/initial"
)

display(dbutils.fs.ls(account_output_path))

# COMMAND ----------

df_accounts_readback = (
    spark.read
    .parquet(account_output_path)
)

display(df_accounts_readback.limit(10))

# COMMAND ----------

df_accounts_readback.printSchema()

# COMMAND ----------

from pyspark.sql import functions as F

display(
    df_accounts_readback.agg(
        F.count("*").alias("TotalAccounts"),
        F.countDistinct("AccountID").alias("UniqueAccounts"),
        F.countDistinct("CustomerID").alias("UniqueCustomers"),
        F.countDistinct("BranchID").alias("UniqueBranches")
    )
)

# COMMAND ----------

comparison_path = (
    "/Volumes/financeflow/raw/source_files/"
    "_training/parquet_comparison"
)

csv_test_path = f"{comparison_path}/csv"

snappy_test_path = f"{comparison_path}/snappy"

gzip_test_path = f"{comparison_path}/gzip"

uncompressed_test_path = f"{comparison_path}/uncompressed"

dbutils.fs.mkdirs(comparison_path)

# COMMAND ----------

(
    df_accounts_readback.coalesce(1)
    .write
    .mode("overwrite")
    .option("header", "true")
    .option("compression", "none")
    .csv(csv_test_path)
)

# COMMAND ----------

(
    df_accounts_readback.coalesce(1)
    .write
    .mode("overwrite")
    .option("compression", "gzip")
    .parquet(gzip_test_path)
)

# COMMAND ----------

(
    df_accounts_readback.coalesce(1)
    .write
    .mode("overwrite")
    .option("compression", "uncompressed")
    .parquet(uncompressed_test_path)
)

# COMMAND ----------

display(dbutils.fs.ls(comparison_path))

# COMMAND ----------

def get_data_file_size(path):

    files = [
        file
        for file in dbutils.fs.ls(path)
        if file.name.endswith((".csv", ".parquet"))
    ]

    return sum(file.size for file in files)

# COMMAND ----------

comparison_path = (
    "/Volumes/financeflow/raw/source_files/"
    "_training/parquet_comparison"
)

display(dbutils.fs.ls(comparison_path))

# COMMAND ----------

account_output_path = (
    "/Volumes/financeflow/raw/source_files/accounts/initial"
)

df_accounts_readback = spark.read.parquet(
    account_output_path
)

print("Total accounts:", df_accounts_readback.count())

# COMMAND ----------

snappy_test_path = f"{comparison_path}/snappy"

(
    df_accounts_readback.coalesce(1)
    .write
    .mode("overwrite")
    .option("compression", "snappy")
    .parquet(snappy_test_path)
)

print("Snappy Parquet write completed.")

# COMMAND ----------

display(dbutils.fs.ls(snappy_test_path))

# COMMAND ----------

print(
    "Snappy records:",
    spark.read.parquet(snappy_test_path).count()
)

# COMMAND ----------

comparison_path = (
    "/Volumes/financeflow/raw/source_files/"
    "_training/parquet_comparison"
)

display(dbutils.fs.ls(comparison_path))

# COMMAND ----------

for folder in ["csv", "snappy", "gzip", "uncompressed"]:

    path = f"{comparison_path}/{folder}"

    try:
        files = [
            f for f in dbutils.fs.ls(path)
            if f.name.endswith((".csv", ".parquet"))
        ]

        print(f"{folder}: {len(files)} data file(s)")

    except Exception as e:
        print(f"{folder}: Unable to read directory")
        print(str(e)[:250])

# COMMAND ----------

from pyspark.sql import functions as F

comparison_path = (
    "/Volumes/financeflow/raw/source_files/"
    "_training/parquet_comparison"
)

def get_data_file_size(path):
    return sum(
        file.size
        for file in dbutils.fs.ls(path)
        if file.name.endswith((".csv", ".parquet"))
    )

csv_size = get_data_file_size(f"{comparison_path}/csv")

snappy_size = get_data_file_size(f"{comparison_path}/snappy")

gzip_size = get_data_file_size(f"{comparison_path}/gzip")

uncompressed_size = get_data_file_size(
    f"{comparison_path}/uncompressed"
)

print("CSV:", csv_size, "bytes")
print("Snappy:", snappy_size, "bytes")
print("GZIP:", gzip_size, "bytes")
print("Uncompressed:", uncompressed_size, "bytes")

# COMMAND ----------

comparison_results = [
    ("CSV", "None", csv_size),
    ("Parquet", "Snappy", snappy_size),
    ("Parquet", "GZIP", gzip_size),
    ("Parquet", "Uncompressed", uncompressed_size)
]

df_comparison = spark.createDataFrame(
    comparison_results,
    ["FileFormat", "Compression", "SizeBytes"]
)

df_comparison = (
    df_comparison
    .withColumn(
        "SizeKB",
        F.round(F.col("SizeBytes") / 1024, 2)
    )
    .withColumn(
        "SavingPercentage",
        F.round(
            (1 - F.col("SizeBytes") / F.lit(csv_size)) * 100,
            2
        )
    )
)

display(df_comparison.orderBy("SizeBytes"))

# COMMAND ----------

df_comparison.createOrReplaceTempView(
    "Storage_Comparison"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     FileFormat,
# MAGIC     Compression,
# MAGIC     SizeBytes,
# MAGIC     SizeKB,
# MAGIC     SavingPercentage,
# MAGIC     DENSE_RANK() OVER (
# MAGIC         ORDER BY SizeBytes ASC
# MAGIC     ) AS StorageEfficiencyRank
# MAGIC FROM Storage_Comparison
# MAGIC ORDER BY StorageEfficiencyRank;

# COMMAND ----------

df_parquet = spark.read.parquet(
    "/Volumes/financeflow/raw/source_files/accounts/initial"
)

df_parquet.explain("formatted")

# COMMAND ----------

df_pruned = df_parquet.select(
    "AccountID",
    "Balance"
)

display(df_pruned.limit(10))

# COMMAND ----------

df_pruned.explain("formatted")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC EXPLAIN FORMATTED
# MAGIC
# MAGIC SELECT
# MAGIC     AccountID,
# MAGIC     Balance
# MAGIC FROM read_files(
# MAGIC     '/Volumes/financeflow/raw/source_files/accounts/initial/',
# MAGIC     format => 'parquet'
# MAGIC );

# COMMAND ----------

print(
    spark.conf.get(
        "spark.sql.parquet.filterPushdown"
    )
)

# COMMAND ----------

from pyspark.sql import functions as F

df_parquet = spark.read.parquet(
    "/Volumes/financeflow/raw/source_files/accounts/initial"
)

df_filtered = df_parquet.filter(
    F.col("Balance") > 50000
)

display(df_filtered)

# COMMAND ----------

df_filtered.explain("formatted")

# COMMAND ----------

df_optimised = (
    df_parquet
    .filter(F.col("Balance") > 50000)
    .select(
        "AccountID",
        "Currency",
        "Balance"
    )
)

display(df_optimised)

df_optimised.explain("formatted")

# COMMAND ----------

from pyspark.sql import functions as F

account_output_path = (
    "/Volumes/financeflow/raw/source_files/accounts/initial"
)

partitioned_path = (
    "/Volumes/financeflow/raw/source_files/"
    "_training/accounts_partitioned"
)

df_parquet = spark.read.parquet(account_output_path)

# COMMAND ----------

display(
    df_parquet
    .groupBy("Currency")
    .count()
    .orderBy("Currency")
)

# COMMAND ----------

(
    df_parquet.write
    .mode("overwrite")
    .option("compression", "snappy")
    .partitionBy("Currency")
    .parquet(partitioned_path)
)

print("Partitioned Parquet write completed.")

# COMMAND ----------

display(dbutils.fs.ls(partitioned_path))

# COMMAND ----------

display(
    dbutils.fs.ls(
        f"{partitioned_path}/Currency=GBP"
    )
)

# COMMAND ----------

display(
    dbutils.fs.ls(
        f"{partitioned_path}/Currency=GBP"
    )
)

# COMMAND ----------

df_partitioned = spark.read.parquet(
    partitioned_path
)

display(df_partitioned.limit(10))

df_partitioned.printSchema()

# COMMAND ----------


df_partitioned = spark.read.parquet(
    partitioned_path
)

display(df_partitioned.limit(10))

df_partitioned.printSchema()

# COMMAND ----------

df_partitioned = spark.read.parquet(
    partitioned_path
)

display(df_partitioned.limit(10))

df_partitioned.printSchema()

# COMMAND ----------

print("Total records:", df_partitioned.count())

assert df_partitioned.count() == 1500

# COMMAND ----------

df_gbp = df_partitioned.filter(
    F.col("Currency") == "GBP"
)

display(df_gbp.limit(10))

df_gbp.explain("formatted")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC EXPLAIN FORMATTED
# MAGIC
# MAGIC SELECT
# MAGIC     AccountID,
# MAGIC     Currency,
# MAGIC     Balance
# MAGIC FROM read_files(
# MAGIC     '/Volumes/financeflow/raw/source_files/_training/accounts_partitioned/',
# MAGIC     format => 'parquet'
# MAGIC )
# MAGIC WHERE Currency = 'GBP'
# MAGIC AND Balance > 50000;

# COMMAND ----------

from pyspark.sql import functions as F

account_output_path = (
    "/Volumes/financeflow/raw/source_files/accounts/initial"
)

compaction_base_path = (
    "/Volumes/financeflow/raw/source_files/"
    "_training/parquet_compaction"
)

small_files_path = f"{compaction_base_path}/small_files"

compacted_path = f"{compaction_base_path}/compacted"

df_parquet = spark.read.parquet(account_output_path)

# COMMAND ----------

(
    df_parquet.repartition(20)
    .write
    .mode("overwrite")
    .option("compression", "snappy")
    .parquet(small_files_path)
)

print("Small files generated successfully.")

# COMMAND ----------

display(dbutils.fs.ls(small_files_path))

# COMMAND ----------

def get_parquet_statistics(path):

    files = [
        f for f in dbutils.fs.ls(path)
        if f.name.endswith(".parquet")
    ]

    total_size = sum(f.size for f in files)

    return {
        "FileCount": len(files),
        "TotalSizeKB": round(total_size / 1024, 2),
        "AverageFileSizeKB": round(
            total_size / len(files) / 1024, 2
        ) if files else 0
    }

# COMMAND ----------

def get_parquet_statistics(path):

    files = [
        f for f in dbutils.fs.ls(path)
        if f.name.endswith(".parquet")
    ]

    total_size = sum(f.size for f in files)

    return {
        "FileCount": len(files),
        "TotalSizeKB": round(total_size / 1024, 2),
        "AverageFileSizeKB": round(
            total_size / len(files) / 1024, 2
        ) if files else 0
    }

# COMMAND ----------

def get_parquet_statistics(path):

    files = [
        f for f in dbutils.fs.ls(path)
        if f.name.endswith(".parquet")
    ]

    total_size = sum(f.size for f in files)

    return {
        "FileCount": len(files),
        "TotalSizeKB": round(total_size / 1024, 2),
        "AverageFileSizeKB": round(
            total_size / len(files) / 1024, 2
        ) if files else 0
    }

# COMMAND ----------

before_compaction = get_parquet_statistics(
    small_files_path
)

print(before_compaction)

# COMMAND ----------

df_small_files = spark.read.parquet(
    small_files_path
)

(
    df_small_files.coalesce(2)
    .write
    .mode("overwrite")
    .option("compression", "snappy")
    .parquet(compacted_path)
)

print("File compaction completed.")

# COMMAND ----------

display(dbutils.fs.ls(compacted_path))

# COMMAND ----------

after_compaction = get_parquet_statistics(
    compacted_path
)

print(after_compaction)

# COMMAND ----------

comparison = [
    (
        "Before Compaction",
        before_compaction["FileCount"],
        before_compaction["TotalSizeKB"],
        before_compaction["AverageFileSizeKB"]
    ),
    (
        "After Compaction",
        after_compaction["FileCount"],
        after_compaction["TotalSizeKB"],
        after_compaction["AverageFileSizeKB"]
    )
]

df_compaction_comparison = spark.createDataFrame(
    comparison,
    [
        "Stage",
        "FileCount",
        "TotalSizeKB",
        "AverageFileSizeKB"
    ]
)

display(df_compaction_comparison)

# COMMAND ----------

df_compacted = spark.read.parquet(
    compacted_path
)

assert df_small_files.count() == 1500

assert df_compacted.count() == 1500

assert df_small_files.exceptAll(
    df_compacted
).count() == 0

assert df_compacted.exceptAll(
    df_small_files
).count() == 0

print("Compaction validation passed.")
print("No records lost, added or modified.")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalAccounts,
# MAGIC     COUNT(DISTINCT AccountID) AS UniqueAccounts,
# MAGIC     COUNT(DISTINCT _metadata.file_path) AS PhysicalFiles
# MAGIC FROM read_files(
# MAGIC     '/Volumes/financeflow/raw/source_files/_training/parquet_compaction/compacted/',
# MAGIC     format => 'parquet'
# MAGIC );

# COMMAND ----------

df_compacted = spark.read.parquet(
    compacted_path
)

assert df_small_files.count() == 1500

assert df_compacted.count() == 1500

assert df_small_files.exceptAll(
    df_compacted
).count() == 0

assert df_compacted.exceptAll(
    df_small_files
).count() == 0

print("Compaction validation passed.")
print("No records lost, added or modified.")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalAccounts,
# MAGIC     COUNT(DISTINCT AccountID) AS UniqueAccounts,
# MAGIC     COUNT(DISTINCT _metadata.file_path) AS PhysicalFiles
# MAGIC FROM read_files(
# MAGIC     '/Volumes/financeflow/raw/source_files/_training/parquet_compaction/compacted/',
# MAGIC     format => 'parquet'
# MAGIC );