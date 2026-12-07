# Databricks notebook source
# MAGIC %sql
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS financeflow.sandbox
# MAGIC COMMENT 'Isolated Delta Lake training and experiments';

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW SCHEMAS IN financeflow;

# COMMAND ----------

from decimal import Decimal

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DecimalType
)

bank_schema = StructType([
    StructField("AccountID", StringType(), False),
    StructField("CustomerName", StringType(), True),
    StructField("AccountType", StringType(), True),
    StructField("Balance", DecimalType(18, 2), True),
    StructField("Currency", StringType(), True)
])

bank_accounts = [
    ("ACC001", "John", "Current", Decimal("5000.00"), "GBP"),
    ("ACC002", "Sarah", "Savings", Decimal("8000.00"), "GBP"),
    ("ACC003", "Michael", "Current", Decimal("12000.00"), "GBP"),
    ("ACC004", "Emma", "Savings", Decimal("6500.00"), "GBP"),
    ("ACC005", "David", "Current", Decimal("3000.00"), "GBP")
]

df_bank_accounts = spark.createDataFrame(
    bank_accounts,
    schema=bank_schema
)

display(df_bank_accounts)

# COMMAND ----------

(
    df_bank_accounts.write
    .format("delta")
    .mode("errorifexists")
    .saveAsTable("financeflow.sandbox.bank_accounts")
)

print("Managed Delta table created successfully.")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TABLES IN financeflow.sandbox;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM financeflow.sandbox.bank_accounts
# MAGIC ORDER BY AccountID;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE DETAIL financeflow.sandbox.bank_accounts;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE TABLE EXTENDED financeflow.sandbox.bank_accounts;

# COMMAND ----------

df_delta_accounts = spark.table(
    "financeflow.sandbox.bank_accounts"
)

assert df_delta_accounts.count() == 5

assert (
    df_delta_accounts
    .select("AccountID")
    .distinct()
    .count() == 5
)

print("Managed Delta table validation passed.")

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

print(PROJECT_STORAGE_PATH)

# COMMAND ----------

external_delta_path = (
    f"{PROJECT_STORAGE_PATH}/external_tables/bank_accounts"
)

print(external_delta_path)

# COMMAND ----------

df_bank_external = spark.table(
    "financeflow.sandbox.bank_accounts"
)

display(df_bank_external)

# COMMAND ----------

df_bank_external = spark.table(
    "financeflow.sandbox.bank_accounts"
)

display(df_bank_external)

# COMMAND ----------

(
    df_bank_external.write
    .format("delta")
    .mode("errorifexists")
    .option("path", external_delta_path)
    .saveAsTable(
        "financeflow.sandbox.bank_accounts_external"
    )
)

print("External Delta table created successfully.")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TABLES IN financeflow.sandbox;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE TABLE EXTENDED
# MAGIC financeflow.sandbox.bank_accounts_external;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE TABLE EXTENDED
# MAGIC financeflow.sandbox.bank_accounts_external;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE DETAIL
# MAGIC financeflow.sandbox.bank_accounts_external;

# COMMAND ----------

external_delta_path = (
    "abfss://databricks-training@"
    "yourstorageaccount.dfs.core.windows.net/"
    "financeflow/external_tables/bank_accounts"
)

display(dbutils.fs.ls(external_delta_path))

# COMMAND ----------

delta_log_path = f"{external_delta_path}/_delta_log"

display(dbutils.fs.ls(delta_log_path))

# COMMAND ----------

delta_log_path = f"{external_delta_path}/_delta_log"

display(dbutils.fs.ls(delta_log_path))

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalAccounts,
# MAGIC     COUNT(DISTINCT AccountID) AS UniqueAccounts,
# MAGIC     SUM(Balance) AS TotalBalance
# MAGIC FROM financeflow.sandbox.bank_accounts_external;

# COMMAND ----------

external_delta_path = (
    "abfss://databricks-training@"
    "yourstorageaccount.dfs.core.windows.net/"
    "financeflow/external_tables/bank_accounts"
)

delta_log_path = f"{external_delta_path}/_delta_log"

version_0_path = (
    f"{delta_log_path}/00000000000000000000.json"
)

print(version_0_path)

# COMMAND ----------

raw_delta_log = dbutils.fs.head(
    version_0_path,
    100000
)

print(raw_delta_log)

# COMMAND ----------

df_delta_log = spark.read.json(version_0_path)

display(df_delta_log)

# COMMAND ----------

df_delta_log.printSchema()

# COMMAND ----------

from pyspark.sql import functions as F

display(
    df_delta_log
    .filter(F.col("commitInfo").isNotNull())
    .select("commitInfo.*")
)

# COMMAND ----------

display(
    df_delta_log
    .filter(F.col("protocol").isNotNull())
    .select("protocol.*")
)

# COMMAND ----------

display(
    df_delta_log
    .filter(F.col("metaData").isNotNull())
    .select("metaData.*")
)

# COMMAND ----------

display(
    df_delta_log
    .filter(F.col("add").isNotNull())
    .select("add.*")
)

# COMMAND ----------

display(
    df_delta_log
    .filter(F.col("add").isNotNull())
    .select(
        F.col("add.path").alias("FileName"),
        F.col("add.size").alias("FileSizeBytes"),
        F.get_json_object(
            F.col("add.stats"),
            "$.numRecords"
        ).alias("NumberOfRecords"),
        F.get_json_object(
            F.col("add.stats"),
            "$.minValues.Balance"
        ).alias("MinimumBalance"),
        F.get_json_object(
            F.col("add.stats"),
            "$.maxValues.Balance"
        ).alias("MaximumBalance")
    )
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE HISTORY
# MAGIC financeflow.sandbox.bank_accounts_external;

# COMMAND ----------

from delta.tables import DeltaTable

delta_table = DeltaTable.forName(
    spark,
    "financeflow.sandbox.bank_accounts_external"
)

display(delta_table.history())

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC INSERT INTO financeflow.sandbox.bank_accounts_external
# MAGIC VALUES
# MAGIC     ('ACC006', 'James', 'Current', 4500.00, 'GBP'),
# MAGIC     ('ACC007', 'Mary', 'Savings', 7200.00, 'GBP');

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM financeflow.sandbox.bank_accounts_external
# MAGIC ORDER BY AccountID;

# COMMAND ----------

from pyspark.sql import functions as F

df_accounts_v1 = spark.table(
    "financeflow.sandbox.bank_accounts_external"
)

display(
    df_accounts_v1.agg(
        F.count("*").alias("TotalAccounts"),
        F.countDistinct("AccountID").alias("UniqueAccounts"),
        F.sum("Balance").alias("TotalBalance")
    )
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE HISTORY
# MAGIC financeflow.sandbox.bank_accounts_external;

# COMMAND ----------

delta_log_path = (
    "abfss://databricks-training@"
    "yourstorageaccount.dfs.core.windows.net/"
    "financeflow/external_tables/bank_accounts/_delta_log"
)

display(dbutils.fs.ls(delta_log_path))

# COMMAND ----------

version_1_path = (
    f"{delta_log_path}/00000000000000000001.json"
)

df_log_v1 = spark.read.json(version_1_path)

display(df_log_v1)

# COMMAND ----------

display(
    df_log_v1
    .filter(F.col("add").isNotNull())
    .select(
        F.col("add.path").alias("FileName"),
        F.col("add.size").alias("FileSizeBytes"),
        F.get_json_object(
            F.col("add.stats"),
            "$.numRecords"
        ).alias("NumberOfRecords")
    )
)

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from decimal import Decimal

delta_accounts = DeltaTable.forName(
    spark,
    "financeflow.sandbox.bank_accounts_external"
)

delta_accounts.update(
    condition=F.col("AccountID") == "ACC001",
    set={
        "Balance": F.lit(Decimal("7500.00"))
    }
)

print("Account balance updated successfully.")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC UPDATE financeflow.sandbox.bank_accounts_external
# MAGIC SET Balance = 7500.00
# MAGIC WHERE AccountID = 'ACC001';

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM financeflow.sandbox.bank_accounts_external
# MAGIC WHERE AccountID = 'ACC001';

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalAccounts,
# MAGIC     COUNT(DISTINCT AccountID) AS UniqueAccounts,
# MAGIC     SUM(Balance) AS TotalBalance
# MAGIC FROM financeflow.sandbox.bank_accounts_external;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE HISTORY
# MAGIC financeflow.sandbox.bank_accounts_external;

# COMMAND ----------

delta_log_path = (
    "abfss://databricks-training@"
    "yourstorageaccount.dfs.core.windows.net/"
    "financeflow/external_tables/bank_accounts/_delta_log"
)

version_2_path = (
    f"{delta_log_path}/00000000000000000002.json"
)

df_log_v2 = spark.read.json(version_2_path)

display(df_log_v2)

# COMMAND ----------

if "remove" in df_log_v2.columns:
    display(
        df_log_v2
        .filter(F.col("remove").isNotNull())
        .select("remove.*")
    )
else:
    print("No remove actions found.")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TBLPROPERTIES
# MAGIC financeflow.sandbox.bank_accounts_external;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TBLPROPERTIES
# MAGIC financeflow.sandbox.bank_accounts_external;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DELETE FROM financeflow.sandbox.bank_accounts_external
# MAGIC WHERE AccountID = 'ACC005';

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql import functions as F

delta_accounts = DeltaTable.forName(
    spark,
    "financeflow.sandbox.bank_accounts_external"
)

delta_accounts.delete(
    F.col("AccountID") == "ACC005"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM financeflow.sandbox.bank_accounts_external
# MAGIC ORDER BY AccountID;

# COMMAND ----------

from pyspark.sql import functions as F
from decimal import Decimal

df_accounts_v3 = spark.table(
    "financeflow.sandbox.bank_accounts_external"
)

display(
    df_accounts_v3.agg(
        F.count("*").alias("TotalAccounts"),
        F.countDistinct("AccountID").alias("UniqueAccounts"),
        F.sum("Balance").alias("TotalBalance")
    )
)

assert df_accounts_v3.count() == 6

assert (
    df_accounts_v3
    .filter(F.col("AccountID") == "ACC005")
    .count() == 0
)

assert (
    df_accounts_v3.agg(F.sum("Balance")).first()[0]
    == Decimal("45700.00")
)

print("DELETE operation validation passed.")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE HISTORY
# MAGIC financeflow.sandbox.bank_accounts_external;

# COMMAND ----------

delta_log_path = (
    "abfss://databricks-training@"
    "yourstorageaccount.dfs.core.windows.net/"
    "financeflow/external_tables/bank_accounts/_delta_log"
)

version_3_path = (
    f"{delta_log_path}/00000000000000000003.json"
)

df_log_v3 = spark.read.json(version_3_path)

display(df_log_v3)

# COMMAND ----------

for action in ["add", "remove"]:

    if action in df_log_v3.columns:

        print(f"Transaction action: {action}")

        display(
            df_log_v3
            .filter(F.col(action).isNotNull())
            .select(f"{action}.*")
        )

    else:
        print(f"No {action} actions found.")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalAccounts,
# MAGIC     COUNT(DISTINCT AccountID) AS UniqueAccounts,
# MAGIC     SUM(Balance) AS TotalBalance
# MAGIC FROM financeflow.sandbox.bank_accounts_external;

# COMMAND ----------

from delta.tables import DeltaTable

delta_accounts = DeltaTable.forName(
    spark,
    "financeflow.sandbox.bank_accounts_external"
)

display(
    delta_accounts.history()
    .select(
        "version",
        "operation",
        "operationMetrics"
    )
    .orderBy("version")
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM financeflow.sandbox.bank_accounts_external
# MAGIC VERSION AS OF 0
# MAGIC ORDER BY AccountID;

# COMMAND ----------

from pyspark.sql import functions as F

table_name = "financeflow.sandbox.bank_accounts_external"

results = []

for version in range(7):

    df_snapshot = (
        spark.read
        .format("delta")
        .option("versionAsOf", version)
        .table(table_name)
    )

    david_count = (
        df_snapshot
        .filter(F.col("AccountID") == "ACC005")
        .count()
    )

    results.append((
        version,
        david_count,
        "Present" if david_count > 0 else "Deleted"
    ))

df_david_history = spark.createDataFrame(
    results,
    ["Version", "DavidRecords", "Status"]
)

display(df_david_history.orderBy("Version"))

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE HISTORY
# MAGIC financeflow.sandbox.bank_accounts_external;

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql import functions as F

table_name = "financeflow.sandbox.bank_accounts_external"

delta_accounts = DeltaTable.forName(
    spark,
    table_name
)

version_3_timestamp = (
    delta_accounts.history()
    .filter(F.col("version") == 3)
    .select(
        F.col("timestamp").cast("string").alias("timestamp")
    )
    .first()["timestamp"]
)

print("Version 3 timestamp:", version_3_timestamp)

# COMMAND ----------

df_timestamp_snapshot = (
    spark.read
    .format("delta")
    .option("timestampAsOf", version_3_timestamp)
    .table(table_name)
)

display(df_timestamp_snapshot.orderBy("AccountID"))

# COMMAND ----------

from decimal import Decimal

assert df_timestamp_snapshot.count() == 7

assert (
    df_timestamp_snapshot
    .filter(F.col("AccountID") == "ACC005")
    .count() == 1
)

assert (
    df_timestamp_snapshot
    .agg(F.sum("Balance"))
    .first()[0] == Decimal("48700.00")
)

print("Timestamp-based time travel validation passed.")

# COMMAND ----------

# MAGIC %md
# MAGIC Restore table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC RESTORE TABLE financeflow.sandbox.bank_accounts_external
# MAGIC TO VERSION AS OF 3;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM financeflow.sandbox.bank_accounts_external
# MAGIC WHERE AccountID = 'ACC005';

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalAccounts,
# MAGIC     COUNT(DISTINCT AccountID) AS UniqueAccounts,
# MAGIC     SUM(Balance) AS TotalBalance
# MAGIC FROM financeflow.sandbox.bank_accounts_external;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE HISTORY
# MAGIC financeflow.sandbox.bank_accounts_external;

# COMMAND ----------

table_name = "financeflow.sandbox.bank_accounts_external"

df_current = spark.table(table_name)

df_historical = (
    spark.read
    .format("delta")
    .option("versionAsOf", 3)
    .table(table_name)
)

current_difference = (
    df_current.exceptAll(df_historical).count()
)

historical_difference = (
    df_historical.exceptAll(df_current).count()
)

print("Current data differences:", current_difference)
print("Historical data differences:", historical_difference)

assert current_difference == 0
assert historical_difference == 0

print("Table restoration successfully validated.")

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

from decimal import Decimal
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import *

table_name = "financeflow.sandbox.bank_accounts_external"

external_delta_path = (
    f"{PROJECT_STORAGE_PATH}/external_tables/bank_accounts"
)

delta_accounts = DeltaTable.forName(spark, table_name)

print("Project:", PROJECT_NAME)
print("Spark Version:", spark.version)
print("Table:", table_name)
print("Storage Path:", external_delta_path)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalAccounts,
# MAGIC     COUNT(DISTINCT AccountID) AS UniqueAccounts,
# MAGIC     SUM(Balance) AS TotalBalance
# MAGIC FROM financeflow.sandbox.bank_accounts_external;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE HISTORY
# MAGIC financeflow.sandbox.bank_accounts_external;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TBLPROPERTIES
# MAGIC financeflow.sandbox.bank_accounts_external;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE DETAIL
# MAGIC financeflow.sandbox.bank_accounts_external;

# COMMAND ----------

physical_files = [
    file for file in dbutils.fs.ls(external_delta_path)
    if file.name.endswith(".parquet")
]

display(physical_files)

print("Physical Parquet files:", len(physical_files))

print(
    "Total physical Parquet size:",
    sum(file.size for file in physical_files),
    "bytes"
)

# COMMAND ----------

table_details = spark.sql(f"DESCRIBE DETAIL {table_name}").first()

active_files = table_details["numFiles"]
physical_file_count = len(physical_files)

print("Active files:", active_files)
print("Physical Parquet files:", physical_file_count)
print("Difference:", physical_file_count - active_files)

# COMMAND ----------

physical_files = [
    file for file in dbutils.fs.ls(external_delta_path)
    if file.name.endswith(".parquet")
]

display(physical_files)

print("Physical Parquet files:", len(physical_files))

print(
    "Total physical Parquet size:",
    sum(file.size for file in physical_files),
    "bytes"
)

# COMMAND ----------

table_details = spark.sql(f"DESCRIBE DETAIL {table_name}").first()

active_files = table_details["numFiles"]
physical_file_count = len(physical_files)

print("Active files:", active_files)
print("Physical Parquet files:", physical_file_count)
print("Difference:", physical_file_count - active_files)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC VACUUM financeflow.sandbox.bank_accounts_external
# MAGIC RETAIN 168 HOURS
# MAGIC DRY RUN;

# COMMAND ----------

df_vacuum = spark.sql(f"""
    VACUUM {table_name}
    RETAIN 168 HOURS
    DRY RUN
""")

display(df_vacuum)

print("Files eligible for removal:", df_vacuum.count())

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC financeflow.sandbox.bank_accounts_schema
# MAGIC USING DELTA
# MAGIC AS
# MAGIC SELECT *
# MAGIC FROM financeflow.sandbox.bank_accounts_external;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE TABLE
# MAGIC financeflow.sandbox.bank_accounts_schema;

# COMMAND ----------

schema_table = "financeflow.sandbox.bank_accounts_schema"

df_schema_training = spark.table(schema_table)

df_schema_training.printSchema()

display(df_schema_training)

# COMMAND ----------

from pyspark.sql import functions as F
from decimal import Decimal

display(
    df_schema_training.agg(
        F.count("*").alias("TotalAccounts"),
        F.countDistinct("AccountID").alias("UniqueAccounts"),
        F.sum("Balance").alias("TotalBalance")
    )
)

assert df_schema_training.count() == 7

assert (
    df_schema_training.agg(F.sum("Balance")).first()[0]
    == Decimal("48700.00")
)

print("Schema training table successfully validated.")

# COMMAND ----------

from decimal import Decimal
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DecimalType
)

new_account_schema = StructType([
    StructField("AccountID", StringType(), False),
    StructField("CustomerName", StringType(), True),
    StructField("AccountType", StringType(), True),
    StructField("Balance", DecimalType(18, 2), True),
    StructField("Currency", StringType(), True),
    StructField("RiskRating", StringType(), True)
])

new_account_data = [
    (
        "ACC008",
        "Daniel",
        "Savings",
        Decimal("9500.00"),
        "GBP",
        "Low"
    )
]

df_new_account = spark.createDataFrame(
    new_account_data,
    schema=new_account_schema
)

display(df_new_account)

df_new_account.printSchema()

# COMMAND ----------

schema_table = "financeflow.sandbox.bank_accounts_schema"

existing_columns = spark.table(schema_table).columns

incoming_columns = df_new_account.columns

unexpected_columns = set(incoming_columns) - set(existing_columns)

print("Existing columns:", existing_columns)
print("Incoming columns:", incoming_columns)
print("Unexpected columns:", unexpected_columns)

# COMMAND ----------

spark.conf.set(
    "spark.databricks.delta.schema.autoMerge.enabled",
    "false"
)

df_new_account.write \
    .format("delta") \
    .mode("append") \
    .option("mergeSchema", "false") \
    .saveAsTable(schema_table)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalAccounts,
# MAGIC     COUNT(DISTINCT AccountID) AS UniqueAccounts,
# MAGIC     SUM(Balance) AS TotalBalance
# MAGIC FROM financeflow.sandbox.bank_accounts_schema;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE HISTORY
# MAGIC financeflow.sandbox.bank_accounts_schema;

# COMMAND ----------

(
    df_new_account.write
    .format("delta")
    .mode("append")
    .option("mergeSchema", "true")
    .saveAsTable(schema_table)
)

print("Schema evolution completed successfully.")

# COMMAND ----------

df_evolved = spark.table(schema_table)

df_evolved.printSchema()

display(df_evolved.orderBy("AccountID"))

# COMMAND ----------

df_evolved = spark.table(schema_table)

df_evolved.printSchema()

display(df_evolved.orderBy("AccountID"))

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE TABLE
# MAGIC financeflow.sandbox.bank_accounts_schema;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM financeflow.sandbox.bank_accounts_schema
# MAGIC ORDER BY AccountID;

# COMMAND ----------

from pyspark.sql import functions as F

display(
    df_evolved.agg(
        F.count("*").alias("TotalAccounts"),
        F.countDistinct("AccountID").alias("UniqueAccounts"),
        F.sum("Balance").alias("TotalBalance"),
        F.count("RiskRating").alias("PopulatedRiskRatings"),
        F.sum(
            F.when(F.col("RiskRating").isNull(), 1)
            .otherwise(0)
        ).alias("MissingRiskRatings")
    )
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE HISTORY
# MAGIC financeflow.sandbox.bank_accounts_schema;

# COMMAND ----------

df_original_schema = (
    spark.read
    .format("delta")
    .option("versionAsOf", 0)
    .table(schema_table)
)

print("Original schema:")
df_original_schema.printSchema()

print("Current schema:")
spark.table(schema_table).printSchema()

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC ALTER TABLE financeflow.sandbox.bank_accounts_schema
# MAGIC ADD COLUMNS (
# MAGIC     AccountStatus STRING,
# MAGIC     LastReviewedDate DATE
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE TABLE
# MAGIC financeflow.sandbox.bank_accounts_schema;

# COMMAND ----------

schema_table = "financeflow.sandbox.bank_accounts_schema"

df_altered = spark.table(schema_table)

df_altered.printSchema()

display(df_altered.orderBy("AccountID"))

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC UPDATE financeflow.sandbox.bank_accounts_schema
# MAGIC SET
# MAGIC     AccountStatus = 'Active',
# MAGIC     LastReviewedDate = DATE '2026-12-01'
# MAGIC WHERE AccountStatus IS NULL;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalAccounts,
# MAGIC     COUNT(DISTINCT AccountID) AS UniqueAccounts,
# MAGIC     SUM(Balance) AS TotalBalance,
# MAGIC     COUNT(AccountStatus) AS PopulatedStatuses,
# MAGIC     COUNT(LastReviewedDate) AS PopulatedReviewDates
# MAGIC FROM financeflow.sandbox.bank_accounts_schema;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE HISTORY
# MAGIC financeflow.sandbox.bank_accounts_schema;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC financeflow.sandbox.bank_accounts_overwrite
# MAGIC USING DELTA
# MAGIC AS
# MAGIC SELECT *
# MAGIC FROM financeflow.sandbox.bank_accounts_schema;

# COMMAND ----------

overwrite_table = (
    "financeflow.sandbox.bank_accounts_overwrite"
)

df_original = spark.table(overwrite_table)

df_original.printSchema()

display(df_original)

print("Total records:", df_original.count())
print("Total columns:", len(df_original.columns))

# COMMAND ----------

from pyspark.sql import functions as F

df_replacement = (
    spark.table("financeflow.sandbox.bank_accounts_schema")
    .select(
        "AccountID",
        F.col("CustomerName").alias("FullName"),
        F.col("Balance")
         .cast("decimal(20,2)")
         .alias("BalanceGBP"),
        "RiskRating",
        "AccountStatus"
    )
    .withColumn(
        "BalanceCategory",
        F.when(
            F.col("BalanceGBP") >= 10000, "High"
        )
        .when(
            F.col("BalanceGBP") >= 5000, "Medium"
        )
        .otherwise("Low")
    )
)

df_replacement.printSchema()

display(df_replacement.orderBy("AccountID"))

# COMMAND ----------

(
    df_replacement.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(overwrite_table)
)

print("Schema replacement completed successfully.")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE TABLE
# MAGIC financeflow.sandbox.bank_accounts_overwrite;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalAccounts,
# MAGIC     COUNT(DISTINCT AccountID) AS UniqueAccounts,
# MAGIC     SUM(BalanceGBP) AS TotalBalance
# MAGIC FROM financeflow.sandbox.bank_accounts_overwrite;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     BalanceCategory,
# MAGIC     COUNT(*) AS TotalAccounts,
# MAGIC     SUM(BalanceGBP) AS TotalBalance
# MAGIC FROM financeflow.sandbox.bank_accounts_overwrite
# MAGIC GROUP BY BalanceCategory
# MAGIC ORDER BY TotalBalance DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE HISTORY
# MAGIC financeflow.sandbox.bank_accounts_overwrite;

# COMMAND ----------

df_before = (
    spark.read
    .format("delta")
    .option("versionAsOf", 0)
    .table(overwrite_table)
)

df_after = spark.table(overwrite_table)

print("Schema before replacement:")
df_before.printSchema()

print("Schema after replacement:")
df_after.printSchema()

assert len(df_before.columns) == 8
assert len(df_after.columns) == 6
assert df_before.count() == df_after.count() == 8

print("Schema replacement validation passed.")