# Databricks notebook source
# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

import random

from datetime import date, timedelta

from pyspark.sql import functions as F

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DateType
)

random.seed(RANDOM_SEED)

# COMMAND ----------

branch_schema = StructType([
    StructField("BranchID", StringType(), False),
    StructField("BranchName", StringType(), False),
    StructField("SortCode", StringType(), False),
    StructField("City", StringType(), False),
    StructField("Region", StringType(), False),
    StructField("Country", StringType(), False),
    StructField("BranchType", StringType(), True),
    StructField("OpeningDate", DateType(), True),
    StructField("EmployeeCount", IntegerType(), True),
    StructField("BranchStatus", StringType(), True),
    StructField("LastUpdated", DateType(), True)
])

print(branch_schema.simpleString())

# COMMAND ----------

branch_locations = [
    ("London", "Greater London", "England", 5),
    ("Manchester", "North West", "England", 3),
    ("Birmingham", "West Midlands", "England", 3),
    ("Liverpool", "North West", "England", 2),
    ("Leeds", "Yorkshire", "England", 2),
    ("Bristol", "South West", "England", 2),
    ("Newcastle", "North East", "England", 1),
    ("Nottingham", "East Midlands", "England", 1),
    ("Glasgow", "Central Scotland", "Scotland", 3),
    ("Edinburgh", "Central Scotland", "Scotland", 2),
    ("Aberdeen", "North East Scotland", "Scotland", 1),
    ("Dundee", "East Scotland", "Scotland", 1),
    ("Cardiff", "South Wales", "Wales", 2),
    ("Swansea", "South Wales", "Wales", 1),
    ("Belfast", "Northern Ireland", "Northern Ireland", 1)
]

branch_types = [
    "High Street",
    "Regional",
    "Flagship",
    "Digital Hub"
]

branch_statuses = [
    "Active",
    "Temporarily Closed"
]

REFERENCE_DATE = date(2026, 11, 30)

print(
    "Planned branches:",
    sum(location[3] for location in branch_locations)
)

# COMMAND ----------

random.seed(RANDOM_SEED)

branches = []

branch_counter = 1

for city, region, country, branch_count in branch_locations:

    for i in range(1, branch_count + 1):

        branch_id = f"BR{branch_counter:04d}"

        branch_name = f"FinanceFlow {city} Branch {i}"

        sort_code = f"00-00-{branch_counter:02d}"

        branch_type = random.choices(
            branch_types,
            weights=[60, 20, 10, 10],
            k=1
        )[0]

        opening_date = REFERENCE_DATE - timedelta(
            days=random.randint(365, 7300)
        )

        employee_count = random.randint(10, 100)

        branch_status = random.choices(
            branch_statuses,
            weights=[95, 5],
            k=1
        )[0]

        last_updated = REFERENCE_DATE - timedelta(
            days=random.randint(0, 30)
        )

        branches.append((
            branch_id,
            branch_name,
            sort_code,
            city,
            region,
            country,
            branch_type,
            opening_date,
            employee_count,
            branch_status,
            last_updated
        ))

        branch_counter += 1

print("Generated branches:", len(branches))

# COMMAND ----------

df_branches = spark.createDataFrame(
    branches,
    schema=branch_schema
)

display(df_branches.orderBy("BranchID"))

# COMMAND ----------

df_branch_quality = df_branches.agg(

    F.count("*").alias("TotalBranches"),

    F.countDistinct("BranchID")
    .alias("UniqueBranches"),

    F.countDistinct("SortCode")
    .alias("UniqueSortCodes"),

    F.countDistinct("Country")
    .alias("TotalCountries"),

    F.countDistinct("City")
    .alias("TotalCities"),

    F.count(
        F.when(F.col("EmployeeCount") <= 0, 1)
    ).alias("InvalidEmployeeCounts"),

    F.count(
        F.when(F.col("BranchID").isNull(), 1)
    ).alias("MissingBranchIDs")
)

display(df_branch_quality)

# COMMAND ----------

display(
    df_branches
    .groupBy("Country")
    .agg(
        F.count("*").alias("TotalBranches"),
        F.sum("EmployeeCount").alias("TotalEmployees"),
        F.round(
            F.avg("EmployeeCount"), 2
        ).alias("AverageEmployees")
    )
    .orderBy(F.desc("TotalBranches"))
)

# COMMAND ----------

df_branches.createOrReplaceTempView("Branches_Source")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     Country,
# MAGIC     COUNT(*) AS TotalBranches,
# MAGIC     SUM(EmployeeCount) AS TotalEmployees,
# MAGIC     ROUND(AVG(EmployeeCount), 2) AS AverageEmployees
# MAGIC FROM Branches_Source
# MAGIC GROUP BY Country
# MAGIC ORDER BY TotalBranches DESC;

# COMMAND ----------

branch_metrics = df_branch_quality.first().asDict()

expected_branch_metrics = {
    "TotalBranches": 30,
    "UniqueBranches": 30,
    "UniqueSortCodes": 30,
    "TotalCountries": 4,
    "TotalCities": 15,
    "InvalidEmployeeCounts": 0,
    "MissingBranchIDs": 0
}

for metric, expected in expected_branch_metrics.items():

    actual = branch_metrics[metric]

    assert actual == expected, (
        f"{metric}: Expected {expected}, got {actual}"
    )

    print(f"PASS: {metric} = {actual}")

print("\nAll branch validation checks passed.")

# COMMAND ----------

branch_output_path = f"{SOURCE_PATH}/branches"

(
    df_branches.coalesce(1)
    .write
    .mode("overwrite")
    .option("header", "true")
    .option("dateFormat", "yyyy-MM-dd")
    .csv(branch_output_path)
)

print("Branch dataset written successfully.")

# COMMAND ----------

display(dbutils.fs.ls(branch_output_path))

# COMMAND ----------

random.seed(RANDOM_SEED)

branches = []

branch_counter = 1

for city, region, country, branch_count in branch_locations:

    for i in range(1, branch_count + 1):

        branch_id = f"BR{branch_counter:04d}"

        branch_name = f"FinanceFlow {city} Branch {i}"

        sort_code = f"00-00-{branch_counter:02d}"

        branch_type = random.choices(
            branch_types,
            weights=[60, 20, 10, 10],
            k=1
        )[0]

        opening_date = REFERENCE_DATE - timedelta(
            days=random.randint(365, 7300)
        )

        employee_count = random.randint(10, 100)

        branch_status = random.choices(
            branch_statuses,
            weights=[95, 5],
            k=1
        )[0]

        last_updated = REFERENCE_DATE - timedelta(
            days=random.randint(0, 30)
        )

        branches.append((
            branch_id,
            branch_name,
            sort_code,
            city,
            region,
            country,
            branch_type,
            opening_date,
            employee_count,
            branch_status,
            last_updated
        ))

        branch_counter += 1

print("Generated branches:", len(branches))

# COMMAND ----------

df_branches = spark.createDataFrame(
    branches,
    schema=branch_schema
)

display(df_branches.orderBy("BranchID"))

# COMMAND ----------

df_branch_quality = df_branches.agg(

    F.count("*").alias("TotalBranches"),

    F.countDistinct("BranchID")
    .alias("UniqueBranches"),

    F.countDistinct("SortCode")
    .alias("UniqueSortCodes"),

    F.countDistinct("Country")
    .alias("TotalCountries"),

    F.countDistinct("City")
    .alias("TotalCities"),

    F.count(
        F.when(F.col("EmployeeCount") <= 0, 1)
    ).alias("InvalidEmployeeCounts"),

    F.count(
        F.when(F.col("BranchID").isNull(), 1)
    ).alias("MissingBranchIDs")
)

display(df_branch_quality)

# COMMAND ----------

df_branches.createOrReplaceTempView("Branches_Source")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     Country,
# MAGIC     COUNT(*) AS TotalBranches,
# MAGIC     SUM(EmployeeCount) AS TotalEmployees,
# MAGIC     ROUND(AVG(EmployeeCount), 2) AS AverageEmployees
# MAGIC FROM Branches_Source
# MAGIC GROUP BY Country
# MAGIC ORDER BY TotalBranches DESC;

# COMMAND ----------

branch_output_path = f"{SOURCE_PATH}/branches"

(
    df_branches.coalesce(1)
    .write
    .mode("overwrite")
    .option("header", "true")
    .option("dateFormat", "yyyy-MM-dd")
    .csv(branch_output_path)
)

print("Branch dataset written successfully.")

# COMMAND ----------

display(dbutils.fs.ls(branch_output_path))

# COMMAND ----------

df_branches_readback = (
    spark.read
    .option("header", "true")
    .option("dateFormat", "yyyy-MM-dd")
    .schema(branch_schema)
    .csv(branch_output_path)
)

display(df_branches_readback)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalBranches,
# MAGIC     COUNT(DISTINCT BranchID) AS UniqueBranches,
# MAGIC     COUNT(DISTINCT SortCode) AS UniqueSortCodes,
# MAGIC     COUNT(DISTINCT Country) AS TotalCountries
# MAGIC FROM read_files(
# MAGIC     '/Volumes/financeflow/raw/source_files/branches/',
# MAGIC     format => 'csv',
# MAGIC     header => true
# MAGIC );

# COMMAND ----------

write_modes_path = (
    f"{SOURCE_PATH}/_training/branch_write_modes"
)

df_test_branches = (
    df_branches
    .orderBy("BranchID")
    .limit(5)
)

display(df_test_branches)

# COMMAND ----------

def count_written_records(path):

    return (
        spark.read
        .option("header", "true")
        .csv(path)
        .count()
    )

# COMMAND ----------

(
    df_test_branches.coalesce(1)
    .write
    .mode("overwrite")
    .option("header", "true")
    .csv(write_modes_path)
)

print(
    "Records after overwrite:",
    count_written_records(write_modes_path)
)

# COMMAND ----------

(
    df_test_branches.coalesce(1)
    .write
    .mode("append")
    .option("header", "true")
    .csv(write_modes_path)
)

print(
    "Records after append:",
    count_written_records(write_modes_path)
)

# COMMAND ----------

(
    df_test_branches.coalesce(1)
    .write
    .mode("ignore")
    .option("header", "true")
    .csv(write_modes_path)
)

print(
    "Records after ignore:",
    count_written_records(write_modes_path)
)

# COMMAND ----------

try:

    (
        df_test_branches.coalesce(1)
        .write
        .mode("errorifexists")
        .option("header", "true")
        .csv(write_modes_path)
    )

except Exception as e:

    print("Write operation failed.")
    print(str(e)[:500])

# COMMAND ----------

(
    df_test_branches.coalesce(1)
    .write
    .mode("overwrite")
    .option("header", "true")
    .csv(write_modes_path)
)

print(
    "Records after final overwrite:",
    count_written_records(write_modes_path)
)

# COMMAND ----------

df_test_branches = (
    df_branches
    .orderBy("BranchID")
    .limit(5)
)

display(df_test_branches)

# COMMAND ----------

def count_written_records(path):
    return (
        spark.read
        .option("header", "true")
        .csv(path)
        .count()
    )

# COMMAND ----------

(
    df_test_branches.coalesce(1)
    .write
    .mode("overwrite")
    .option("header", "true")
    .csv(write_modes_path)
)

print(
    "Records after overwrite:",
    count_written_records(write_modes_path)
)

# COMMAND ----------

(
    df_test_branches.coalesce(1)
    .write
    .mode("append")
    .option("header", "true")
    .csv(write_modes_path)
)

print(
    "Records after append:",
    count_written_records(write_modes_path)
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     BranchID,
# MAGIC     COUNT(*) AS RecordCount
# MAGIC FROM read_files(
# MAGIC     '/Volumes/financeflow/raw/source_files/_training/branch_write_modes/',
# MAGIC     format => 'csv',
# MAGIC     header => true
# MAGIC )
# MAGIC GROUP BY BranchID
# MAGIC ORDER BY BranchID;

# COMMAND ----------

(
    df_test_branches.coalesce(1)
    .write
    .mode("ignore")
    .option("header", "true")
    .csv(write_modes_path)
)

print(
    "Records after ignore:",
    count_written_records(write_modes_path)
)

# COMMAND ----------

try:
    (
        df_test_branches.coalesce(1)
        .write
        .mode("errorifexists")
        .option("header", "true")
        .csv(write_modes_path)
    )

except Exception as e:
    print("Write operation failed.")
    print(str(e)[:500])

# COMMAND ----------

(
    df_test_branches.coalesce(1)
    .write
    .mode("overwrite")
    .option("header", "true")
    .csv(write_modes_path)
)

print(
    "Records after final overwrite:",
    count_written_records(write_modes_path)
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalRecords,
# MAGIC     COUNT(DISTINCT BranchID) AS UniqueBranches,
# MAGIC     COUNT(*) - COUNT(DISTINCT BranchID)
# MAGIC         AS DuplicateRecords
# MAGIC FROM read_files(
# MAGIC     '/Volumes/financeflow/raw/source_files/_training/branch_write_modes/',
# MAGIC     format => 'csv',
# MAGIC     header => true
# MAGIC );