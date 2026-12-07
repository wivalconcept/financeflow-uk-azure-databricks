# Databricks notebook source
# MAGIC %md
# MAGIC ### Load central configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC ### Import required libraries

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

# MAGIC %md
# MAGIC Define the customer schema

# COMMAND ----------

customer_schema = StructType([
    StructField("CustomerID", StringType(), False),
    StructField("FirstName", StringType(), True),
    StructField("LastName", StringType(), True),
    StructField("Email", StringType(), True),
    StructField("Age", IntegerType(), True),
    StructField("City", StringType(), True),
    StructField("Country", StringType(), True),
    StructField("CustomerSince", DateType(), True),
    StructField("CustomerSegment", StringType(), True),
    StructField("RiskRating", StringType(), True),
    StructField("CustomerStatus", StringType(), True),
    StructField("LastUpdated", DateType(), True)
])

print(customer_schema.simpleString())

# COMMAND ----------

# MAGIC %md
# MAGIC Define our reference data

# COMMAND ----------

first_names = [
    "James", "Oliver", "George", "Harry", "Jack",
    "Thomas", "William", "Noah", "Daniel", "Michael",
    "Olivia", "Amelia", "Isla", "Emily", "Sophia",
    "Charlotte", "Grace", "Emma", "Sarah", "Mia"
]

last_names = [
    "Smith", "Jones", "Williams", "Brown", "Taylor",
    "Davies", "Wilson", "Evans", "Thomas", "Roberts",
    "Johnson", "Walker", "Wright", "Thompson", "White"
]

cities = [
    "London", "Glasgow", "Manchester", "Birmingham",
    "Edinburgh", "Liverpool", "Leeds", "Bristol",
    "Cardiff", "Newcastle", "Nottingham", "Belfast"
]

customer_segments = ["Retail", "Premium", "Business"]

risk_ratings = ["Low", "Medium", "High"]

customer_statuses = ["Active", "Inactive", "Suspended"]

REFERENCE_DATE = date(2026, 11, 30)

# COMMAND ----------

# MAGIC %md
# MAGIC Generating customer data

# COMMAND ----------

random.seed(RANDOM_SEED)

customers = []

for i in range(1, 1001):

    customer_id = f"CUST{i:06d}"

    first_name = random.choice(first_names)
    last_name = random.choice(last_names)

    email = (
        f"{first_name.lower()}."
        f"{last_name.lower()}{i}@example.com"
    )

    age = random.randint(18, 80)

    city = random.choice(cities)

    customer_since = REFERENCE_DATE - timedelta(
        days=random.randint(30, 3650)
    )

    segment = random.choices(
        customer_segments,
        weights=[70, 20, 10],
        k=1
    )[0]

    risk_rating = random.choices(
        risk_ratings,
        weights=[75, 20, 5],
        k=1
    )[0]

    status = random.choices(
        customer_statuses,
        weights=[90, 8, 2],
        k=1
    )[0]

    last_updated = REFERENCE_DATE - timedelta(
        days=random.randint(
            0, min(30, (REFERENCE_DATE - customer_since).days)
        )
    )

    customers.append((
        customer_id,
        first_name,
        last_name,
        email,
        age,
        city,
        "United Kingdom",
        customer_since,
        segment,
        risk_rating,
        status,
        last_updated
    ))

print(f"Generated customers: {len(customers)}")

# COMMAND ----------

# MAGIC %md
# MAGIC Convert the records into a PySpark DataFrame

# COMMAND ----------

df_customers = spark.createDataFrame(
    customers,
    schema=customer_schema
)

display(df_customers.limit(20))

# COMMAND ----------

df_customers.printSchema()

print("Total Customers:", df_customers.count())

print(
    "Unique Customers:",
    df_customers.select("CustomerID").distinct().count()
)

print("Total Columns:", len(df_customers.columns))

# COMMAND ----------

df_customers.createOrReplaceTempView("Customers_Source")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalCustomers,
# MAGIC     COUNT(DISTINCT CustomerID) AS UniqueCustomers,
# MAGIC     MIN(Age) AS MinimumAge,
# MAGIC     MAX(Age) AS MaximumAge
# MAGIC FROM Customers_Source;

# COMMAND ----------

# MAGIC %md
# MAGIC Examine Customer Distribution

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     CustomerSegment,
# MAGIC     COUNT(*) AS TotalCustomers,
# MAGIC     ROUND(
# MAGIC         COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (),
# MAGIC         2
# MAGIC     ) AS Percentage
# MAGIC FROM Customers_Source
# MAGIC GROUP BY CustomerSegment
# MAGIC ORDER BY TotalCustomers DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Automated Data Validation

# COMMAND ----------

assert df_customers.count() == 1000

assert (
    df_customers.select("CustomerID")
    .distinct().count() == 1000
)

assert df_customers.filter(
    (F.col("Age") < 18) | (F.col("Age") > 80)
).count() == 0

print("All customer validation checks passed.")

# COMMAND ----------

df_customers_dirty = (
    df_customers

    # 15 missing email addresses
    .withColumn(
        "Email",
        F.when(
            F.col("CustomerID").between(
                "CUST000001", "CUST000015"
            ),
            F.lit(None).cast("string")
        ).otherwise(F.col("Email"))
    )

    # 10 invalid ages
    .withColumn(
        "Age",
        F.when(
            F.col("CustomerID").between(
                "CUST000016", "CUST000025"
            ),
            F.lit(-5)
        ).otherwise(F.col("Age"))
    )

    # 10 missing cities
    .withColumn(
        "City",
        F.when(
            F.col("CustomerID").between(
                "CUST000026", "CUST000035"
            ),
            F.lit(None).cast("string")
        ).otherwise(F.col("City"))
    )

    # 20 inconsistent customer segments
    .withColumn(
        "CustomerSegment",
        F.when(
            F.col("CustomerID").between(
                "CUST000036", "CUST000055"
            ),
            F.concat(
                F.lit("  "),
                F.lower(F.col("CustomerSegment")),
                F.lit("  ")
            )
        ).otherwise(F.col("CustomerSegment"))
    )

    # 5 invalid risk ratings
    .withColumn(
        "RiskRating",
        F.when(
            F.col("CustomerID").between(
                "CUST000056", "CUST000060"
            ),
            F.lit("Unknown")
        ).otherwise(F.col("RiskRating"))
    )

    # 5 missing first names
    .withColumn(
        "FirstName",
        F.when(
            F.col("CustomerID").between(
                "CUST000061", "CUST000065"
            ),
            F.lit(None).cast("string")
        ).otherwise(F.col("FirstName"))
    )
)

display(df_customers_dirty.orderBy("CustomerID").limit(70))

# COMMAND ----------

df_customer_duplicates = df_customers_dirty.filter(
    F.col("CustomerID").between(
        "CUST000066", "CUST000085"
    )
)

df_customers_raw = df_customers_dirty.unionByName(
    df_customer_duplicates
)

print("Original records:", df_customers.count())
print("Duplicate records added:", df_customer_duplicates.count())
print("Final raw records:", df_customers_raw.count())

# COMMAND ----------

# MAGIC %md
# MAGIC Data quality profiling

# COMMAND ----------

df_customer_quality = df_customers_raw.agg(

    F.count("*").alias("TotalRecords"),

    F.countDistinct("CustomerID").alias("UniqueCustomers"),

    F.count(
        F.when(F.col("Email").isNull(), 1)
    ).alias("MissingEmails"),

    F.count(
        F.when(
            (F.col("Age") < 18) | (F.col("Age") > 80),
            1
        )
    ).alias("InvalidAges"),

    F.count(
        F.when(F.col("City").isNull(), 1)
    ).alias("MissingCities"),

    F.count(
        F.when(
            ~F.col("CustomerSegment").isin(
                "Retail", "Premium", "Business"
            ),
            1
        )
    ).alias("InconsistentSegments"),

    F.count(
        F.when(
            ~F.col("RiskRating").isin(
                "Low", "Medium", "High"
            ),
            1
        )
    ).alias("InvalidRiskRatings"),

    F.count(
        F.when(F.col("FirstName").isNull(), 1)
    ).alias("MissingFirstNames")
)

display(df_customer_quality)

# COMMAND ----------

df_customers_raw.createOrReplaceTempView(
    "Customers_Raw"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalRecords,
# MAGIC     COUNT(DISTINCT CustomerID) AS UniqueCustomers,
# MAGIC
# MAGIC     COUNT(*) - COUNT(DISTINCT CustomerID)
# MAGIC         AS DuplicateRecords,
# MAGIC
# MAGIC     COUNT_IF(Email IS NULL)
# MAGIC         AS MissingEmails,
# MAGIC
# MAGIC     COUNT_IF(Age < 18 OR Age > 80)
# MAGIC         AS InvalidAges,
# MAGIC
# MAGIC     COUNT_IF(City IS NULL)
# MAGIC         AS MissingCities,
# MAGIC
# MAGIC     COUNT_IF(
# MAGIC         CustomerSegment NOT IN (
# MAGIC             'Retail', 'Premium', 'Business'
# MAGIC         )
# MAGIC     ) AS InconsistentSegments,
# MAGIC
# MAGIC     COUNT_IF(
# MAGIC         RiskRating NOT IN ('Low', 'Medium', 'High')
# MAGIC     ) AS InvalidRiskRatings,
# MAGIC
# MAGIC     COUNT_IF(FirstName IS NULL)
# MAGIC         AS MissingFirstNames
# MAGIC
# MAGIC FROM Customers_Raw;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     CustomerID,
# MAGIC     COUNT(*) AS RecordCount
# MAGIC FROM Customers_Raw
# MAGIC GROUP BY CustomerID
# MAGIC HAVING COUNT(*) > 1
# MAGIC ORDER BY CustomerID;

# COMMAND ----------

expected_metrics = {
    "TotalRecords": 1020,
    "UniqueCustomers": 1000,
    "MissingEmails": 15,
    "InvalidAges": 10,
    "MissingCities": 10,
    "InconsistentSegments": 20,
    "InvalidRiskRatings": 5,
    "MissingFirstNames": 5
}

actual_metrics = df_customer_quality.first().asDict()

for metric, expected in expected_metrics.items():

    actual = actual_metrics[metric]

    assert actual == expected, (
        f"{metric}: Expected {expected}, got {actual}"
    )

    print(f"PASS: {metric} = {actual}")

print("\nAll data quality reconciliation checks passed.")

# COMMAND ----------

customer_output_path = (
    f"{SOURCE_PATH}/customers/initial"
)

print(customer_output_path)

# COMMAND ----------

(
    df_customers_raw.write
    .mode("overwrite")
    .option("header", "true")
    .option("dateFormat", "yyyy-MM-dd")
    .csv(customer_output_path)
)

print("Customer CSV data written successfully.")

# COMMAND ----------

display(dbutils.fs.ls(customer_output_path))

# COMMAND ----------

print(
    "DataFrame partitions:",
    df_customers_raw.rdd.getNumPartitions()
)

customer_files = dbutils.fs.ls(customer_output_path)

customer_csv_files = [
    file for file in customer_files
    if file.name.endswith(".csv")
]

print("CSV part files:", len(customer_csv_files))

print(
    "Total CSV size in bytes:",
    sum(file.size for file in customer_csv_files)
)

display(customer_csv_files)

# COMMAND ----------

print(
    dbutils.fs.head(
        customer_csv_files[0].path,
        1500
    )
)

# COMMAND ----------

df_customers_readback = (
    spark.read
    .option("header", "true")
    .option("dateFormat", "yyyy-MM-dd")
    .option("pathGlobFilter", "*.csv")
    .schema(customer_schema)
    .csv(customer_output_path)
)

display(df_customers_readback.limit(10))

# COMMAND ----------

readback_metrics = (
    df_customers_readback.agg(
        F.count("*").alias("TotalRecords"),
        F.countDistinct("CustomerID")
        .alias("UniqueCustomers")
    )
    .first()
)

total_records = readback_metrics["TotalRecords"]
unique_customers = readback_metrics["UniqueCustomers"]

print("Total records:", total_records)
print("Unique customers:", unique_customers)
print("Duplicate records:", total_records - unique_customers)

assert total_records == 1020
assert unique_customers == 1000

print("Customer CSV reconciliation passed.")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalRecords,
# MAGIC     COUNT(DISTINCT CustomerID) AS UniqueCustomers,
# MAGIC     COUNT(*) - COUNT(DISTINCT CustomerID)
# MAGIC         AS DuplicateRecords
# MAGIC FROM read_files(
# MAGIC     '/Volumes/financeflow/raw/source_files/customers/initial/',
# MAGIC     format => 'csv',
# MAGIC     header => true,
# MAGIC     pathGlobFilter => '*.csv',
# MAGIC     schema => '
# MAGIC         CustomerID STRING,
# MAGIC         FirstName STRING,
# MAGIC         LastName STRING,
# MAGIC         Email STRING,
# MAGIC         Age INT,
# MAGIC         City STRING,
# MAGIC         Country STRING,
# MAGIC         CustomerSince DATE,
# MAGIC         CustomerSegment STRING,
# MAGIC         RiskRating STRING,
# MAGIC         CustomerStatus STRING,
# MAGIC         LastUpdated DATE
# MAGIC     '
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalRecords,
# MAGIC     COUNT(DISTINCT CustomerID) AS UniqueCustomers,
# MAGIC     COUNT(*) - COUNT(DISTINCT CustomerID)
# MAGIC         AS DuplicateRecords
# MAGIC FROM read_files(
# MAGIC     '/Volumes/financeflow/raw/source_files/customers/initial/',
# MAGIC     format => 'csv',
# MAGIC     header => true,
# MAGIC     pathGlobFilter => '*.csv',
# MAGIC     schema => '
# MAGIC         CustomerID STRING,
# MAGIC         FirstName STRING,
# MAGIC         LastName STRING,
# MAGIC         Email STRING,
# MAGIC         Age INT,
# MAGIC         City STRING,
# MAGIC         Country STRING,
# MAGIC         CustomerSince DATE,
# MAGIC         CustomerSegment STRING,
# MAGIC         RiskRating STRING,
# MAGIC         CustomerStatus STRING,
# MAGIC         LastUpdated DATE
# MAGIC     '
# MAGIC );

# COMMAND ----------

customer_output_path = (
    "/Volumes/financeflow/raw/source_files/customers/initial"
)

print(customer_output_path)

display(dbutils.fs.ls(customer_output_path))

# COMMAND ----------



# COMMAND ----------

customer_csv_files = [
    file for file in dbutils.fs.ls(customer_output_path)
    if file.name.endswith(".csv")
]

for file in customer_csv_files:
    print(file.name)

print("\nTotal CSV files:", len(customer_csv_files))

# COMMAND ----------

df_customers_readback = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .option("pathGlobFilter", "*.csv")
    .csv(customer_output_path)
)

display(df_customers_readback.limit(10))

# COMMAND ----------

from pyspark.sql import functions as F

display(
    df_customers_readback.agg(
        F.count("*").alias("TotalRecords"),
        F.countDistinct("CustomerID").alias("UniqueCustomers"),
        (
            F.count("*") - F.countDistinct("CustomerID")
        ).alias("DuplicateRecords")
    )
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE VOLUME financeflow.raw.source_files;

# COMMAND ----------

physical_path = (
    "abfss://databricks-training@"
    "yourstorageaccount.dfs.core.windows.net/"
    "financeflow/landing/customers/initial/"
)

display(dbutils.fs.ls(physical_path))

# COMMAND ----------

single_csv_path = (
    "/Volumes/financeflow/raw/source_files/"
    "_training/customer_single_csv"
)

dbutils.fs.mkdirs(single_csv_path)

print(single_csv_path)

# COMMAND ----------

print(
    "Current partitions:",
    df_customers_readback.rdd.getNumPartitions()
)

# COMMAND ----------

df_customers_single = df_customers_readback.coalesce(1)

print(
    "Partitions after coalesce:",
    df_customers_single.rdd.getNumPartitions()
)

# COMMAND ----------

(
    df_customers_single.write
    .mode("overwrite")
    .option("header", "true")
    .option("dateFormat", "yyyy-MM-dd")
    .csv(single_csv_path)
)

print("Single CSV write completed.")

# COMMAND ----------

df_single_readback = (
    spark.read
    .option("header", "true")
    .csv(single_csv_path)
)

total_records = df_single_readback.count()

print("Total records:", total_records)

assert total_records == 1020

print("Record reconciliation passed.")

# COMMAND ----------

single_csv_files = [
    file for file in dbutils.fs.ls(single_csv_path)
    if file.name.endswith(".csv")
]

assert len(single_csv_files) == 1

source_file = single_csv_files[0].path

print("Source file:", source_file)

# COMMAND ----------

destination_file = f"{single_csv_path}/customers.csv"

print("Destination:", destination_file)

# COMMAND ----------

if single_csv_files[0].name != "customers.csv":

    result = dbutils.fs.mv(
        source_file,
        destination_file
    )

    assert result, "File rename failed."

    print("File renamed successfully.")

else:
    print("File already has the correct name.")

# COMMAND ----------

display(dbutils.fs.ls(single_csv_path))

# COMMAND ----------

single_csv_path = (
    "/Volumes/financeflow/raw/source_files/"
    "_training/customer_single_csv"
)

display(dbutils.fs.ls(single_csv_path))

# COMMAND ----------

single_csv_files = [
    file for file in dbutils.fs.ls(single_csv_path)
    if file.name.endswith(".csv")
]

assert len(single_csv_files) == 1

source_file = single_csv_files[0].path

destination_file = f"{single_csv_path}/customers.csv"

print("Source:", source_file)
print("Destination:", destination_file)

# COMMAND ----------

if single_csv_files[0].name != "customers.csv":

    result = dbutils.fs.mv(
        source_file,
        destination_file
    )

    assert result, "File rename failed."

    print("File renamed successfully.")

else:
    print("File already has the correct name.")

# COMMAND ----------

display(dbutils.fs.ls(single_csv_path))

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalRecords,
# MAGIC     COUNT(DISTINCT CustomerID) AS UniqueCustomers,
# MAGIC     COUNT(*) - COUNT(DISTINCT CustomerID)
# MAGIC         AS DuplicateRecords
# MAGIC FROM read_files(
# MAGIC     '/Volumes/financeflow/raw/source_files/_training/customer_single_csv/customers.csv',
# MAGIC     format => 'csv',
# MAGIC     header => true
# MAGIC );