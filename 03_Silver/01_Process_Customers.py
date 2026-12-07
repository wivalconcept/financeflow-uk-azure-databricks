# Databricks notebook source
# MAGIC %md
# MAGIC Import Project Configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Import Data Quality Utilities

# COMMAND ----------

# MAGIC %run ../00_Configuration/02_Data_Quality_Utilities

# COMMAND ----------

# MAGIC %md
# MAGIC Let's verify imported functions

# COMMAND ----------

print("Standardisation:", callable(standardise_text))
print("Name formatting:", callable(standardise_name))
print("Missing values:", callable(is_missing))
print("Quality rules:", callable(apply_quality_rules))
print("Quarantine:", callable(split_quality_records))
print("Reconciliation:", callable(reconcile_quality))

# COMMAND ----------

# MAGIC %md
# MAGIC Configure Customer table name

# COMMAND ----------

customer_bronze_table = (
    f"{CATALOG_NAME}.{BRONZE_SCHEMA}.customers"
)

customer_silver_table = (
    f"{CATALOG_NAME}.{SILVER_SCHEMA}.customers"
)

customer_rejected_table = (
    f"{CATALOG_NAME}.{SILVER_SCHEMA}.customers_rejected"
)

print("Source:", customer_bronze_table)
print("Silver:", customer_silver_table)
print("Quarantine:", customer_rejected_table)

# COMMAND ----------

# MAGIC %md
# MAGIC Let's read Bronze Customer Data

# COMMAND ----------

df_customers_bronze = spark.table(
    customer_bronze_table
)

display(df_customers_bronze.limit(20))

df_customers_bronze.printSchema()

print(
    "Bronze records:",
    df_customers_bronze.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Let's profile for data quality issues

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalRecords,
# MAGIC
# MAGIC     COUNT(DISTINCT CustomerID)
# MAGIC         AS UniqueCustomers,
# MAGIC
# MAGIC     COUNT(*) - COUNT(DISTINCT CustomerID)
# MAGIC         AS DuplicateRecords,
# MAGIC
# MAGIC     COUNT_IF(Email IS NULL OR TRIM(Email) = '')
# MAGIC         AS MissingEmail,
# MAGIC
# MAGIC     COUNT_IF(TRY_CAST(Age AS INT) < 18)
# MAGIC         AS InvalidAge,
# MAGIC
# MAGIC     COUNT_IF(City IS NULL OR TRIM(City) = '')
# MAGIC         AS MissingCity,
# MAGIC
# MAGIC     COUNT_IF(CustomerSegment <> TRIM(CustomerSegment))
# MAGIC         AS UnstandardisedSegment,
# MAGIC
# MAGIC     COUNT_IF(UPPER(TRIM(RiskRating)) = 'UNKNOWN')
# MAGIC         AS InvalidRiskRating,
# MAGIC
# MAGIC     COUNT_IF(FirstName IS NULL OR TRIM(FirstName) = '')
# MAGIC         AS MissingFirstName
# MAGIC
# MAGIC FROM financeflow.bronze.customers;

# COMMAND ----------

# MAGIC %md
# MAGIC Convert Data types

# COMMAND ----------

df_customers_typed = (
    df_customers_bronze

    .withColumn(
        "Age",
        F.expr("TRY_CAST(Age AS INT)")
    )

    .withColumn(
        "CustomerSince",
        F.expr("TRY_CAST(CustomerSince AS DATE)")
    )

    .withColumn(
        "LastUpdated",
        F.expr("TRY_CAST(LastUpdated AS DATE)")
    )
)

df_customers_typed.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Let's apply our reuseable standardisation function we imported

# COMMAND ----------

df_customers_standardised = (
    df_customers_typed

    .withColumn(
        "CustomerID",
        standardise_text("CustomerID")
    )

    .withColumn(
        "FirstName",
        standardise_name("FirstName")
    )

    .withColumn(
        "LastName",
        standardise_name("LastName")
    )

    .withColumn(
        "Email",
        F.lower(F.trim(F.col("Email")))
    )

    .withColumn(
        "City",
        F.when(
            is_missing("City"),
            F.lit("UNKNOWN")
        ).otherwise(
            standardise_name("City")
        )
    )

    .withColumn(
        "Country",
        standardise_name("Country")
    )

    .withColumn(
        "CustomerSegment",
        standardise_text("CustomerSegment")
    )

    .withColumn(
        "RiskRating",
        standardise_text("RiskRating")
    )

    .withColumn(
        "CustomerStatus",
        standardise_text("CustomerStatus")
    )
)

display(df_customers_standardised.limit(30))

# COMMAND ----------

# MAGIC %md
# MAGIC Let's create a non critical data quality flag

# COMMAND ----------

df_customers_flagged = (
    df_customers_standardised

    .withColumn(
        "EmailMissingFlag",
        F.when(
            is_missing("Email"), 1
        ).otherwise(0)
    )

    .withColumn(
        "CityMissingFlag",
        F.when(
            F.col("City") == "UNKNOWN", 1
        ).otherwise(0)
    )

    .withColumn(
        "RequiresReview",
        F.when(
            (F.col("EmailMissingFlag") == 1) |
            (F.col("CityMissingFlag") == 1),
            F.lit(True)
        ).otherwise(F.lit(False))
    )
)

display(
    df_customers_flagged.filter(
        F.col("RequiresReview") == True
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Let's validate Standadisation result

# COMMAND ----------

display(
    df_customers_flagged.agg(

        F.count("*").alias("TotalRecords"),

        F.sum("EmailMissingFlag").alias(
            "MissingEmail"
        ),

        F.sum("CityMissingFlag").alias(
            "MissingCity"
        ),

        F.count(
            F.when(
                F.col("RequiresReview") == True, 1
            )
        ).alias("RequiresReview"),

        F.count(
            F.when(
                F.col("CustomerSegment") !=
                F.upper(F.trim(F.col("CustomerSegment"))),
                1
            )
        ).alias("UnstandardisedSegments")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Let's identify duplicate customers

# COMMAND ----------

df_customer_duplicates = (
    df_customers_flagged
    .groupBy("CustomerID")
    .agg(
        F.count("*").alias("RecordCount")
    )
    .filter(F.col("RecordCount") > 1)
)

display(
    df_customer_duplicates.orderBy("CustomerID")
)

print(
    "Customers with duplicates:",
    df_customer_duplicates.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Define window function specification

# COMMAND ----------

from pyspark.sql.window import Window

customer_window = (
    Window
    .partitionBy("CustomerID")
    .orderBy(
        F.col("LastUpdated").desc_nulls_last(),
        F.col("_bronze_ingested_at").desc(),
        F.col("_source_file_path").asc()
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Let's assign row_number to duplicates

# COMMAND ----------

df_customers_ranked = (
    df_customers_flagged
    .withColumn(
        "RowNumber",
        F.row_number().over(customer_window)
    )
)

display(
    df_customers_ranked
    .filter(
        F.col("CustomerID").isin(
            "CUST000066",
            "CUST000067",
            "CUST000068"
        )
    )
    .orderBy("CustomerID", "RowNumber")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Let's seperate unique customers

# COMMAND ----------

df_customers_deduplicated = (
    df_customers_ranked
    .filter(
        (F.col("RowNumber") == 1) |
        is_missing("CustomerID")
    )
    .drop("RowNumber")
)

df_customers_duplicate_records = (
    df_customers_ranked
    .filter(
        (F.col("RowNumber") > 1) &
        (~is_missing("CustomerID"))
    )
    .withColumn(
        "DuplicateReason",
        F.lit("DUPLICATE_CUSTOMER_ID")
    )
)

print(
    "Records after deduplication:",
    df_customers_deduplicated.count()
)

print(
    "Duplicate records removed:",
    df_customers_duplicate_records.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Let's check removed duplicate

# COMMAND ----------

display(
    df_customers_duplicate_records.select(
        "CustomerID",
        "FirstName",
        "LastName",
        "LastUpdated",
        "RowNumber",
        "DuplicateReason",
        "_source_file_name"
    ).orderBy("CustomerID")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Let's register our standardised DataFrame as a temporary view

# COMMAND ----------

df_customers_flagged.createOrReplaceTempView(
    "Customers_Standardised"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC WITH RankedCustomers AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         *,
# MAGIC         ROW_NUMBER() OVER (
# MAGIC             PARTITION BY CustomerID
# MAGIC             ORDER BY
# MAGIC                 LastUpdated DESC NULLS LAST,
# MAGIC                 _bronze_ingested_at DESC,
# MAGIC                 _source_file_path ASC
# MAGIC         ) AS RowNumber
# MAGIC
# MAGIC     FROM Customers_Standardised
# MAGIC )
# MAGIC
# MAGIC SELECT *
# MAGIC FROM RankedCustomers
# MAGIC WHERE RowNumber = 1
# MAGIC    OR CustomerID IS NULL
# MAGIC    OR TRIM(CustomerID) = '';

# COMMAND ----------

# MAGIC %md
# MAGIC Automated deduplication reconciliation

# COMMAND ----------

bronze_count = df_customers_bronze.count()

deduplicated_count = (
    df_customers_deduplicated.count()
)

duplicate_count = (
    df_customers_duplicate_records.count()
)

difference = (
    bronze_count
    - deduplicated_count
    - duplicate_count
)

print("Bronze records:", bronze_count)
print("Deduplicated records:", deduplicated_count)
print("Duplicates removed:", duplicate_count)
print("Reconciliation difference:", difference)

assert bronze_count == 1020
assert deduplicated_count == 1000
assert duplicate_count == 20
assert difference == 0

assert (
    df_customers_deduplicated
    .select("CustomerID")
    .distinct()
    .count() == 1000
)

print("CUSTOMER DEDUPLICATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Customer business rule validation
# MAGIC
# MAGIC Let's apply our reusable data quality framework to the 1,000 deduplicated customer records.

# COMMAND ----------

customer_quality_rules = {

    "MISSING_CUSTOMER_ID":
        is_missing("CustomerID"),

    "MISSING_FIRST_NAME":
        is_missing("FirstName"),

    "MISSING_LAST_NAME":
        is_missing("LastName"),

    "INVALID_AGE":
        F.col("Age").isNull() |
        (~F.col("Age").between(18, 120)),

    "INVALID_RISK_RATING":
        is_missing("RiskRating") |
        (~F.col("RiskRating").isin(
            "LOW", "MEDIUM", "HIGH"
        )),

    "INVALID_CUSTOMER_SEGMENT":
        is_missing("CustomerSegment") |
        (~F.col("CustomerSegment").isin(
            "RETAIL", "PREMIUM", "BUSINESS"
        )),

    "INVALID_CUSTOMER_STATUS":
        is_missing("CustomerStatus") |
        (~F.col("CustomerStatus").isin(
            "ACTIVE", "INACTIVE", "SUSPENDED"
        )),

    "INVALID_CUSTOMER_SINCE":
        F.col("CustomerSince").isNull() |
        (F.col("CustomerSince") > F.current_date()),

    "INVALID_LAST_UPDATED":
        F.col("LastUpdated").isNull() |
        (F.col("LastUpdated") < F.col("CustomerSince")) |
        (F.col("LastUpdated") > F.current_date()),

    "RESCUED_SOURCE_DATA":
        F.col("_rescued_data").isNotNull()
}

print(
    "Total validation rules:",
    len(customer_quality_rules)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Let's apply our reuseable validation function

# COMMAND ----------

df_customers_validated = apply_quality_rules(
    df_customers_deduplicated,
    customer_quality_rules
)

display(
    df_customers_validated.select(
        "CustomerID",
        "FirstName",
        "Age",
        "RiskRating",
        "RejectionReasons",
        "DataQualityStatus",
        "RequiresReview",
        "_silver_processed_at"
    ).orderBy("CustomerID")
)

# COMMAND ----------

display(
    df_customers_validated
    .groupBy("DataQualityStatus")
    .agg(
        F.count("*").alias("TotalRecords")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Quarantine processing
# MAGIC
# MAGIC Let's seperate clean and rejected customers

# COMMAND ----------

df_customers_clean, df_customers_rejected = (
    split_quality_records(
        df_customers_validated
    )
)

print(
    "Clean customers:",
    df_customers_clean.count()
)

print(
    "Rejected customers:",
    df_customers_rejected.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Let's inspect quarantined records

# COMMAND ----------

display(
    df_customers_rejected.select(
        "CustomerID",
        "FirstName",
        "LastName",
        "Age",
        "RiskRating",
        "RejectionReasons",
        "DataQualityStatus",
        "_source_file_name",
        "_silver_processed_at"
    ).orderBy("CustomerID")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Analyse Rejection reasons

# COMMAND ----------

df_customer_rejection_summary = (
    df_customers_rejected
    .select(
        F.explode("RejectionReasons")
        .alias("RejectionReason")
    )
    .groupBy("RejectionReason")
    .agg(
        F.count("*").alias("TotalOccurrences")
    )
    .orderBy(
        F.col("TotalOccurrences").desc()
    )
)

display(df_customer_rejection_summary)

# COMMAND ----------

# MAGIC %md
# MAGIC Verify non critical quality Flags

# COMMAND ----------

display(
    df_customers_clean.agg(

        F.count("*").alias("CleanCustomers"),

        F.sum("EmailMissingFlag")
        .alias("MissingEmail"),

        F.sum("CityMissingFlag")
        .alias("MissingCity"),

        F.count(
            F.when(
                F.col("RequiresReview") == True,
                1
            )
        ).alias("RequiresReview"),

        F.count(
            F.when(
                F.col("RequiresReview") == False,
                1
            )
        ).alias("NoReviewRequired")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Register Temporary view

# COMMAND ----------

df_customers_validated.createOrReplaceTempView(
    "Customers_Validated"
)

df_customers_clean.createOrReplaceTempView(
    "Customers_Clean"
)

df_customers_rejected.createOrReplaceTempView(
    "Customers_Rejected"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     DataQualityStatus,
# MAGIC     RequiresReview,
# MAGIC     COUNT(*) AS TotalCustomers
# MAGIC FROM Customers_Validated
# MAGIC GROUP BY
# MAGIC     DataQualityStatus,
# MAGIC     RequiresReview
# MAGIC ORDER BY DataQualityStatus, RequiresReview;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     RejectionReason,
# MAGIC     COUNT(*) AS TotalOccurrences
# MAGIC FROM Customers_Rejected
# MAGIC LATERAL VIEW EXPLODE(RejectionReasons) r
# MAGIC AS RejectionReason
# MAGIC GROUP BY RejectionReason
# MAGIC ORDER BY TotalOccurrences DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Apply reuseable reconcilliation function

# COMMAND ----------

customer_quality_audit = reconcile_quality(
    "Customers",
    df_customers_deduplicated,
    df_customers_clean,
    df_customers_rejected
)

display(
    spark.createDataFrame(
        [customer_quality_audit]
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Full bronze to silver reconcilliation

# COMMAND ----------

bronze_count = df_customers_bronze.count()

clean_count = df_customers_clean.count()

rejected_count = df_customers_rejected.count()

duplicate_count = (
    df_customers_duplicate_records.count()
)

difference = (
    bronze_count
    - clean_count
    - rejected_count
    - duplicate_count
)

print("Bronze records:", bronze_count)
print("Clean records:", clean_count)
print("Rejected records:", rejected_count)
print("Duplicates removed:", duplicate_count)
print("Reconciliation difference:", difference)

assert bronze_count == 1020
assert clean_count == 980
assert rejected_count == 20
assert duplicate_count == 20
assert difference == 0

assert (
    df_customers_clean
    .select("CustomerID")
    .distinct().count() == clean_count
)

print("CUSTOMER QUALITY VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist Records

# COMMAND ----------

customer_duplicate_table = (
    f"{CATALOG_NAME}.{SILVER_SCHEMA}"
    ".customers_duplicates"
)

print("Clean table:", customer_silver_table)
print("Rejected table:", customer_rejected_table)
print("Duplicate table:", customer_duplicate_table)

# COMMAND ----------

# MAGIC %md
# MAGIC Save Clean Customers

# COMMAND ----------

(
    df_customers_clean.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(customer_silver_table)
)

print("Clean customer table saved successfully.")

# COMMAND ----------

# MAGIC %md
# MAGIC Save rejected customers

# COMMAND ----------

(
    df_customers_rejected.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(customer_rejected_table)
)

print("Rejected customer table saved successfully.")

# COMMAND ----------

# MAGIC %md
# MAGIC Save duplicate customers table

# COMMAND ----------

(
    df_customers_duplicate_records.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(customer_duplicate_table)
)

print("Duplicate customer table saved successfully.")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TABLES IN financeflow.silver;

# COMMAND ----------

temporary_views = [
    "customers_clean",
    "customers_rejected",
    "customers_standardised",
    "customers_validated"
]

for view_name in temporary_views:
    spark.catalog.dropTempView(view_name)
    print(f"Temporary view removed: {view_name}")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TABLES IN financeflow.silver;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT COUNT(*) AS RejectedCustomers
# MAGIC FROM financeflow.silver.customers_rejected;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     'Bronze Customers' AS Dataset,
# MAGIC     COUNT(*) AS TotalRecords
# MAGIC FROM financeflow.bronze.customers
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Silver Clean Customers',
# MAGIC     COUNT(*)
# MAGIC FROM financeflow.silver.customers
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Rejected Customers',
# MAGIC     COUNT(*)
# MAGIC FROM financeflow.silver.customers_rejected
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Duplicate Customers',
# MAGIC     COUNT(*)
# MAGIC FROM financeflow.silver.customers_duplicates;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE TABLE financeflow.silver.customers;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE DETAIL financeflow.silver.customers;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     CustomerSegment,
# MAGIC     COUNT(*) AS TotalCustomers,
# MAGIC     ROUND(AVG(Age), 2) AS AverageAge,
# MAGIC     COUNT_IF(RequiresReview = TRUE)
# MAGIC         AS RequiresReview
# MAGIC FROM financeflow.silver.customers
# MAGIC GROUP BY CustomerSegment
# MAGIC ORDER BY TotalCustomers DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     RiskRating,
# MAGIC     COUNT(*) AS TotalCustomers,
# MAGIC     ROUND(
# MAGIC         COUNT(*) * 100.0 /
# MAGIC         SUM(COUNT(*)) OVER (),
# MAGIC         2
# MAGIC     ) AS Percentage
# MAGIC FROM financeflow.silver.customers
# MAGIC GROUP BY RiskRating
# MAGIC ORDER BY TotalCustomers DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Automate Persistent Table Validation

# COMMAND ----------

df_saved_customers = spark.table(
    customer_silver_table
)

df_saved_rejected = spark.table(
    customer_rejected_table
)

df_saved_duplicates = spark.table(
    customer_duplicate_table
)

saved_clean_count = df_saved_customers.count()

saved_rejected_count = df_saved_rejected.count()

saved_duplicate_count = df_saved_duplicates.count()

assert saved_clean_count == 980
assert saved_rejected_count == 20
assert saved_duplicate_count == 20

assert (
    saved_clean_count
    + saved_rejected_count
    + saved_duplicate_count
    == 1020
)

assert (
    df_saved_customers
    .select("CustomerID")
    .distinct().count() == 980
)

assert (
    df_saved_customers.filter(
        F.col("DataQualityStatus") != "PASSED"
    ).count() == 0
)

assert (
    df_saved_rejected.filter(
        F.col("DataQualityStatus") != "REJECTED"
    ).count() == 0
)

print("CUSTOMER SILVER PERSISTENCE: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Verify Customer table History

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE HISTORY financeflow.silver.customers;