# Databricks notebook source
# MAGIC %md
# MAGIC Import project configuration
# MAGIC

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Import reusable quality utilities

# COMMAND ----------

# MAGIC %run ../00_Configuration/02_Data_Quality_Utilities

# COMMAND ----------

# MAGIC %md
# MAGIC Configure Table names

# COMMAND ----------

branch_bronze_table = (
    f"{CATALOG_NAME}.{BRONZE_SCHEMA}.branches"
)

branch_silver_table = (
    f"{CATALOG_NAME}.{SILVER_SCHEMA}.branches"
)

branch_rejected_table = (
    f"{CATALOG_NAME}.{SILVER_SCHEMA}.branches_rejected"
)

branch_duplicate_table = (
    f"{CATALOG_NAME}.{SILVER_SCHEMA}.branches_duplicates"
)

print("Bronze:", branch_bronze_table)
print("Silver:", branch_silver_table)
print("Rejected:", branch_rejected_table)
print("Duplicates:", branch_duplicate_table)

# COMMAND ----------

# MAGIC %md
# MAGIC Read Bronze branch data

# COMMAND ----------

df_branches_bronze = spark.table(
    branch_bronze_table
)

display(df_branches_bronze)

df_branches_bronze.printSchema()

print(
    "Total branch records:",
    df_branches_bronze.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Profiling branch Data

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalRecords,
# MAGIC
# MAGIC     COUNT(DISTINCT BranchID)
# MAGIC         AS UniqueBranches,
# MAGIC
# MAGIC     COUNT(DISTINCT SortCode)
# MAGIC         AS UniqueSortCodes,
# MAGIC
# MAGIC     COUNT(DISTINCT City)
# MAGIC         AS TotalCities,
# MAGIC
# MAGIC     COUNT(DISTINCT Region)
# MAGIC         AS TotalRegions,
# MAGIC
# MAGIC     COUNT_IF(
# MAGIC         BranchID IS NULL OR TRIM(BranchID) = ''
# MAGIC     ) AS MissingBranchID,
# MAGIC
# MAGIC     COUNT_IF(
# MAGIC         SortCode IS NULL OR TRIM(SortCode) = ''
# MAGIC     ) AS MissingSortCode,
# MAGIC
# MAGIC     COUNT_IF(
# MAGIC         _rescued_data IS NOT NULL
# MAGIC     ) AS RescuedRecords
# MAGIC
# MAGIC FROM financeflow.bronze.branches;

# COMMAND ----------

# MAGIC %md
# MAGIC Analyse geographical distribution

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     Region,
# MAGIC     COUNT(*) AS TotalBranches
# MAGIC FROM financeflow.bronze.branches
# MAGIC GROUP BY Region
# MAGIC ORDER BY TotalBranches DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Convert branch data type

# COMMAND ----------

df_branches_typed = (
    df_branches_bronze

    .withColumn(
        "OpeningDate",
        F.expr("TRY_CAST(OpeningDate AS DATE)")
    )

    .withColumn(
        "EmployeeCount",
        F.expr("TRY_CAST(EmployeeCount AS INT)")
    )

    .withColumn(
        "LastUpdated",
        F.expr("TRY_CAST(LastUpdated AS DATE)")
    )
)

df_branches_typed.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Standardise branch data

# COMMAND ----------

df_branches_standardised = (
    df_branches_typed

    .withColumn(
        "BranchID",
        standardise_text("BranchID")
    )

    .withColumn(
        "BranchName",
        standardise_name("BranchName")
    )

    .withColumn(
        "SortCode",
        F.trim(F.col("SortCode"))
    )

    .withColumn(
        "City",
        standardise_name("City")
    )

    .withColumn(
        "Region",
        standardise_text("Region")
    )

    .withColumn(
        "Country",
        standardise_text("Country")
    )

    .withColumn(
        "BranchType",
        standardise_text("BranchType")
    )

    .withColumn(
        "BranchStatus",
        standardise_text("BranchStatus")
    )
)

display(df_branches_standardised)

# COMMAND ----------

# MAGIC %md
# MAGIC Verify Statndardised value

# COMMAND ----------

for column_name in [
    "Region",
    "Country",
    "BranchType",
    "BranchStatus"
]:

    print(f"Distinct values: {column_name}")

    display(
        df_branches_standardised
        .groupBy(column_name)
        .count()
        .orderBy(F.col("count").desc())
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Identify Duplicate branches

# COMMAND ----------

display(
    df_branches_standardised
    .groupBy("BranchID")
    .count()
    .filter(F.col("count") > 1)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Apply Window-based deduplication

# COMMAND ----------

branch_window = (
    Window
    .partitionBy("BranchID")
    .orderBy(
        F.col("LastUpdated").desc_nulls_last(),
        F.col("_bronze_ingested_at").desc(),
        F.col("_source_file_path").asc()
    )
)

df_branches_ranked = (
    df_branches_standardised
    .withColumn(
        "RowNumber",
        F.row_number().over(branch_window)
    )
)

df_branches_deduplicated = (
    df_branches_ranked
    .filter(
        (F.col("RowNumber") == 1) |
        is_missing("BranchID")
    )
    .drop("RowNumber")
)

df_branches_duplicates = (
    df_branches_ranked
    .filter(
        (F.col("RowNumber") > 1) &
        (~is_missing("BranchID"))
    )
    .withColumn(
        "DuplicateReason",
        F.lit("DUPLICATE_BRANCH_ID")
    )
)

print(
    "Deduplicated branches:",
    df_branches_deduplicated.count()
)

print(
    "Duplicate branches:",
    df_branches_duplicates.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Test Regex with sample data to enable us filter incorrect sort code

# COMMAND ----------

sort_code_samples = [
    ("00-00-01",),
    ("12-34-56",),
    ("123456",),
    ("AB-CD-EF",),
    ("12-345-6",),
    ("1-23-45",),
    (None,)
]

df_sort_code_test = spark.createDataFrame(
    sort_code_samples,
    ["SortCode"]
)

sort_code_pattern = r"^[0-9]{2}-[0-9]{2}-[0-9]{2}$"

display(
    df_sort_code_test.withColumn(
        "IsValidSortCode",
        F.coalesce(
            F.col("SortCode").rlike(sort_code_pattern),
            F.lit(False)
        )
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate Actual Branch sort Code

# COMMAND ----------

display(
    df_branches_deduplicated
    .withColumn(
        "IsValidSortCode",
        F.coalesce(
            F.col("SortCode").rlike(sort_code_pattern),
            F.lit(False)
        )
    )
    .groupBy("IsValidSortCode")
    .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Sql version

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     SortCode,
# MAGIC     CASE
# MAGIC         WHEN TRIM(SortCode) RLIKE
# MAGIC             '^[0-9]{2}-[0-9]{2}-[0-9]{2}$'
# MAGIC         THEN 'VALID'
# MAGIC         ELSE 'INVALID'
# MAGIC     END AS SortCodeStatus
# MAGIC FROM financeflow.bronze.branches;

# COMMAND ----------

# MAGIC %md
# MAGIC Branch business rule validation
# MAGIC
# MAGIC Check sort code uniqueness based on branch

# COMMAND ----------

sort_code_window = Window.partitionBy("SortCode")

df_branches_prepared = (
    df_branches_deduplicated
    .withColumn(
        "SortCodeOccurrences",
        F.count("*").over(sort_code_window)
    )
)

display(
    df_branches_prepared.select(
        "BranchID",
        "BranchName",
        "SortCode",
        "SortCodeOccurrences"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Branch quality Rule

# COMMAND ----------

valid_regions = [
    "CENTRAL SCOTLAND",
    "EAST MIDLANDS",
    "EAST SCOTLAND",
    "GREATER LONDON",
    "NORTH EAST",
    "NORTH EAST SCOTLAND",
    "NORTH WEST",
    "NORTHERN IRELAND",
    "SOUTH WALES",
    "SOUTH WEST",
    "WEST MIDLANDS",
    "YORKSHIRE"
]

branch_quality_rules = {

    "MISSING_BRANCH_ID":
        is_missing("BranchID"),

    "MISSING_BRANCH_NAME":
        is_missing("BranchName"),

    "INVALID_SORT_CODE":
        is_missing("SortCode") |
        (~F.col("SortCode").rlike(sort_code_pattern)),

    "DUPLICATE_SORT_CODE":
        F.col("SortCodeOccurrences") > 1,

    "MISSING_CITY":
        is_missing("City"),

    "INVALID_REGION":
    is_missing("Region") |
    (~F.col("Region").isin(valid_regions
        )),

    "MISSING_COUNTRY":
        is_missing("Country"),

    "INVALID_BRANCH_TYPE":
        is_missing("BranchType") |
        (~F.col("BranchType").isin(
            "HIGH STREET",
            "REGIONAL",
            "FLAGSHIP",
            "DIGITAL HUB"
        )),

    "INVALID_BRANCH_STATUS":
        is_missing("BranchStatus") |
        (~F.col("BranchStatus").isin(
            "ACTIVE",
            "TEMPORARILY CLOSED"
        )),

    "INVALID_EMPLOYEE_COUNT":
        F.col("EmployeeCount").isNull() |
        (F.col("EmployeeCount") < 0),

    "INVALID_OPENING_DATE":
        F.col("OpeningDate").isNull() |
        (F.col("OpeningDate") > F.current_date()),

    "INVALID_LAST_UPDATED":
        F.col("LastUpdated").isNull() |
        (F.col("LastUpdated") < F.col("OpeningDate")) |
        (F.col("LastUpdated") > F.current_date()),

    "RESCUED_SOURCE_DATA":
        F.col("_rescued_data").isNotNull()
}

print(
    "Total branch validation rules:",
    len(branch_quality_rules)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Apply reusable quality Validation

# COMMAND ----------

df_branches_validated = apply_quality_rules(
    df_branches_prepared,
    branch_quality_rules
)

display(
    df_branches_validated.select(
        "BranchID",
        "BranchName",
        "SortCode",
        "Region",
        "BranchStatus",
        "RejectionReasons",
        "DataQualityStatus"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Sepearte clean and rejected record

# COMMAND ----------

df_branches_clean, df_branches_rejected = (
    split_quality_records(
        df_branches_validated
    )
)

print(
    "Clean branches:",
    df_branches_clean.count()
)

print(
    "Rejected branches:",
    df_branches_rejected.count()
)

# COMMAND ----------

display(
    df_branches_rejected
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

# COMMAND ----------

display(
    df_branches_standardised
    .groupBy("Region")
    .agg(
        F.count("*").alias("TotalBranches")
    )
    .orderBy("Region")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Reconcile branch quality result

# COMMAND ----------

branch_quality_audit = reconcile_quality(
    "Branches",
    df_branches_deduplicated,
    df_branches_clean,
    df_branches_rejected
)

display(
    spark.createDataFrame(
        [branch_quality_audit]
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Automated Validation

# COMMAND ----------

bronze_branch_count = df_branches_bronze.count()

clean_branch_count = df_branches_clean.count()

rejected_branch_count = df_branches_rejected.count()

duplicate_branch_count = df_branches_duplicates.count()

difference = (
    bronze_branch_count
    - clean_branch_count
    - rejected_branch_count
    - duplicate_branch_count
)

assert bronze_branch_count == 30
assert clean_branch_count == 30
assert rejected_branch_count == 0
assert duplicate_branch_count == 0
assert difference == 0

assert (
    df_branches_clean
    .select("BranchID")
    .distinct().count() == 30
)

assert (
    df_branches_clean
    .select("SortCode")
    .distinct().count() == 30
)

print("BRANCH QUALITY VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist branch Silver Delta tables

# COMMAND ----------

# MAGIC %md
# MAGIC Save clean branches

# COMMAND ----------

(
    df_branches_clean.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(branch_silver_table)
)

print("Clean branch table saved successfully.")

# COMMAND ----------

# MAGIC %md
# MAGIC Save rejected branches

# COMMAND ----------

(
    df_branches_rejected.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(branch_rejected_table)
)

print("Rejected branch table saved successfully.")

# COMMAND ----------

# MAGIC %md
# MAGIC Save duplicate branches

# COMMAND ----------

(
    df_branches_duplicates.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(branch_duplicate_table)
)

print("Duplicate branch table saved successfully.")

# COMMAND ----------

# MAGIC %md
# MAGIC Verify silver table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TABLES IN financeflow.silver;

# COMMAND ----------

# MAGIC %md
# MAGIC verify persistent record count

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     'Bronze Branches' AS Dataset,
# MAGIC     COUNT(*) AS TotalRecords
# MAGIC FROM financeflow.bronze.branches
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Silver Clean Branches',
# MAGIC     COUNT(*)
# MAGIC FROM financeflow.silver.branches
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Rejected Branches',
# MAGIC     COUNT(*)
# MAGIC FROM financeflow.silver.branches_rejected
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'Duplicate Branches',
# MAGIC     COUNT(*)
# MAGIC FROM financeflow.silver.branches_duplicates;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     Region,
# MAGIC     COUNT(*) AS TotalBranches,
# MAGIC     SUM(EmployeeCount) AS TotalEmployees,
# MAGIC     ROUND(AVG(EmployeeCount), 2)
# MAGIC         AS AverageEmployees
# MAGIC FROM financeflow.silver.branches
# MAGIC GROUP BY Region
# MAGIC ORDER BY TotalBranches DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE DETAIL financeflow.silver.branches;

# COMMAND ----------

# MAGIC %md
# MAGIC Automated persistent Validation

# COMMAND ----------

df_saved_branches = spark.table(
    branch_silver_table
)

df_saved_branch_rejected = spark.table(
    branch_rejected_table
)

df_saved_branch_duplicates = spark.table(
    branch_duplicate_table
)

assert df_saved_branches.count() == 30

assert df_saved_branch_rejected.count() == 0

assert df_saved_branch_duplicates.count() == 0

assert (
    df_saved_branches
    .select("BranchID")
    .distinct().count() == 30
)

assert (
    df_saved_branches
    .select("SortCode")
    .distinct().count() == 30
)

assert (
    df_saved_branches.filter(
        F.col("DataQualityStatus") != "PASSED"
    ).count() == 0
)

print("BRANCH SILVER PERSISTENCE: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Verify Delta History

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE HISTORY financeflow.silver.branches;