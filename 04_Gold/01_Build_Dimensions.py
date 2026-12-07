# Databricks notebook source
# MAGIC %md
# MAGIC Load Gold Configuration
# MAGIC

# COMMAND ----------

# MAGIC %run ./00_Gold_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Build Date dimension

# COMMAND ----------

df_dim_date = (
    spark.sql("""
        SELECT explode(
            sequence(
                DATE '2025-01-01',
                DATE '2027-12-31',
                INTERVAL 1 DAY
            )
        ) AS FullDate
    """)
    .withColumn(
        "DateKey",
        F.date_format("FullDate", "yyyyMMdd").cast("int")
    )
    .withColumn("Year", F.year("FullDate"))
    .withColumn("Quarter", F.quarter("FullDate"))
    .withColumn("MonthNumber", F.month("FullDate"))
    .withColumn("MonthName", F.date_format("FullDate", "MMMM"))
    .withColumn("YearMonth", F.date_format("FullDate", "yyyy-MM"))
    .withColumn("DayOfMonth", F.dayofmonth("FullDate"))
    .withColumn("DayName", F.date_format("FullDate", "EEEE"))
    .withColumn("WeekOfYear", F.weekofyear("FullDate"))
    .withColumn(
        "IsWeekend",
        F.dayofweek("FullDate").isin(1, 7)
    )
)

display(df_dim_date.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC Build the customer dimension (SCD Type 2)

# COMMAND ----------

df_dim_customer = (
    spark.table(f"{CATALOG_NAME}.silver.customers_history")
    .select(
        "CustomerKey",
        "CustomerID",
        "Age",
        "City",
        "Country",
        "CustomerSince",
        "CustomerSegment",
        "RiskRating",
        "CustomerStatus",
        "EffectiveFrom",
        "EffectiveTo",
        "IsCurrent"
    )
)

# Create an unknown customer dimension member
unknown_values = {
    "CustomerKey": UNKNOWN_KEY,
    "CustomerID": "UNKNOWN",
    "City": "UNKNOWN",
    "Country": "UNKNOWN",
    "CustomerSegment": "UNKNOWN",
    "RiskRating": "UNKNOWN",
    "CustomerStatus": "UNKNOWN",
    "IsCurrent": True
}

df_unknown_customer = spark.range(1).select(
    *[
        F.lit(unknown_values.get(field.name))
        .cast(field.dataType)
        .alias(field.name)
        for field in df_dim_customer.schema.fields
    ]
)

df_dim_customer = df_dim_customer.unionByName(
    df_unknown_customer
)

display(df_dim_customer.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC Build account and branch dimensions

# COMMAND ----------

df_dim_account = (
    spark.table(f"{CATALOG_NAME}.silver.accounts")
    .select(
        "AccountID",
        "AccountType",
        "Currency",
        "AccountStatus",
        "OpeningDate"
    )
    .withColumn(
        "AccountKey",
        F.sha2(F.col("AccountID"), 256)
    )
)

df_dim_branch = (
    spark.table(f"{CATALOG_NAME}.silver.branches")
    .select(
        "BranchID",
        "BranchName",
        "SortCode",
        "City",
        "Region",
        "Country",
        "BranchType",
        "BranchStatus",
        "OpeningDate",
        "EmployeeCount"
    )
    .withColumn(
        "BranchKey",
        F.sha2(F.col("BranchID"), 256)
    )
)

display(df_dim_account.limit(5))
display(df_dim_branch.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC Validate and persist all four dimensions

# COMMAND ----------

dimension_manifest = [
    ("date", df_dim_date, "DateKey", 1095),
    ("customer", df_dim_customer, "CustomerKey", 1151),
    ("account", df_dim_account, "AccountKey", 1500),
    ("branch", df_dim_branch, "BranchKey", 30)
]

dimension_results = []

for name, df, key, expected in dimension_manifest:

    metrics = df.agg(
        F.count("*").alias("TotalRecords"),
        F.countDistinct(key).alias("UniqueKeys"),
        F.count_if(F.col(key).isNull()).alias("NullKeys")
    ).first()

    assert metrics["TotalRecords"] == expected, name
    assert metrics["UniqueKeys"] == expected, name
    assert metrics["NullKeys"] == 0, name

    dimension_results.append((
        name,
        metrics["TotalRecords"],
        metrics["UniqueKeys"],
        metrics["NullKeys"],
        "PASSED"
    ))

# Write only after all dimensions pass validation
for name, df, key, expected in dimension_manifest:

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(GOLD_TABLES[name])
    )

    print(f"{GOLD_TABLES[name]}: CREATED")

df_dimension_validation = spark.createDataFrame(
    dimension_results,
    """
    Dimension STRING,
    TotalRecords LONG,
    UniqueKeys LONG,
    NullKeys LONG,
    ValidationStatus STRING
    """
)

display(df_dimension_validation)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate persisted Gold tables

# COMMAND ----------

for name, df, key, expected in dimension_manifest:

    actual = spark.table(GOLD_TABLES[name]).count()

    assert actual == expected

    print(f"{GOLD_TABLES[name]}: {actual} records")

print("GOLD DIMENSION VALIDATION: PASSED")
print("STATUS: READY FOR FACT TABLE")