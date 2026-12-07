# Databricks notebook source
# MAGIC %md
# MAGIC Load Project Configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Load data quality utilities

# COMMAND ----------

# MAGIC %run ../00_Configuration/02_Data_Quality_Utilities

# COMMAND ----------

# MAGIC %md
# MAGIC Import libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql.window import Window

from datetime import date, timedelta

import random

random.seed(42)

spark.conf.set(
    "spark.sql.session.timeZone",
    "UTC"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Configure incremental batch parameters

# COMMAND ----------

INCREMENTAL_BATCH_ID = "FINANCEFLOW_INC_001"

INCREMENTAL_BATCH_DATE = date(2026, 12, 1)

customer_bronze_table = (
    f"{CATALOG_NAME}.bronze.customers"
)

customer_silver_table = (
    f"{CATALOG_NAME}.silver.customers"
)

customer_rejected_table = (
    f"{CATALOG_NAME}.silver.customers_rejected"
)

customer_incremental_path = (
    f"{SOURCE_PATH}/customers/incremental"
)

customer_batch_path = (
    f"{customer_incremental_path}/{INCREMENTAL_BATCH_ID}"
)

print("Batch ID:", INCREMENTAL_BATCH_ID)

print("Batch date:", INCREMENTAL_BATCH_DATE)

print("Output path:", customer_batch_path)

# COMMAND ----------

# MAGIC %md
# MAGIC Read persistent Delta tables

# COMMAND ----------

df_existing_bronze_customers = spark.table(
    customer_bronze_table
)

df_existing_silver_customers = spark.table(
    customer_silver_table
)

df_existing_rejected_customers = spark.table(
    customer_rejected_table
)

print(
    "Existing Bronze customers:",
    df_existing_bronze_customers.count()
)

print(
    "Existing clean customers:",
    df_existing_silver_customers.count()
)

print(
    "Existing rejected customers:",
    df_existing_rejected_customers.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect existing Bronze schema

# COMMAND ----------

df_existing_bronze_customers.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Define source Business column

# COMMAND ----------

customer_source_columns = [

    "CustomerID",
    "FirstName",
    "LastName",
    "Email",
    "Age",
    "City",
    "Country",
    "CustomerSince",
    "CustomerSegment",
    "RiskRating",
    "CustomerStatus",
    "LastUpdated"

]

df_customer_source_reference = (

    df_existing_bronze_customers

    .select(*customer_source_columns)
)

display(
    df_customer_source_reference.limit(10)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect previously rejected customer

# COMMAND ----------

display(

    df_existing_rejected_customers

    .select(
        "CustomerID",
        "FirstName",
        "Age",
        "RiskRating",
        "RejectionReasons"
    )

    .orderBy("CustomerID")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate starting position

# COMMAND ----------

assert df_existing_bronze_customers.count() == 1020

assert df_existing_silver_customers.count() == 980

assert df_existing_rejected_customers.count() == 20

assert len(customer_source_columns) == 12

assert (

    df_existing_silver_customers

    .select("CustomerID")

    .distinct()

    .count() == 980
)

print("INCREMENTAL CUSTOMER PREPARATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Lets generate 100 new valid customers

# COMMAND ----------

incremental_customer_schema = StructType([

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

print(incremental_customer_schema.simpleString())

# COMMAND ----------

# MAGIC %md
# MAGIC Define customer attribute

# COMMAND ----------

first_names = [

    "James", "Emma", "Oliver", "Sophia",
    "William", "Amelia", "Noah", "Isabella",
    "George", "Charlotte", "Daniel", "Grace",
    "Henry", "Emily", "Samuel", "Olivia"

]

last_names = [

    "Smith", "Johnson", "Williams", "Brown",
    "Jones", "Taylor", "Wilson", "Davies",
    "Evans", "Thomas", "Roberts", "Walker",
    "Wright", "Thompson", "Clarke"

]

cities = [

    "London", "Glasgow", "Manchester",
    "Birmingham", "Edinburgh", "Liverpool",
    "Leeds", "Bristol", "Cardiff",
    "Newcastle", "Nottingham", "Belfast"

]

customer_segments = [
    "Retail", "Premium", "Business"
]

risk_ratings = [
    "Low", "Medium", "High"
]

print("Customer attributes configured.")

# COMMAND ----------

# MAGIC %md
# MAGIC Genearate customers

# COMMAND ----------

random.seed(42)

new_customer_records = []

for i in range(1001, 1101):

    customer_id = f"CUST{i:06d}"

    first_name = random.choice(first_names)

    last_name = random.choice(last_names)

    email = (
        f"{first_name.lower()}."
        f"{last_name.lower()}"
        f"{i}@example.com"
    )

    age = random.randint(18, 80)

    city = random.choice(cities)

    customer_segment = random.choices(

        customer_segments,

        weights=[70, 20, 10],

        k=1

    )[0]

    risk_rating = random.choices(

        risk_ratings,

        weights=[75, 20, 5],

        k=1

    )[0]

    new_customer_records.append((

        customer_id,
        first_name,
        last_name,
        email,
        age,
        city,
        "United Kingdom",
        INCREMENTAL_BATCH_DATE,
        customer_segment,
        risk_rating,
        "Active",
        INCREMENTAL_BATCH_DATE

    ))

print(
    "New customer records generated:",
    len(new_customer_records)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Create Dataframe

# COMMAND ----------

df_new_customers = spark.createDataFrame(

    new_customer_records,

    schema=incremental_customer_schema

)

display(
    df_new_customers.orderBy("CustomerID")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate record count and uniqueness

# COMMAND ----------

display(

    df_new_customers.agg(

        F.count("*").alias("TotalRecords"),

        F.countDistinct(
            "CustomerID"
        ).alias("UniqueCustomers"),

        F.min(
            "CustomerID"
        ).alias("FirstCustomerID"),

        F.max(
            "CustomerID"
        ).alias("LastCustomerID"),

        F.min("Age").alias("MinimumAge"),

        F.max("Age").alias("MaximumAge")

    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Check for existing customer ID using an inner join

# COMMAND ----------

df_existing_customer_ids = (

    df_existing_bronze_customers

    .select("CustomerID")

    .distinct()

)

df_customer_id_conflicts = (

    df_new_customers

    .join(

        df_existing_customer_ids,

        on="CustomerID",

        how="inner"

    )

)

print(

    "Existing customer ID conflicts:",

    df_customer_id_conflicts.count()

)

# COMMAND ----------

# MAGIC %md
# MAGIC Identifying new customers

# COMMAND ----------

df_confirmed_new_customers = (

    df_new_customers

    .join(

        df_existing_customer_ids,

        on="CustomerID",

        how="left_anti"

    )

)

print(

    "Confirmed new customers:",

    df_confirmed_new_customers.count()

)

# COMMAND ----------

# MAGIC %md
# MAGIC Register a temporary view

# COMMAND ----------

df_new_customers.createOrReplaceTempView(

    "tmp_incremental_new_customers"

)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS ConfirmedNewCustomers
# MAGIC
# MAGIC FROM tmp_incremental_new_customers AS incoming
# MAGIC
# MAGIC LEFT ANTI JOIN financeflow.bronze.customers AS existing
# MAGIC
# MAGIC ON incoming.CustomerID = existing.CustomerID;

# COMMAND ----------

# MAGIC %md
# MAGIC Customer Distribution

# COMMAND ----------

display(

    df_new_customers

    .groupBy("CustomerSegment")

    .agg(

        F.count("*").alias("TotalCustomers"),

        F.round(
            F.avg("Age"), 2
        ).alias("AverageAge")

    )

    .orderBy(
        F.desc("TotalCustomers")
    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Enforce Automated Validation

# COMMAND ----------

assert df_new_customers.count() == 100

assert (

    df_new_customers

    .select("CustomerID")

    .distinct()

    .count() == 100

)

assert df_customer_id_conflicts.count() == 0

assert df_confirmed_new_customers.count() == 100

assert (

    df_new_customers

    .filter(

        F.col("Age").isNull()

        | (F.col("Age") < 18)

        | (F.col("Age") > 80)

    )

    .count() == 0

)

assert (

    df_new_customers

    .filter(

        is_missing("CustomerID")

        | is_missing("FirstName")

        | is_missing("LastName")

        | is_missing("Email")

    )

    .count() == 0

)

print("NEW CUSTOMER GENERATION: PASSED")

print("CUSTOMER ID CONFLICTS: 0")

print("CONFIRMED NEW CUSTOMERS: 100")

# COMMAND ----------

# MAGIC %md
# MAGIC Select customers for update

# COMMAND ----------

df_customers_to_update = (

    df_existing_silver_customers

    .select(*customer_source_columns)

    .orderBy("CustomerID")

    .limit(50)

)

display(df_customers_to_update)

print(
    "Customers selected for updates:",
    df_customers_to_update.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Change categories using window function

# COMMAND ----------

customer_update_window = Window.orderBy(
    "CustomerID"
)

df_customer_update_plan = (

    df_customers_to_update

    .withColumn(
        "RowNumber",
        F.row_number().over(customer_update_window)
    )

    .withColumn(

        "ChangeCategory",

        F.when(
            F.col("RowNumber") <= 10,
            "CITY_CHANGE"
        )

        .when(
            F.col("RowNumber") <= 20,
            "SEGMENT_CHANGE"
        )

        .when(
            F.col("RowNumber") <= 30,
            "RISK_CHANGE"
        )

        .when(
            F.col("RowNumber") <= 40,
            "STATUS_CHANGE"
        )

        .otherwise("EMAIL_CHANGE")
    )
)

display(

    df_customer_update_plan.select(

        "CustomerID",
        "RowNumber",
        "ChangeCategory"

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Verify Changed category distribution

# COMMAND ----------

display(

    df_customer_update_plan

    .groupBy("ChangeCategory")

    .count()

    .orderBy("ChangeCategory")

)

# COMMAND ----------

# MAGIC %md
# MAGIC Genearte updated customer Attribute

# COMMAND ----------

df_customer_updates_with_category = (

    df_customer_update_plan

    # Change customer city
    .withColumn(

        "City",

        F.when(

            F.col("ChangeCategory") == "CITY_CHANGE",

            F.when(
                F.col("City") == "London",
                "Glasgow"
            ).otherwise("London")

        ).otherwise(F.col("City"))
    )

    # Change customer segment
    .withColumn(

        "CustomerSegment",

        F.when(

            F.col("ChangeCategory") == "SEGMENT_CHANGE",

            F.when(
                F.col("CustomerSegment") == "PREMIUM",
                "RETAIL"
            ).otherwise("PREMIUM")

        ).otherwise(F.col("CustomerSegment"))
    )

    # Change risk rating
    .withColumn(

        "RiskRating",

        F.when(

            F.col("ChangeCategory") == "RISK_CHANGE",

            F.when(
                F.col("RiskRating") == "LOW",
                "MEDIUM"
            ).otherwise("LOW")

        ).otherwise(F.col("RiskRating"))
    )

    # Change customer status
    .withColumn(

        "CustomerStatus",

        F.when(

            F.col("ChangeCategory") == "STATUS_CHANGE",

            F.when(
                F.col("CustomerStatus") == "ACTIVE",
                "INACTIVE"
            ).otherwise("ACTIVE")

        ).otherwise(F.col("CustomerStatus"))
    )

    # Change email address
    .withColumn(

        "Email",

        F.when(

            F.col("ChangeCategory") == "EMAIL_CHANGE",

            F.concat(
                F.lower(F.col("CustomerID")),
                F.lit(".updated@example.com")
            )

        ).otherwise(F.col("Email"))
    )

    # Set the new update date
    .withColumn(

        "LastUpdated",

        F.lit(INCREMENTAL_BATCH_DATE).cast("date")

    )
)

display(df_customer_updates_with_category)

# COMMAND ----------

# MAGIC %md
# MAGIC Compare old and new customer information

# COMMAND ----------

df_customer_change_comparison = (

    df_customer_update_plan.alias("old")

    .join(

        df_customer_updates_with_category.alias("new"),

        on="CustomerID",

        how="inner"
    )

    .select(

        "CustomerID",

        F.col("new.ChangeCategory").alias("ChangeCategory"),

        F.col("old.City").alias("OldCity"),
        F.col("new.City").alias("NewCity"),

        F.col("old.CustomerSegment").alias("OldSegment"),
        F.col("new.CustomerSegment").alias("NewSegment"),

        F.col("old.RiskRating").alias("OldRiskRating"),
        F.col("new.RiskRating").alias("NewRiskRating"),

        F.col("old.CustomerStatus").alias("OldStatus"),
        F.col("new.CustomerStatus").alias("NewStatus"),

        F.col("old.Email").alias("OldEmail"),
        F.col("new.Email").alias("NewEmail"),

        F.col("old.LastUpdated").alias("OldLastUpdated"),
        F.col("new.LastUpdated").alias("NewLastUpdated")

    )
)

display(df_customer_change_comparison)

# COMMAND ----------

# MAGIC %md
# MAGIC Count actual changes

# COMMAND ----------

df_customer_change_validation = (

    df_customer_change_comparison

    .withColumn(

        "CityChanged",

        (~F.col("OldCity").eqNullSafe(
            F.col("NewCity")
        )).cast("int")
    )

    .withColumn(

        "SegmentChanged",

        (~F.col("OldSegment").eqNullSafe(
            F.col("NewSegment")
        )).cast("int")
    )

    .withColumn(

        "RiskChanged",

        (~F.col("OldRiskRating").eqNullSafe(
            F.col("NewRiskRating")
        )).cast("int")
    )

    .withColumn(

        "StatusChanged",

        (~F.col("OldStatus").eqNullSafe(
            F.col("NewStatus")
        )).cast("int")
    )

    .withColumn(

        "EmailChanged",

        (~F.col("OldEmail").eqNullSafe(
            F.col("NewEmail")
        )).cast("int")
    )

    .withColumn(

        "TotalAttributesChanged",

        F.col("CityChanged")
        + F.col("SegmentChanged")
        + F.col("RiskChanged")
        + F.col("StatusChanged")
        + F.col("EmailChanged")

    )
)

display(

    df_customer_change_validation.select(

        "CustomerID",
        "ChangeCategory",
        "CityChanged",
        "SegmentChanged",
        "RiskChanged",
        "StatusChanged",
        "EmailChanged",
        "TotalAttributesChanged"

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Summarize Change

# COMMAND ----------

display(

    df_customer_change_validation.agg(

        F.count("*").alias("TotalCustomers"),

        F.sum("CityChanged").alias("CityChanges"),

        F.sum("SegmentChanged").alias("SegmentChanges"),

        F.sum("RiskChanged").alias("RiskChanges"),

        F.sum("StatusChanged").alias("StatusChanges"),

        F.sum("EmailChanged").alias("EmailChanges"),

        F.sum(
            "TotalAttributesChanged"
        ).alias("TotalBusinessChanges")

    )
)

# COMMAND ----------

df_customer_change_comparison.createOrReplaceTempView(

    "tmp_customer_change_comparison"

)

# COMMAND ----------

# MAGIC %md
# MAGIC Remove temporary processing columns

# COMMAND ----------

df_updated_customers = (

    df_customer_updates_with_category

    .select(*customer_source_columns)

)

display(df_updated_customers)

df_updated_customers.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Validate existing customer reference
# MAGIC

# COMMAND ----------

df_unmatched_customer_updates = (

    df_updated_customers

    .join(

        df_existing_silver_customers.select(
            "CustomerID"
        ),

        on="CustomerID",

        how="left_anti"

    )
)

print(

    "Updates without existing customers:",

    df_unmatched_customer_updates.count()

)

# COMMAND ----------

# MAGIC %md
# MAGIC Automated Validation

# COMMAND ----------

assert df_updated_customers.count() == 50

assert (

    df_updated_customers

    .select("CustomerID")

    .distinct()

    .count() == 50

)

assert df_unmatched_customer_updates.count() == 0

assert (

    df_customer_change_validation

    .filter(
        F.col("TotalAttributesChanged") != 1
    )

    .count() == 0

)

assert (

    df_customer_change_comparison

    .filter(

        F.col("OldLastUpdated").isNull()

        | F.col("NewLastUpdated").isNull()

        | (
            F.col("NewLastUpdated")
            <= F.col("OldLastUpdated")
        )

    )

    .count() == 0

)

assert (

    df_updated_customers

    .join(

        df_new_customers.select("CustomerID"),

        on="CustomerID",

        how="inner"

    )

    .count() == 0

)

assert (

    df_updated_customers.columns

    == df_new_customers.columns

)

print("EXISTING CUSTOMER UPDATE GENERATION: PASSED")

print("EXISTING CUSTOMERS UPDATED IN SOURCE BATCH: 50")

print("BUSINESS ATTRIBUTE CHANGES: 50")

print("UNMATCHED CUSTOMER REFERENCES: 0")

print("SOURCE COLUMN COMPATIBILITY: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Check reasons for rejecting customers

# COMMAND ----------

display(

    df_existing_rejected_customers

    .withColumn(
        "RejectionReason",
        F.explode("RejectionReasons")
    )

    .groupBy("RejectionReason")

    .count()

    .orderBy(F.desc("count"))

)

# COMMAND ----------

# MAGIC %md
# MAGIC Prepare rejected customer records

# COMMAND ----------

df_customers_to_correct = (

    df_existing_rejected_customers

    .select(
        *customer_source_columns,
        "RejectionReasons"
    )

)

display(

    df_customers_to_correct

    .select(
        "CustomerID",
        "FirstName",
        "Age",
        "RiskRating",
        "RejectionReasons"
    )

    .orderBy("CustomerID")

)

print(
    "Customers requiring correction:",
    df_customers_to_correct.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Generate corrected customer information

# COMMAND ----------

df_customer_corrections_with_reasons = (

    df_customers_to_correct

    # Correct invalid ages
    .withColumn(

        "Age",

        F.when(

            F.array_contains(
                "RejectionReasons",
                "INVALID_AGE"
            ),

            (
                F.pmod(
                    F.xxhash64("CustomerID"),
                    F.lit(41)
                ) + 25
            ).cast("int")

        ).otherwise(F.col("Age"))
    )

    # Correct invalid risk ratings
    .withColumn(

        "RiskRating",

        F.when(

            F.array_contains(
                "RejectionReasons",
                "INVALID_RISK_RATING"
            ),

            "MEDIUM"

        ).otherwise(F.col("RiskRating"))
    )

    # Correct missing first names
    .withColumn(

        "FirstName",

        F.when(

            F.array_contains(
                "RejectionReasons",
                "MISSING_FIRST_NAME"
            ),

            F.element_at(

                F.array(
                    *[F.lit(name) for name in first_names]
                ),

                (
                    F.pmod(
                        F.xxhash64("CustomerID"),
                        F.lit(len(first_names))
                    ) + 1
                ).cast("int")

            )

        ).otherwise(F.col("FirstName"))
    )

    # Assign the new source update date
    .withColumn(

        "LastUpdated",

        F.lit(INCREMENTAL_BATCH_DATE).cast("date")

    )
)

display(

    df_customer_corrections_with_reasons

    .select(
        "CustomerID",
        "FirstName",
        "Age",
        "RiskRating",
        "LastUpdated",
        "RejectionReasons"
    )

    .orderBy("CustomerID")

)

# COMMAND ----------

# MAGIC %md
# MAGIC Create correction comparism Dataframe

# COMMAND ----------

df_customer_correction_comparison = (

    df_customers_to_correct.alias("old")

    .join(

        df_customer_corrections_with_reasons.alias("new"),

        on="CustomerID",

        how="inner"
    )

    .select(

        "CustomerID",

        F.col("old.RejectionReasons").alias(
            "OriginalRejectionReasons"
        ),

        F.col("old.FirstName").alias("OldFirstName"),

        F.col("new.FirstName").alias("NewFirstName"),

        F.col("old.Age").alias("OldAge"),

        F.col("new.Age").alias("NewAge"),

        F.col("old.RiskRating").alias("OldRiskRating"),

        F.col("new.RiskRating").alias("NewRiskRating"),

        F.col("old.LastUpdated").alias("OldLastUpdated"),

        F.col("new.LastUpdated").alias("NewLastUpdated")

    )
)

display(

    df_customer_correction_comparison

    .orderBy("CustomerID")

)

# COMMAND ----------

# MAGIC %md
# MAGIC Count corrected Attribute

# COMMAND ----------

display(

    df_customer_correction_comparison.agg(

        F.count("*").alias("TotalCustomers"),

        F.sum(

            (~F.col("OldAge").eqNullSafe(
                F.col("NewAge")
            )).cast("int")

        ).alias("AgeCorrections"),

        F.sum(

            (~F.col("OldRiskRating").eqNullSafe(
                F.col("NewRiskRating")
            )).cast("int")

        ).alias("RiskCorrections"),

        F.sum(

            (~F.col("OldFirstName").eqNullSafe(
                F.col("NewFirstName")
            )).cast("int")

        ).alias("NameCorrections")

    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Register Comparism view

# COMMAND ----------

df_customer_correction_comparison.createOrReplaceTempView(

    "tmp_customer_correction_comparison"

)

# COMMAND ----------

# MAGIC %md
# MAGIC Prepare the corrected source dataset

# COMMAND ----------

df_corrected_customers = (

    df_customer_corrections_with_reasons

    .select(*customer_source_columns)

)

display(df_corrected_customers)

df_corrected_customers.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Define correction validation rule

# COMMAND ----------

correction_validation_rules = {

    "MISSING_CUSTOMER_ID":
        is_missing("CustomerID"),

    "MISSING_FIRST_NAME":
        is_missing("FirstName"),

    "MISSING_LAST_NAME":
        is_missing("LastName"),

    "INVALID_AGE":

        F.col("Age").isNull()

        | (F.col("Age") < 18)

        | (F.col("Age") > 120),

    "INVALID_RISK_RATING":

        is_missing("RiskRating")

        | ~F.col("RiskRating").isin(
            "LOW",
            "MEDIUM",
            "HIGH"
        ),

    "INVALID_CUSTOMER_SEGMENT":

        is_missing("CustomerSegment")

        | ~F.col("CustomerSegment").isin(
            "RETAIL",
            "PREMIUM",
            "BUSINESS"
        ),

    "INVALID_CUSTOMER_STATUS":

        is_missing("CustomerStatus")

        | ~F.col("CustomerStatus").isin(
            "ACTIVE",
            "INACTIVE",
            "SUSPENDED"
        ),

    "INVALID_CUSTOMER_SINCE":

        F.col("CustomerSince").isNull()

        | (
            F.col("CustomerSince")
            > F.lit(INCREMENTAL_BATCH_DATE)
        ),

    "INVALID_LAST_UPDATED":

        F.col("LastUpdated").isNull()

        | (
            F.col("LastUpdated")
            < F.col("CustomerSince")
        )

        | (
            F.col("LastUpdated")
            > F.lit(INCREMENTAL_BATCH_DATE)
        )

}

print(
    "Correction validation rules:",
    len(correction_validation_rules)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Apply reuseable data quality function

# COMMAND ----------

df_corrected_customers_validated = apply_quality_rules(

    df_corrected_customers,

    correction_validation_rules

)

df_corrections_passed, df_corrections_failed = (

    split_quality_records(
        df_corrected_customers_validated
    )

)

display(

    df_corrected_customers_validated

    .select(

        "CustomerID",
        "FirstName",
        "Age",
        "RiskRating",
        "RejectionReasons",
        "DataQualityStatus"

    )

)

print(
    "Successful corrections:",
    df_corrections_passed.count()
)

print(
    "Failed corrections:",
    df_corrections_failed.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate quarantine membership

# COMMAND ----------

df_corrections_not_in_quarantine = (

    df_corrected_customers

    .join(

        df_existing_rejected_customers.select(
            "CustomerID"
        ),

        on="CustomerID",

        how="left_anti"

    )
)

df_corrections_already_in_silver = (

    df_corrected_customers

    .join(

        df_existing_silver_customers.select(
            "CustomerID"
        ),

        on="CustomerID",

        how="inner"

    )
)

print(

    "Corrections not in original quarantine:",

    df_corrections_not_in_quarantine.count()

)

print(

    "Corrected customers already in clean Silver:",

    df_corrections_already_in_silver.count()

)

# COMMAND ----------

# MAGIC %md
# MAGIC Identify affected rejected accounts

# COMMAND ----------

df_rejected_accounts = spark.table(

    f"{CATALOG_NAME}.silver.accounts_rejected"

)

df_potentially_recoverable_accounts = (

    df_rejected_accounts

    .join(

        df_corrected_customers.select("CustomerID"),

        on="CustomerID",

        how="left_semi"

    )
)

display(

    df_potentially_recoverable_accounts

    .select(
        "AccountID",
        "CustomerID",
        "RejectionReasons"
    )

)

print(

    "Potentially recoverable accounts:",

    df_potentially_recoverable_accounts.count()

)

# COMMAND ----------

# MAGIC %md
# MAGIC Identify affected rejected transactions

# COMMAND ----------

df_rejected_transactions = spark.table(

    f"{CATALOG_NAME}.silver.transactions_rejected"

)

df_potentially_recoverable_transactions = (

    df_rejected_transactions

    .join(

        df_potentially_recoverable_accounts

        .select("AccountID")

        .distinct(),

        on="AccountID",

        how="left_semi"

    )
)

print(

    "Potentially recoverable transactions:",

    df_potentially_recoverable_transactions.count()

)

# COMMAND ----------

# MAGIC %md
# MAGIC Transaction rejection reasons

# COMMAND ----------

display(

    df_potentially_recoverable_transactions

    .withColumn(

        "RejectionReason",

        F.explode("RejectionReasons")

    )

    .groupBy("RejectionReason")

    .count()

    .orderBy(F.desc("count"))

)

# COMMAND ----------

# MAGIC %md
# MAGIC Automate correction Validation

# COMMAND ----------

assert df_corrected_customers.count() == 20

assert (

    df_corrected_customers

    .select("CustomerID")

    .distinct()

    .count() == 20

)

assert df_corrections_passed.count() == 20

assert df_corrections_failed.count() == 0

assert df_corrections_not_in_quarantine.count() == 0

assert df_corrections_already_in_silver.count() == 0

assert (

    df_corrected_customers

    .join(

        df_updated_customers.select("CustomerID"),

        on="CustomerID",

        how="inner"

    )

    .count() == 0

)

assert (

    df_corrected_customers

    .join(

        df_new_customers.select("CustomerID"),

        on="CustomerID",

        how="inner"

    )

    .count() == 0

)

assert (

    df_corrected_customers.columns

    == df_new_customers.columns

)

print("CUSTOMER CORRECTION GENERATION: PASSED")

print("CORRECTED CUSTOMERS: 20")

print("FAILED CORRECTIONS: 0")

print("CUSTOMER ID CONFLICTS: 0")

print(

    "POTENTIALLY RECOVERABLE ACCOUNTS:",

    df_potentially_recoverable_accounts.count()

)

print(

    "POTENTIALLY RECOVERABLE TRANSACTIONS:",

    df_potentially_recoverable_transactions.count()

)

# COMMAND ----------

# MAGIC %md
# MAGIC Generate 10 exact customers duplicates
# MAGIC

# COMMAND ----------

df_duplicate_new_customers = (

    df_new_customers

    .orderBy("CustomerID")

    .limit(5)

)

df_duplicate_customer_updates = (

    df_updated_customers

    .orderBy("CustomerID")

    .limit(5)

)

df_duplicate_customers = (

    df_duplicate_new_customers

    .unionByName(
        df_duplicate_customer_updates
    )

)

display(df_duplicate_customers)

print(
    "Duplicate records generated:",
    df_duplicate_customers.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Verify exact duplicates

# COMMAND ----------

df_valid_customer_reference = (

    df_new_customers

    .unionByName(df_updated_customers)

    .unionByName(df_corrected_customers)

)

df_unmatched_duplicates = (

    df_duplicate_customers

    .exceptAll(df_valid_customer_reference)

)

assert df_duplicate_customers.count() == 10

assert df_unmatched_duplicates.count() == 0

print("EXACT DUPLICATE GENERATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Generate new invalid customer records

# COMMAND ----------

df_invalid_new_customers = (

    df_new_customers

    .orderBy("CustomerID")

    .limit(10)

    .withColumn(

        "RowNumber",

        F.row_number().over(
            Window.orderBy("CustomerID")
        )

    )

    .withColumn(

        "CustomerID",

        F.format_string(
            "CUST%06d",
            F.col("RowNumber") + 1100
        )

    )

    .withColumn(

        "Email",

        F.concat(
            F.lower(F.col("CustomerID")),
            F.lit("@example.com")
        )

    )

    .withColumn(

        "Age",

        F.when(
            F.col("RowNumber") <= 4,
            F.lit(-10)
        ).otherwise(F.col("Age"))

    )

    .withColumn(

        "RiskRating",

        F.when(

            F.col("RowNumber").between(5, 7),

            "UNKNOWN"

        ).otherwise(F.col("RiskRating"))

    )

    .withColumn(

        "FirstName",

        F.when(

            F.col("RowNumber").between(8, 10),

            F.lit(None).cast("string")

        ).otherwise(F.col("FirstName"))

    )

    .select(*customer_source_columns)

)

display(df_invalid_new_customers)

# COMMAND ----------

# MAGIC %md
# MAGIC Data quality Validation

# COMMAND ----------

df_invalid_customers_standardised = (

    df_invalid_new_customers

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

df_invalid_customers_validated = apply_quality_rules(

    df_invalid_customers_standardised,

    correction_validation_rules

)

df_invalid_passed, df_invalid_rejected = (

    split_quality_records(
        df_invalid_customers_validated
    )

)

display(

    df_invalid_customers_validated.select(

        "CustomerID",
        "FirstName",
        "Age",
        "RiskRating",
        "RejectionReasons",
        "DataQualityStatus"

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Analyse rejection rules

# COMMAND ----------

display(

    df_invalid_rejected

    .withColumn(

        "RejectionReason",

        F.explode("RejectionReasons")

    )

    .groupBy("RejectionReason")

    .count()

    .orderBy(F.desc("count"))

)

# COMMAND ----------

# MAGIC %md
# MAGIC Automate Validation

# COMMAND ----------

assert df_invalid_new_customers.count() == 10

assert df_invalid_passed.count() == 0

assert df_invalid_rejected.count() == 10

assert (

    df_invalid_new_customers

    .join(

        df_existing_customer_ids,

        on="CustomerID",

        how="inner"

    )

    .count() == 0

)

print("INVALID CUSTOMER GENERATION: PASSED")

print("EXPECTED REJECTED CUSTOMERS: 10")

# COMMAND ----------

# MAGIC %md
# MAGIC Stale Customer Update

# COMMAND ----------

# MAGIC %md
# MAGIC Select 10 different existing customers

# COMMAND ----------

df_customers_for_stale_updates = (

    df_existing_silver_customers

    .select(*customer_source_columns)

    .join(

        df_updated_customers.select("CustomerID"),

        on="CustomerID",

        how="left_anti"

    )

    .filter(

        F.datediff(
            "LastUpdated",
            "CustomerSince"
        ) >= 10

    )

    .orderBy("CustomerID")

    .limit(10)

)

display(df_customers_for_stale_updates)

print(

    "Customers selected for stale updates:",

    df_customers_for_stale_updates.count()

)

# COMMAND ----------

# MAGIC %md
# MAGIC Generate stale Update

# COMMAND ----------

df_stale_customer_updates = (

    df_customers_for_stale_updates

    .withColumn(

        "City",

        F.when(
            F.col("City") == "London",
            "Glasgow"
        ).otherwise("London")

    )

    .withColumn(

        "LastUpdated",

        F.date_sub("LastUpdated", 10)

    )

    .select(*customer_source_columns)

)

display(df_stale_customer_updates)

# COMMAND ----------

# MAGIC %md
# MAGIC Compare incoming and existing update dates

# COMMAND ----------

df_stale_update_comparison = (

    df_stale_customer_updates.alias("incoming")

    .join(

        df_existing_silver_customers.alias("existing"),

        on="CustomerID",

        how="inner"

    )

    .select(

        "CustomerID",

        F.col("existing.City").alias(
            "ExistingCity"
        ),

        F.col("incoming.City").alias(
            "IncomingCity"
        ),

        F.col("existing.LastUpdated").alias(
            "ExistingLastUpdated"
        ),

        F.col("incoming.LastUpdated").alias(
            "IncomingLastUpdated"
        ),

        F.datediff(

            F.col("existing.LastUpdated"),

            F.col("incoming.LastUpdated")

        ).alias("DaysOlder")

    )

    .withColumn(

        "ChangeStatus",

        F.when(

            F.col("IncomingLastUpdated")
            < F.col("ExistingLastUpdated"),

            "STALE_UPDATE"

        ).otherwise("CURRENT_UPDATE")

    )

)

display(df_stale_update_comparison)

# COMMAND ----------

# MAGIC %md
# MAGIC Register a temporary view

# COMMAND ----------

df_stale_update_comparison.createOrReplaceTempView(

    "tmp_stale_customer_updates"

)

# COMMAND ----------

# MAGIC %md
# MAGIC Automate stale update validation

# COMMAND ----------

assert df_stale_customer_updates.count() == 10

assert (

    df_stale_update_comparison

    .filter(
        F.col("ChangeStatus") == "STALE_UPDATE"
    )

    .count() == 10

)

assert (

    df_stale_customer_updates

    .filter(

        F.col("LastUpdated")
        < F.col("CustomerSince")

    )

    .count() == 0

)

assert (

    df_stale_customer_updates

    .join(

        df_updated_customers.select("CustomerID"),

        on="CustomerID",

        how="inner"

    )

    .count() == 0

)

df_stale_validated = apply_quality_rules(

    df_stale_customer_updates,

    correction_validation_rules

)

assert (

    df_stale_validated

    .filter(
        F.col("DataQualityStatus") != "PASSED"
    )

    .count() == 0

)

print("STALE CUSTOMER UPDATE GENERATION: PASSED")

print("STALE UPDATES IDENTIFIED: 10")

print("OVERLAP WITH CURRENT UPDATES: 0")

print("STALE RECORD BUSINESS VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Combine incremental customer datasets
# MAGIC
# MAGIC Combine all six DataFrames

# COMMAND ----------

df_incremental_customers = (

    df_new_customers

    .unionByName(df_updated_customers)

    .unionByName(df_corrected_customers)

    .unionByName(df_duplicate_customers)

    .unionByName(df_invalid_new_customers)

    .unionByName(df_stale_customer_updates)

)

display(df_incremental_customers)

print(
    "Total incremental customer records:",
    df_incremental_customers.count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect Combined Schema

# COMMAND ----------

df_incremental_customers.printSchema()

print(
    "Total columns:",
    len(df_incremental_customers.columns)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Reconcile the complete incremental batch
# MAGIC
# MAGIC Create a generation manifest

# COMMAND ----------

customer_generation_manifest = [

    ("New valid customers", 100, df_new_customers),

    ("Existing customer updates", 50, df_updated_customers),

    ("Corrected customers", 20, df_corrected_customers),

    ("Exact duplicates", 10, df_duplicate_customers),

    ("New invalid customers", 10, df_invalid_new_customers),

    ("Stale updates", 10, df_stale_customer_updates)

]

generation_results = []

for category, expected_count, dataframe in customer_generation_manifest:

    actual_count = dataframe.count()

    generation_results.append((

        category,

        expected_count,

        actual_count,

        actual_count - expected_count,

        "PASSED" if actual_count == expected_count
        else "FAILED"

    ))

df_customer_generation_audit = spark.createDataFrame(

    generation_results,

    """
    RecordCategory STRING,
    ExpectedRecords LONG,
    ActualRecords LONG,
    Difference LONG,
    ValidationStatus STRING
    """

)

display(df_customer_generation_audit)

# COMMAND ----------

# MAGIC %md
# MAGIC Analyse unique record and duplicates

# COMMAND ----------

# MAGIC %md
# MAGIC Verify exact duplicate records

# COMMAND ----------

df_incremental_exact_duplicates = (

    df_incremental_customers

    .groupBy(*customer_source_columns)

    .count()

    .filter(F.col("count") > 1)

)

display(df_incremental_exact_duplicates)

print(

    "Exact duplicate records:",

    df_incremental_customers.count()

    - df_incremental_customers.distinct().count()

)

# COMMAND ----------

# MAGIC %md
# MAGIC Register temp view

# COMMAND ----------

df_incremental_customers.createOrReplaceTempView(

    "tmp_incremental_customers"

)

df_customer_generation_audit.createOrReplaceTempView(

    "tmp_customer_generation_audit"

)

# COMMAND ----------

# MAGIC %md
# MAGIC Sql reconcilliation

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     COUNT(*) AS TotalRecords,
# MAGIC
# MAGIC     COUNT(DISTINCT CustomerID) AS UniqueCustomerIDs,
# MAGIC
# MAGIC     COUNT(*) - COUNT(DISTINCT CustomerID)
# MAGIC         AS DuplicateRecords,
# MAGIC
# MAGIC     MIN(LastUpdated) AS EarliestUpdate,
# MAGIC
# MAGIC     MAX(LastUpdated) AS LatestUpdate
# MAGIC
# MAGIC FROM tmp_incremental_customers;

# COMMAND ----------

# MAGIC %md
# MAGIC Identify new and existing customer identities

# COMMAND ----------

# MAGIC %md
# MAGIC Identify new and existing customer identities

# COMMAND ----------

df_customer_batch_classification = (

    df_incremental_customers

    .join(

        df_existing_customer_ids.withColumn(

            "ExistingCustomerFlag",

            F.lit(True)

        ),

        on="CustomerID",

        how="left"

    )

    .withColumn(

        "CustomerClassification",

        F.when(

            F.col("ExistingCustomerFlag").isNull(),

            "NEW_CUSTOMER"

        ).otherwise("EXISTING_CUSTOMER")

    )

)

display(

    df_customer_batch_classification

    .groupBy("CustomerClassification")

    .agg(

        F.count("*").alias("TotalRecords"),

        F.countDistinct(
            "CustomerID"
        ).alias("UniqueCustomers")

    )

)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate the entire batch against quality rules

# COMMAND ----------

df_incremental_standardised = (

    df_incremental_customers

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

df_incremental_prevalidated = apply_quality_rules(

    df_incremental_standardised,

    correction_validation_rules

)

df_incremental_valid, df_incremental_invalid = (

    split_quality_records(
        df_incremental_prevalidated
    )

)

display(

    df_incremental_prevalidated

    .groupBy("DataQualityStatus")

    .count()

)

# COMMAND ----------

# MAGIC %md
# MAGIC Automated batch Validation

# COMMAND ----------

assert df_incremental_customers.count() == 200

assert (

    df_incremental_customers

    .select("CustomerID")

    .distinct()

    .count() == 190

)

assert df_incremental_customers.distinct().count() == 190

assert df_incremental_valid.count() == 190

assert df_incremental_invalid.count() == 10

assert (

    df_incremental_customers.columns

    == customer_source_columns

)

assert (

    df_incremental_customers.dtypes

    == df_new_customers.dtypes

)

assert (

    df_customer_generation_audit

    .filter(F.col("ValidationStatus") != "PASSED")

    .count() == 0

)

print("INCREMENTAL CUSTOMER BATCH VALIDATION: PASSED")

print("TOTAL RECORDS: 200")

print("UNIQUE CUSTOMER IDs: 190")

print("EXACT DUPLICATES: 10")

print("BUSINESS VALID RECORDS: 190")

print("BUSINESS INVALID RECORDS: 10")

print("SOURCE SCHEMA COMPATIBILITY: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Publish incremental CSV files to ADLS
# MAGIC
# MAGIC Confirm the destination path

# COMMAND ----------

print("Incremental batch destination:")

print(customer_batch_path)

display(

    dbutils.fs.ls(customer_incremental_path)

)

# COMMAND ----------

# MAGIC %md
# MAGIC Write incremental customer csv

# COMMAND ----------

(

    df_incremental_customers

    .coalesce(1)

    .write

    .format("csv")

    .mode("errorifexists")

    .option("header", "true")

    .option("dateFormat", "yyyy-MM-dd")

    .save(customer_batch_path)

)

print("INCREMENTAL CUSTOMER CSV PUBLISHED")

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect Published files

# COMMAND ----------

display(

    dbutils.fs.ls(customer_batch_path)

)

# COMMAND ----------

# MAGIC %md
# MAGIC Read Published data

# COMMAND ----------

df_published_incremental_customers = (

    spark.read

    .format("csv")

    .option("header", "true")

    .option("dateFormat", "yyyy-MM-dd")

    .option("mode", "FAILFAST")

    .option("pathGlobFilter", "*.csv")

    .schema(incremental_customer_schema)

    .load(customer_batch_path)

)

display(df_published_incremental_customers)

print(

    "Published customer records:",

    df_published_incremental_customers.count()

)

# COMMAND ----------

# MAGIC %md
# MAGIC Perform Recod level reconcilliation

# COMMAND ----------

source_minus_published = (

    df_incremental_customers

    .select(*customer_source_columns)

    .exceptAll(

        df_published_incremental_customers

        .select(*customer_source_columns)

    )

    .count()

)

published_minus_source = (

    df_published_incremental_customers

    .select(*customer_source_columns)

    .exceptAll(

        df_incremental_customers

        .select(*customer_source_columns)

    )

    .count()

)

print("Source minus published:", source_minus_published)

print("Published minus source:", published_minus_source)

assert source_minus_published == 0

assert published_minus_source == 0

assert df_published_incremental_customers.count() == 200

print("INCREMENTAL CUSTOMER FILE INTEGRITY: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Verify Bronze and Silver remain unchanged

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     'Bronze Customers' AS Dataset,
# MAGIC
# MAGIC     COUNT(*) AS TotalRecords
# MAGIC
# MAGIC FROM financeflow.bronze.customers
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     'Silver Customers',
# MAGIC
# MAGIC     COUNT(*)
# MAGIC
# MAGIC FROM financeflow.silver.customers
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     'Rejected Customers',
# MAGIC
# MAGIC     COUNT(*)
# MAGIC
# MAGIC FROM financeflow.silver.customers_rejected;