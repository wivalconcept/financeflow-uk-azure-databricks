# Databricks notebook source
# MAGIC %md
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC Load Project configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Load reuseable quality utilities

# COMMAND ----------

# MAGIC %run ../00_Configuration/02_Data_Quality_Utilities

# COMMAND ----------

# MAGIC %md
# MAGIC Import required Libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import *
from datetime import datetime, timezone
from decimal import Decimal

import uuid

spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

# MAGIC %md
# MAGIC Configure audi execution

# COMMAND ----------

audit_run_id = str(uuid.uuid4())

audit_timestamp = datetime.now(timezone.utc)

silver_audit_table = (
    f"{CATALOG_NAME}.{AUDIT_SCHEMA}.silver_quality_audit"
)

print("Project:", PROJECT_NAME)
print("Environment:", ENVIRONMENT)
print("Audit Run ID:", audit_run_id)
print("Audit Timestamp:", audit_timestamp)
print("Audit Target:", silver_audit_table)

# COMMAND ----------

# MAGIC %md
# MAGIC Create a metadata-driven reconciliation framework
# MAGIC
# MAGIC Define the Silver dataset manifest

# COMMAND ----------

silver_manifest = [

    {
        "DatasetName": "Customers",
        "TableName": "customers",
        "BusinessKeys": ["CustomerID"],
        "Transformation": "DIRECT"
    },

    {
        "DatasetName": "Branches",
        "TableName": "branches",
        "BusinessKeys": ["BranchID"],
        "Transformation": "DIRECT"
    },

    {
        "DatasetName": "Exchange Rates",
        "TableName": "exchange_rates",
        "BusinessKeys": ["RateDate", "Currency"],
        "Transformation": "MAP_EXPANSION"
    },

    {
        "DatasetName": "Accounts",
        "TableName": "accounts",
        "BusinessKeys": ["AccountID"],
        "Transformation": "DIRECT"
    },

    {
        "DatasetName": "Transactions",
        "TableName": "transactions",
        "BusinessKeys": ["TransactionID"],
        "Transformation": "DIRECT"
    }
]

display(spark.createDataFrame(silver_manifest))

# COMMAND ----------

# MAGIC %md
# MAGIC Verify table availability

# COMMAND ----------

for dataset in silver_manifest:

    table_name = dataset["TableName"]

    required_tables = [

        f"{CATALOG_NAME}.{BRONZE_SCHEMA}.{table_name}",

        f"{CATALOG_NAME}.{SILVER_SCHEMA}.{table_name}",

        f"{CATALOG_NAME}.{SILVER_SCHEMA}.{table_name}_rejected",

        f"{CATALOG_NAME}.{SILVER_SCHEMA}.{table_name}_duplicates"
    ]

    print(f"\nDataset: {dataset['DatasetName']}")

    for table in required_tables:

        exists = spark.catalog.tableExists(table)

        print(f"{table}: {exists}")

        assert exists, f"Missing table: {table}"

print("\nTABLE AVAILABILITY VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Create a reusable transformation count function

# COMMAND ----------

def get_transformed_input_count(
    df_bronze,
    transformation
):

    if transformation == "DIRECT":

        return df_bronze.count()

    elif transformation == "MAP_EXPANSION":

        return (

            df_bronze.agg(

                F.sum(

                    F.when(
                        F.col("Rates").isNull() |
                        (F.size("Rates") == 0),
                        F.lit(1)
                    )

                    .otherwise(
                        F.size("Rates")
                    )
                )

                .alias("ExpandedRecords")
            )

            .first()["ExpandedRecords"]

        ) or 0

    else:

        raise ValueError(
            f"Unsupported transformation: {transformation}"
        )

# COMMAND ----------

# MAGIC %md
# MAGIC Test the transformation function

# COMMAND ----------

for dataset in silver_manifest:

    bronze_table = (
        f"{CATALOG_NAME}.{BRONZE_SCHEMA}."
        f"{dataset['TableName']}"
    )

    df_bronze = spark.table(bronze_table)

    bronze_count = df_bronze.count()

    transformed_count = get_transformed_input_count(
        df_bronze,
        dataset["Transformation"]
    )

    print(
        f"{dataset['DatasetName']}: "
        f"Bronze = {bronze_count:,}, "
        f"Transformed = {transformed_count:,}, "
        f"Expansion = "
        f"{transformed_count - bronze_count:,}"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Create the reusable audit function

# COMMAND ----------

def reconcile_silver_dataset(dataset):

    dataset_name = dataset["DatasetName"]
    table_name = dataset["TableName"]
    business_keys = dataset["BusinessKeys"]
    transformation = dataset["Transformation"]

    bronze_table = (
        f"{CATALOG_NAME}.{BRONZE_SCHEMA}.{table_name}"
    )

    silver_table = (
        f"{CATALOG_NAME}.{SILVER_SCHEMA}.{table_name}"
    )

    rejected_table = f"{silver_table}_rejected"

    duplicate_table = f"{silver_table}_duplicates"

    # Read persistent Delta tables

    df_bronze = spark.table(bronze_table)

    df_clean = spark.table(silver_table)

    df_rejected = spark.table(rejected_table)

    df_duplicates = spark.table(duplicate_table)

    # Calculate record counts

    bronze_count = df_bronze.count()

    transformed_count = get_transformed_input_count(
        df_bronze,
        transformation
    )

    clean_count = df_clean.count()

    rejected_count = df_rejected.count()

    duplicate_count = df_duplicates.count()

    expansion_count = (
        transformed_count - bronze_count
    )

    deduplicated_count = (
        transformed_count - duplicate_count
    )

    difference = (
        transformed_count
        - clean_count
        - rejected_count
        - duplicate_count
    )

    # Validate clean business key uniqueness

    distinct_clean_keys = (
        df_clean
        .select(*business_keys)
        .distinct()
        .count()
    )

    duplicate_clean_keys = (
        clean_count - distinct_clean_keys
    )

    # Calculate quality metrics

    quality_rate = (
        round(
            clean_count / deduplicated_count * 100,
            2
        )
        if deduplicated_count > 0
        else None
    )

    rejection_rate = (
        round(
            rejected_count / deduplicated_count * 100,
            2
        )
        if deduplicated_count > 0
        else None
    )

    duplicate_rate = (
        round(
            duplicate_count / transformed_count * 100,
            2
        )
        if transformed_count > 0
        else None
    )

    reconciliation_status = (
        "PASSED"
        if difference == 0
        and duplicate_clean_keys == 0
        else "FAILED"
    )

    return {

        "AuditRunID": audit_run_id,
        "AuditTimestamp": audit_timestamp,
        "ProjectName": PROJECT_NAME,
        "Environment": ENVIRONMENT,
        "DatasetName": dataset_name,
        "BronzeTable": bronze_table,
        "SilverTable": silver_table,
        "TransformationType": transformation,
        "BronzeRecords": bronze_count,
        "TransformedRecords": transformed_count,
        "ExpansionRecords": expansion_count,
        "DeduplicatedRecords": deduplicated_count,
        "CleanRecords": clean_count,
        "RejectedRecords": rejected_count,
        "DuplicateRecords": duplicate_count,
        "QualityRate": quality_rate,
        "RejectionRate": rejection_rate,
        "DuplicateRate": duplicate_rate,
        "Difference": difference,
        "DuplicateCleanKeys": duplicate_clean_keys,
        "ReconciliationStatus": reconciliation_status
    }

print("SILVER RECONCILIATION FUNCTION: READY")

# COMMAND ----------

# MAGIC %md
# MAGIC Test the function with customers

# COMMAND ----------

customer_audit_test = reconcile_silver_dataset(
    silver_manifest[0]
)

display(
    spark.createDataFrame(
        [customer_audit_test]
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Process all five datasets

# COMMAND ----------

silver_audit_results = []

for dataset in silver_manifest:

    print(
        f"Reconciling: {dataset['DatasetName']}"
    )

    audit_result = reconcile_silver_dataset(
        dataset
    )

    silver_audit_results.append(
        audit_result
    )

    print(
        f"Status: "
        f"{audit_result['ReconciliationStatus']}"
    )

print("\nALL DATASETS RECONCILED")

# COMMAND ----------

# MAGIC %md
# MAGIC Define an explicit audit schema

# COMMAND ----------

silver_audit_schema = StructType([

    StructField("AuditRunID", StringType(), False),
    StructField("AuditTimestamp", TimestampType(), False),
    StructField("ProjectName", StringType(), False),
    StructField("Environment", StringType(), False),
    StructField("DatasetName", StringType(), False),
    StructField("BronzeTable", StringType(), False),
    StructField("SilverTable", StringType(), False),
    StructField("TransformationType", StringType(), False),

    StructField("BronzeRecords", LongType(), False),
    StructField("TransformedRecords", LongType(), False),
    StructField("ExpansionRecords", LongType(), False),
    StructField("DeduplicatedRecords", LongType(), False),
    StructField("CleanRecords", LongType(), False),
    StructField("RejectedRecords", LongType(), False),
    StructField("DuplicateRecords", LongType(), False),

    StructField("QualityRate", DoubleType(), True),
    StructField("RejectionRate", DoubleType(), True),
    StructField("DuplicateRate", DoubleType(), True),

    StructField("Difference", LongType(), False),
    StructField("DuplicateCleanKeys", LongType(), False),
    StructField("ReconciliationStatus", StringType(), False)

])

# COMMAND ----------

# MAGIC %md
# MAGIC Create the consolidated audit DataFrame

# COMMAND ----------

df_silver_audit = spark.createDataFrame(

    silver_audit_results,

    schema=silver_audit_schema
)

display(df_silver_audit)

# COMMAND ----------

# MAGIC %md
# MAGIC Display the operational audit summary

# COMMAND ----------

display(

    df_silver_audit.select(

        "DatasetName",
        "BronzeRecords",
        "TransformedRecords",
        "CleanRecords",
        "RejectedRecords",
        "DuplicateRecords",
        "QualityRate",
        "Difference",
        "ReconciliationStatus"

    ).orderBy("DatasetName")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Calculate project-wide quality metrics
# MAGIC
# MAGIC Consolidated audit totals

# COMMAND ----------

df_silver_overall_summary = (

    df_silver_audit.agg(

        F.count("*")
        .alias("TotalDatasets"),

        F.sum("BronzeRecords")
        .alias("TotalBronzeRecords"),

        F.sum("TransformedRecords")
        .alias("TotalTransformedRecords"),

        F.sum("ExpansionRecords")
        .alias("TotalExpansionRecords"),

        F.sum("DeduplicatedRecords")
        .alias("TotalDeduplicatedRecords"),

        F.sum("CleanRecords")
        .alias("TotalCleanRecords"),

        F.sum("RejectedRecords")
        .alias("TotalRejectedRecords"),

        F.sum("DuplicateRecords")
        .alias("TotalDuplicateRecords"),

        F.sum("Difference")
        .alias("TotalDifference"),

        F.sum("DuplicateCleanKeys")
        .alias("TotalDuplicateCleanKeys"),

        F.count_if(
            F.col("ReconciliationStatus") == "PASSED"
        )
        .alias("PassedDatasets"),

        F.count_if(
            F.col("ReconciliationStatus") == "FAILED"
        )
        .alias("FailedDatasets")
    )

    .withColumn(

        "OverallQualityRate",

        F.when(
            F.col("TotalDeduplicatedRecords") > 0,

            F.round(

                F.col("TotalCleanRecords") /
                F.col("TotalDeduplicatedRecords") * 100,

                2
            )
        )
    )
)

display(df_silver_overall_summary)

# COMMAND ----------

# MAGIC %md
# MAGIC Register the temporary audit view

# COMMAND ----------

df_silver_audit.createOrReplaceTempView(
    "tmp_silver_quality_audit"
)

# COMMAND ----------

# MAGIC %md
# MAGIC SQL consolidated reconciliation

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     COUNT(*) AS TotalDatasets,
# MAGIC
# MAGIC     SUM(BronzeRecords) AS BronzeRecords,
# MAGIC
# MAGIC     SUM(TransformedRecords) AS TransformedRecords,
# MAGIC
# MAGIC     SUM(ExpansionRecords) AS ExpansionRecords,
# MAGIC
# MAGIC     SUM(DeduplicatedRecords) AS DeduplicatedRecords,
# MAGIC
# MAGIC     SUM(CleanRecords) AS CleanRecords,
# MAGIC
# MAGIC     SUM(RejectedRecords) AS RejectedRecords,
# MAGIC
# MAGIC     SUM(DuplicateRecords) AS DuplicateRecords,
# MAGIC
# MAGIC     SUM(Difference) AS TotalDifference,
# MAGIC
# MAGIC     SUM(DuplicateCleanKeys) AS DuplicateCleanKeys,
# MAGIC
# MAGIC     ROUND(
# MAGIC         SUM(CleanRecords) * 100.0 /
# MAGIC         NULLIF(SUM(DeduplicatedRecords), 0),
# MAGIC         2
# MAGIC     ) AS OverallQualityRate,
# MAGIC
# MAGIC     COUNT_IF(
# MAGIC         ReconciliationStatus = 'PASSED'
# MAGIC     ) AS PassedDatasets,
# MAGIC
# MAGIC     COUNT_IF(
# MAGIC         ReconciliationStatus = 'FAILED'
# MAGIC     ) AS FailedDatasets
# MAGIC
# MAGIC FROM tmp_silver_quality_audit;

# COMMAND ----------

# MAGIC %md
# MAGIC Dataset quality threshold

# COMMAND ----------

quality_thresholds = [

    ("Customers", 95.0, 5.0, 3.0),

    ("Branches", 100.0, 0.0, 0.0),

    ("Exchange Rates", 100.0, 0.0, 0.0),

    ("Accounts", 95.0, 5.0, 1.0),

    ("Transactions", 95.0, 5.0, 1.0)
]

threshold_schema = StructType([

    StructField(
        "DatasetName",
        StringType(),
        False
    ),

    StructField(
        "MinimumQualityRate",
        DoubleType(),
        False
    ),

    StructField(
        "MaximumRejectionRate",
        DoubleType(),
        False
    ),

    StructField(
        "MaximumDuplicateRate",
        DoubleType(),
        False
    )
])

df_quality_thresholds = spark.createDataFrame(
    quality_thresholds,
    schema=threshold_schema
)

display(df_quality_thresholds)

# COMMAND ----------

# MAGIC %md
# MAGIC Join audit results with threshold

# COMMAND ----------

df_silver_audit_with_thresholds = (

    df_silver_audit

    .join(
        F.broadcast(df_quality_thresholds),
        on="DatasetName",
        how="left"
    )
)

assert df_silver_audit_with_thresholds.count() == 5

display(df_silver_audit_with_thresholds)

# COMMAND ----------

# MAGIC %md
# MAGIC Evaluate quality threshold

# COMMAND ----------

df_silver_audit_evaluated = (

    df_silver_audit_with_thresholds

    .withColumn(
        "QualityThresholdPassed",

        F.coalesce(
            F.col("QualityRate") >=
            F.col("MinimumQualityRate"),
            F.lit(False)
        )
    )

    .withColumn(
        "RejectionThresholdPassed",

        F.coalesce(
            F.col("RejectionRate") <=
            F.col("MaximumRejectionRate"),
            F.lit(False)
        )
    )

    .withColumn(
        "DuplicateThresholdPassed",

        F.coalesce(
            F.col("DuplicateRate") <=
            F.col("MaximumDuplicateRate"),
            F.lit(False)
        )
    )

    .withColumn(
        "QualityGateStatus",

        F.when(

            (F.col("ReconciliationStatus") == "PASSED") &

            F.col("QualityThresholdPassed") &

            F.col("RejectionThresholdPassed") &

            F.col("DuplicateThresholdPassed"),

            F.lit("PASSED")

        ).otherwise("FAILED")
    )
)

display(
    df_silver_audit_evaluated.select(

        "DatasetName",

        "QualityRate",

        "MinimumQualityRate",

        "QualityThresholdPassed",

        "RejectionThresholdPassed",

        "DuplicateThresholdPassed",

        "QualityGateStatus"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Simulate stricter transaction threshold

# COMMAND ----------

df_quality_gate_test = (

    df_silver_audit_evaluated

    .withColumn(

        "TestMinimumQualityRate",

        F.when(
            F.col("DatasetName") == "Transactions",
            F.lit(99.0)
        )

        .otherwise(
            F.col("MinimumQualityRate")
        )
    )

    .withColumn(

        "TestQualityGateStatus",

        F.when(

            (F.col("ReconciliationStatus") == "PASSED") &

            F.coalesce(
                F.col("QualityRate") >=
                F.col("TestMinimumQualityRate"),
                F.lit(False)
            ) &

            F.col("RejectionThresholdPassed") &

            F.col("DuplicateThresholdPassed"),

            F.lit("PASSED")

        ).otherwise("FAILED")
    )
)

display(
    df_quality_gate_test.select(

        "DatasetName",

        "QualityRate",

        "TestMinimumQualityRate",

        "TestQualityGateStatus"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate failure detection

# COMMAND ----------

failed_test_datasets = (

    df_quality_gate_test

    .filter(
        F.col("TestQualityGateStatus") == "FAILED"
    )

    .select("DatasetName")

    .collect()
)

failed_test_names = [

    row["DatasetName"]

    for row in failed_test_datasets
]

assert failed_test_names == ["Transactions"]

print("Simulated failed datasets:", failed_test_names)

print("QUALITY GATE FAILURE DETECTION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Evaluate actual pipeline readiness

# COMMAND ----------

df_pipeline_readiness = (

    df_silver_audit_evaluated

    .agg(

        F.count("*")
        .alias("TotalDatasets"),

        F.count_if(
            F.col("QualityGateStatus") == "PASSED"
        )
        .alias("PassedQualityGates"),

        F.count_if(
            F.col("QualityGateStatus") == "FAILED"
        )
        .alias("FailedQualityGates")
    )

    .withColumn(

        "PipelineStatus",

        F.when(

            (F.col("TotalDatasets") == 5) &

            (F.col("PassedQualityGates") == 5) &

            (F.col("FailedQualityGates") == 0),

            F.lit("READY_FOR_GOLD")

        ).otherwise("BLOCKED")
    )
)

display(df_pipeline_readiness)

# COMMAND ----------

# MAGIC %md
# MAGIC Import Delta Lake and prepare audit records

# COMMAND ----------

from delta.tables import DeltaTable

df_final_silver_audit = (
    df_silver_audit_evaluated

    .withColumn(
        "AuditLayer",
        F.lit("SILVER")
    )

    .withColumn(
        "ProcessingMode",
        F.lit("FULL_REFRESH")
    )
)

display(df_final_silver_audit)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate audit matching keys

# COMMAND ----------

audit_record_count = df_final_silver_audit.count()

distinct_audit_keys = (
    df_final_silver_audit
    .select("AuditRunID", "DatasetName")
    .distinct()
    .count()
)

assert audit_record_count == len(silver_manifest)

assert audit_record_count == distinct_audit_keys

assert (
    df_final_silver_audit
    .filter(
        F.col("AuditRunID").isNull() |
        F.col("DatasetName").isNull()
    )
    .count() == 0
)

print("Audit records:", audit_record_count)

print("Distinct audit keys:", distinct_audit_keys)

print("AUDIT KEY VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Initialise an empty audit table

# COMMAND ----------

if not spark.catalog.tableExists(silver_audit_table):

    (
        df_final_silver_audit
        .limit(0)
        .write
        .format("delta")
        .mode("errorifexists")
        .saveAsTable(silver_audit_table)
    )

    print("Silver audit table created.")

else:

    print("Silver audit table already exists.")

# COMMAND ----------

# MAGIC %md
# MAGIC Verify Audit table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW TABLES IN financeflow.audit;

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect audit schema

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE TABLE financeflow.audit.silver_quality_audit;

# COMMAND ----------

# MAGIC %md
# MAGIC Implement reusable Delta MERGE
# MAGIC
# MAGIC Create the audit persistence function

# COMMAND ----------

def persist_silver_audit(df_audit, target_table):

    delta_target = DeltaTable.forName(
        spark,
        target_table
    )

    (
        delta_target.alias("target")

        .merge(

            df_audit.alias("source"),

            """
            target.AuditRunID = source.AuditRunID

            AND

            target.DatasetName = source.DatasetName
            """
        )

        .whenMatchedUpdateAll()

        .whenNotMatchedInsertAll()

        .execute()
    )

    print("Audit MERGE completed successfully.")

# COMMAND ----------

# MAGIC %md
# MAGIC Execute MERGE

# COMMAND ----------

persist_silver_audit(
    df_final_silver_audit,
    silver_audit_table
)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate persistent audit results
# MAGIC
# MAGIC Query the persistent audit table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     DatasetName,
# MAGIC     BronzeRecords,
# MAGIC     TransformedRecords,
# MAGIC     CleanRecords,
# MAGIC     RejectedRecords,
# MAGIC     DuplicateRecords,
# MAGIC     QualityRate,
# MAGIC     QualityGateStatus
# MAGIC
# MAGIC FROM financeflow.audit.silver_quality_audit
# MAGIC
# MAGIC ORDER BY DatasetName;

# COMMAND ----------

# MAGIC %md
# MAGIC Validate the current audit execution

# COMMAND ----------

df_saved_audit = (

    spark.table(silver_audit_table)

    .filter(
        F.col("AuditRunID") == audit_run_id
    )
)

assert df_saved_audit.count() == 5

assert (
    df_saved_audit
    .select("DatasetName")
    .distinct()
    .count() == 5
)

assert (
    df_saved_audit
    .filter(
        F.col("QualityGateStatus") != "PASSED"
    )
    .count() == 0
)

print("PERSISTENT SILVER AUDIT: PASSED")

# COMMAND ----------

audit_count_before_retry = (
    spark.table(silver_audit_table)
    .count()
)

print(
    "Audit records before retry:",
    audit_count_before_retry
)

# COMMAND ----------

df_final_silver_audit.createOrReplaceTempView(
    "tmp_final_silver_audit"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO financeflow.audit.silver_quality_audit AS target
# MAGIC
# MAGIC USING tmp_final_silver_audit AS source
# MAGIC
# MAGIC ON target.AuditRunID = source.AuditRunID
# MAGIC
# MAGIC AND target.DatasetName = source.DatasetName
# MAGIC
# MAGIC WHEN MATCHED THEN
# MAGIC     UPDATE SET *
# MAGIC
# MAGIC WHEN NOT MATCHED THEN
# MAGIC     INSERT *;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO financeflow.audit.silver_quality_audit AS target
# MAGIC
# MAGIC USING tmp_final_silver_audit AS source
# MAGIC
# MAGIC ON target.AuditRunID = source.AuditRunID
# MAGIC
# MAGIC AND target.DatasetName = source.DatasetName
# MAGIC
# MAGIC WHEN MATCHED THEN
# MAGIC     UPDATE SET *
# MAGIC
# MAGIC WHEN NOT MATCHED THEN
# MAGIC     INSERT *;

# COMMAND ----------

audit_count_after_retry = (
    spark.table(silver_audit_table)
    .count()
)

current_run_records = (

    spark.table(silver_audit_table)

    .filter(
        F.col("AuditRunID") == audit_run_id
    )

    .count()
)

assert (
    audit_count_before_retry ==
    audit_count_after_retry
)

assert current_run_records == 5

print(
    "Records before retry:",
    audit_count_before_retry
)

print(
    "Records after retry:",
    audit_count_after_retry
)

print(
    "Current execution records:",
    current_run_records
)

print("AUDIT MERGE IDEMPOTENCY: PASSED")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE HISTORY financeflow.audit.silver_quality_audit;

# COMMAND ----------

delta_audit = DeltaTable.forName(
    spark,
    silver_audit_table
)

display(

    delta_audit.history()

    .filter(
        F.col("operation") == "MERGE"
    )

    .select(

        "version",

        "timestamp",

        F.col("operationMetrics")
        .getItem("numSourceRows")
        .alias("SourceRows"),

        F.col("operationMetrics")
        .getItem("numTargetRowsInserted")
        .alias("InsertedRows"),

        F.col("operationMetrics")
        .getItem("numTargetRowsUpdated")
        .alias("UpdatedRows"),

        F.col("operationMetrics")
        .getItem("numTargetRowsDeleted")
        .alias("DeletedRows")
    )

    .orderBy(F.desc("version"))
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     AuditRunID,
# MAGIC     COUNT(*) AS TotalAuditRecords,
# MAGIC     COUNT(DISTINCT DatasetName) AS UniqueDatasets,
# MAGIC
# MAGIC     COUNT_IF(
# MAGIC         QualityGateStatus = 'PASSED'
# MAGIC     ) AS PassedDatasets,
# MAGIC
# MAGIC     COUNT_IF(
# MAGIC         QualityGateStatus = 'FAILED'
# MAGIC     ) AS FailedDatasets
# MAGIC
# MAGIC FROM financeflow.audit.silver_quality_audit
# MAGIC
# MAGIC GROUP BY AuditRunID;

# COMMAND ----------

df_current_saved_audit = (

    spark.table(silver_audit_table)

    .filter(
        F.col("AuditRunID") == audit_run_id
    )

    .select(*df_final_silver_audit.columns)
)

missing_audit_records = (

    df_final_silver_audit

    .exceptAll(df_current_saved_audit)

    .count()
)

unexpected_audit_records = (

    df_current_saved_audit

    .exceptAll(df_final_silver_audit)

    .count()
)

assert missing_audit_records == 0

assert unexpected_audit_records == 0

print("Missing audit records:", missing_audit_records)

print("Unexpected audit records:", unexpected_audit_records)

print("AUDIT CONTENT INTEGRITY: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Create a reusable pipeline enforcement function

# COMMAND ----------

def enforce_silver_quality_gate(
    df_audit,
    expected_datasets
):

    actual_datasets = [

        row["DatasetName"]

        for row in
        df_audit.select("DatasetName").collect()
    ]

    if sorted(actual_datasets) != sorted(expected_datasets):

        raise RuntimeError(
            "Missing, duplicate or unexpected audit datasets."
        )

    failed_datasets = (

        df_audit

        .filter(
            ~F.col("QualityGateStatus")
            .eqNullSafe(F.lit("PASSED"))
        )

        .select("DatasetName")

        .collect()
    )

    failed_names = [

        row["DatasetName"]

        for row in failed_datasets
    ]

    if failed_names:

        raise RuntimeError(
            f"Silver quality gate failed: {failed_names}"
        )

    print("ALL SILVER QUALITY GATES: PASSED")

    print("PIPELINE STATUS: READY_FOR_GOLD")

# COMMAND ----------

# MAGIC %md
# MAGIC Test the failure mechanism

# COMMAND ----------

expected_dataset_names = [

    dataset["DatasetName"]

    for dataset in silver_manifest
]

df_simulated_failure = (

    df_current_saved_audit

    .withColumn(

        "QualityGateStatus",

        F.when(
            F.col("DatasetName") == "Transactions",
            F.lit("FAILED")
        )

        .otherwise(
            F.col("QualityGateStatus")
        )
    )
)

try:

    enforce_silver_quality_gate(
        df_simulated_failure,
        expected_dataset_names
    )

except RuntimeError as error:

    assert str(error) == (
        "Silver quality gate failed: ['Transactions']"
    )

    print("Expected failure detected:", error)

    print("PIPELINE FAILURE MECHANISM: PASSED")

else:

    raise AssertionError(
        "The pipeline failed to detect a quality violation."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Execute the actual production-style quality gate

# COMMAND ----------

enforce_silver_quality_gate(
    df_current_saved_audit,
    expected_dataset_names
)

# COMMAND ----------

# MAGIC %md
# MAGIC Display the current execution dashboard

# COMMAND ----------

display(

    df_current_saved_audit.select(

        "DatasetName",
        "BronzeRecords",
        "TransformedRecords",
        "CleanRecords",
        "RejectedRecords",
        "DuplicateRecords",
        "QualityRate",
        "ReconciliationStatus",
        "QualityGateStatus"

    ).orderBy("DatasetName")
)