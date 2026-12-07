# Databricks notebook source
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
from datetime import date, datetime
from delta.tables import DeltaTable

import uuid

spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

# MAGIC %md
# MAGIC Configure the incremental batch

# COMMAND ----------

INCREMENTAL_BATCH_ID = "FINANCEFLOW_INC_001"

INCREMENTAL_BATCH_DATE = date(2026, 12, 1)

PROCESSING_MODE = "INCREMENTAL"

INGESTION_RUN_ID = str(uuid.uuid4())

print("Project:", PROJECT_NAME)
print("Processing mode:", PROCESSING_MODE)
print("Batch ID:", INCREMENTAL_BATCH_ID)
print("Batch date:", INCREMENTAL_BATCH_DATE)
print("Ingestion run ID:", INGESTION_RUN_ID)

# COMMAND ----------

# MAGIC %md
# MAGIC Create the expected ingestion manifest

# COMMAND ----------

incremental_ingestion_manifest = [

    ("Customers", "customers", "csv", 1020, 200),

    ("Branches", "branches", "csv", 30, 0),

    ("Accounts", "accounts", "parquet", 1500, 0),

    ("Transactions", "transactions", "json", 50200, 5000),

    ("Exchange Rates", "exchange_rates", "json", 365, 1)

]

df_incremental_ingestion_manifest = (
    spark.createDataFrame(
        incremental_ingestion_manifest,
        """
        DatasetName STRING,
        DatasetFolder STRING,
        FileFormat STRING,
        BaselineRecords LONG,
        ExpectedIncrementalRecords LONG
        """
    )
    .withColumn(
        "ExpectedFinalRecords",
        F.col("BaselineRecords")
        + F.col("ExpectedIncrementalRecords")
    )
)

display(df_incremental_ingestion_manifest)

# COMMAND ----------

# MAGIC %md
# MAGIC Verify current Bronze counts

# COMMAND ----------

bronze_pre_ingestion_records = []

for dataset_name, folder, file_format, baseline, incoming in (
    incremental_ingestion_manifest
):

    table_name = f"{CATALOG_NAME}.bronze.{folder}"

    actual_count = spark.table(table_name).count()

    bronze_pre_ingestion_records.append(
        (
            dataset_name,
            table_name,
            baseline,
            actual_count,
            actual_count - baseline
        )
    )

df_bronze_pre_ingestion = (
    spark.createDataFrame(
        bronze_pre_ingestion_records,
        """
        DatasetName STRING,
        TableName STRING,
        ExpectedBaseline LONG,
        ActualRecords LONG,
        Difference LONG
        """
    )
    .withColumn(
        "ValidationStatus",
        F.when(
            F.col("Difference") == 0,
            "PASSED"
        ).otherwise("FAILED")
    )
)

display(df_bronze_pre_ingestion)

# COMMAND ----------

# MAGIC %md
# MAGIC Verify the persisted baseline audit

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM financeflow.audit.incremental_baseline
# MAGIC WHERE BatchID = 'FINANCEFLOW_INC_001';

# COMMAND ----------

# MAGIC %md
# MAGIC Verify captured Delta table versions

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM financeflow.audit.incremental_baseline_versions
# MAGIC WHERE BatchID = 'FINANCEFLOW_INC_001';

# COMMAND ----------

# MAGIC %md
# MAGIC Verify existing Auto Loader configurations

# COMMAND ----------

ingestion_configurations = []

for dataset_name, folder, file_format, baseline, incoming in (
    incremental_ingestion_manifest
):

    ingestion_configurations.append(
        (
            dataset_name,
            folder,
            file_format,
            f"{SOURCE_PATH}/{folder}",
            f"{CHECKPOINT_PATH}/{folder}/checkpoint",
            f"{CHECKPOINT_PATH}/{folder}/schema",
            f"{CATALOG_NAME}.bronze.{folder}"
        )
    )

df_ingestion_configurations = spark.createDataFrame(
    ingestion_configurations,
    """
    DatasetName STRING,
    DatasetFolder STRING,
    FileFormat STRING,
    SourcePath STRING,
    CheckpointPath STRING,
    SchemaLocation STRING,
    TargetTable STRING
    """
)

display(df_ingestion_configurations)

# COMMAND ----------

# MAGIC %md
# MAGIC Verify checkpoint and schema directories

# COMMAND ----------

checkpoint_validation_records = []

for config in df_ingestion_configurations.collect():

    checkpoint_exists = False
    schema_exists = False

    try:
        dbutils.fs.ls(config["CheckpointPath"])
        checkpoint_exists = True
    except Exception:
        pass

    try:
        dbutils.fs.ls(config["SchemaLocation"])
        schema_exists = True
    except Exception:
        pass

    checkpoint_validation_records.append(
        (
            config["DatasetName"],
            checkpoint_exists,
            schema_exists
        )
    )

df_checkpoint_validation = (
    spark.createDataFrame(
        checkpoint_validation_records,
        """
        DatasetName STRING,
        CheckpointAccessible BOOLEAN,
        SchemaLocationAccessible BOOLEAN
        """
    )
    .withColumn(
        "ValidationStatus",
        F.when(
            F.col("CheckpointAccessible")
            & F.col("SchemaLocationAccessible"),
            "PASSED"
        ).otherwise("FAILED")
    )
)

display(df_checkpoint_validation)

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect the customer checkpoint

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM cloud_files_state(
# MAGIC     '/Volumes/financeflow/raw/checkpoints/customers/checkpoint'
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect transaction Checkpoint

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM cloud_files_state(
# MAGIC     '/Volumes/financeflow/raw/checkpoints/transactions/checkpoint'
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect exchange rate check point

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM cloud_files_state(
# MAGIC     '/Volumes/financeflow/raw/checkpoints/exchange_rates/checkpoint'
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC Summarise all existing checkpoint states

# COMMAND ----------

checkpoint_state_records = []

for config in df_ingestion_configurations.collect():

    checkpoint_path = config["CheckpointPath"]

    df_file_state = spark.sql(
        f"""
        SELECT *
        FROM cloud_files_state('{checkpoint_path}')
        """
    )

    tracked_files = df_file_state.count()

    checkpoint_state_records.append(
        (
            config["DatasetName"],
            checkpoint_path,
            tracked_files
        )
    )

df_checkpoint_state_before = (
    spark.createDataFrame(
        checkpoint_state_records,
        """
        DatasetName STRING,
        CheckpointPath STRING,
        TrackedFiles LONG
        """
    )
    .withColumn(
        "ValidationStatus",
        F.when(
            F.col("TrackedFiles") > 0,
            "PASSED"
        ).otherwise("FAILED")
    )
)

display(df_checkpoint_state_before)

# COMMAND ----------

# MAGIC %md
# MAGIC Automated Validation

# COMMAND ----------

assert df_incremental_ingestion_manifest.count() == 5

assert df_bronze_pre_ingestion.count() == 5

assert (
    df_bronze_pre_ingestion
    .filter(F.col("ValidationStatus") != "PASSED")
    .count() == 0
)

assert (
    df_checkpoint_validation
    .filter(F.col("ValidationStatus") != "PASSED")
    .count() == 0
)

assert (
    df_checkpoint_state_before
    .filter(F.col("ValidationStatus") != "PASSED")
    .count() == 0
)

assert (
    df_incremental_ingestion_manifest
    .agg(F.sum("ExpectedIncrementalRecords"))
    .first()[0] == 5201
)

assert (
    df_incremental_ingestion_manifest
    .agg(F.sum("ExpectedFinalRecords"))
    .first()[0] == 58316
)

print("INCREMENTAL PRE-INGESTION VALIDATION: PASSED")

print("BRONZE BASELINE RECORDS: 53115")

print("EXPECTED INCREMENTAL RECORDS: 5201")

print("EXPECTED FINAL BRONZE RECORDS: 58316")

print("EXISTING CHECKPOINT VALIDATION: PASSED")

print("SCHEMA LOCATION VALIDATION: PASSED")

print("STATUS: READY FOR AUTO LOADER")

# COMMAND ----------

# MAGIC %md
# MAGIC Build a reusable Auto Loader function

# COMMAND ----------

def run_incremental_ingestion(config):

    dataset = config["DatasetFolder"]
    file_format = config["FileFormat"]
    target_table = config["TargetTable"]

    metadata_columns = [
        "_source_file_name",
        "_source_file_path",
        "_source_file_size",
        "_source_file_modified_at",
        "_bronze_ingested_at",
        "_rescued_data"
    ]

    # Retrieve the original source schema
    source_schema = StructType([
        field
        for field in spark.table(target_table).schema.fields
        if field.name not in metadata_columns
    ])

    reader = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", file_format)
        .option("cloudFiles.schemaLocation", config["SchemaLocation"])
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .option("cloudFiles.includeExistingFiles", "true")
        .option("cloudFiles.useNotifications", "false")
        .option("cloudFiles.useManagedFileEvents", "false")
        .option("recursiveFileLookup", "true")
        .option("pathGlobFilter", f"*.{file_format}")
        .option("rescuedDataColumn", "_rescued_data")
        .schema(source_schema)
    )

    if file_format == "csv":
        reader = reader.option("header", "true")

    if file_format == "json":
        reader = reader.option("multiLine", "false")

    if dataset == "exchange_rates":
        reader = reader.option("dateFormat", "yyyy-MM-dd")

    df_stream = (
        reader.load(config["SourcePath"])
        .select(
            "*",
            F.col("_metadata.file_name").alias("_source_file_name"),
            F.col("_metadata.file_path").alias("_source_file_path"),
            F.col("_metadata.file_size").alias("_source_file_size"),
            F.col("_metadata.file_modification_time").alias(
                "_source_file_modified_at"
            ),
            F.current_timestamp().alias("_bronze_ingested_at")
        )
    )

    before_count = spark.table(target_table).count()

    query = (
        df_stream.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", config["CheckpointPath"])
        .trigger(availableNow=True)
        .toTable(target_table)
    )

    query.awaitTermination()

    after_count = spark.table(target_table).count()

    return (
        dataset,
        before_count,
        after_count,
        after_count - before_count
    )

# COMMAND ----------

# MAGIC %md
# MAGIC Execute Incremental ingestion

# COMMAND ----------

ingestion_results = []

for config in df_ingestion_configurations.collect():

    print(f"Processing: {config['DatasetName']}")

    result = run_incremental_ingestion(config)

    ingestion_results.append(result)

    print(f"New records ingested: {result[3]}")

df_ingestion_results = spark.createDataFrame(
    ingestion_results,
    """
    DatasetFolder STRING,
    BeforeRecords LONG,
    AfterRecords LONG,
    InsertedRecords LONG
    """
)

display(df_ingestion_results)

# COMMAND ----------

# MAGIC %md
# MAGIC Reconcile ingestion and check data quality

# COMMAND ----------

df_ingestion_reconciliation = (
    df_incremental_ingestion_manifest
    .join(
        df_ingestion_results,
        "DatasetFolder"
    )
    .withColumn(
        "Difference",
        F.col("AfterRecords") - F.col("ExpectedFinalRecords")
    )
    .withColumn(
        "ReconciliationStatus",
        F.when(
            (F.col("Difference") == 0)
            & (
                F.col("InsertedRecords")
                == F.col("ExpectedIncrementalRecords")
            ),
            "PASSED"
        ).otherwise("FAILED")
    )
)

display(df_ingestion_reconciliation)

assert df_ingestion_reconciliation.count() == 5

assert (
    df_ingestion_reconciliation
    .filter(F.col("ReconciliationStatus") != "PASSED")
    .count() == 0
)

# Validate records belonging to this incremental batch
for folder, expected in [
    ("customers", 200),
    ("transactions", 5000),
    ("exchange_rates", 1)
]:

    df_batch = (
        spark.table(f"{CATALOG_NAME}.bronze.{folder}")
        .filter(
            F.col("_source_file_path").contains(
                f"/{INCREMENTAL_BATCH_ID}/"
            )
        )
    )

    actual = df_batch.count()

    rescued = (
        df_batch
        .filter(F.col("_rescued_data").isNotNull())
        .count()
    )

    assert actual == expected
    assert rescued == 0

    print(f"{folder}: {actual} records | Rescued: {rescued}")

print("INCREMENTAL BRONZE RECONCILIATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Let's test idempotency

# COMMAND ----------

idempotency_results = []

for config in df_ingestion_configurations.collect():

    if config["DatasetFolder"] in [
        "customers",
        "transactions",
        "exchange_rates"
    ]:

        idempotency_results.append(
            run_incremental_ingestion(config)
        )

df_idempotency_results = spark.createDataFrame(
    idempotency_results,
    """
    DatasetFolder STRING,
    BeforeRecords LONG,
    AfterRecords LONG,
    InsertedRecords LONG
    """
)

display(df_idempotency_results)

assert (
    df_idempotency_results
    .filter(F.col("InsertedRecords") != 0)
    .count() == 0
)

print("AUTO LOADER IDEMPOTENCY: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist Ingestion audit

# COMMAND ----------

df_incremental_bronze_audit = (
    df_ingestion_reconciliation
    .withColumn("BatchID", F.lit(INCREMENTAL_BATCH_ID))
    .withColumn("RunID", F.lit(INGESTION_RUN_ID))
    .withColumn("IdempotencyStatus", F.lit("PASSED"))
    .withColumn("AuditedAt", F.current_timestamp())
)

audit_table = (
    f"{CATALOG_NAME}.audit.incremental_bronze_audit"
)

if not spark.catalog.tableExists(audit_table):

    (
        df_incremental_bronze_audit.write
        .format("delta")
        .mode("errorifexists")
        .saveAsTable(audit_table)
    )

else:

    (
        DeltaTable.forName(spark, audit_table)
        .alias("target")
        .merge(
            df_incremental_bronze_audit.alias("source"),
            """
            target.BatchID = source.BatchID
            AND target.DatasetFolder = source.DatasetFolder
            """
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

display(
    spark.table(audit_table)
    .filter(F.col("BatchID") == INCREMENTAL_BATCH_ID)
)

print("INCREMENTAL BRONZE INGESTION: COMPLETED")