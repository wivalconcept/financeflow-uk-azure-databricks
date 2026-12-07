# Databricks notebook source
# MAGIC %md
# MAGIC Load project configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Configure ingestion paths

# COMMAND ----------

branch_source_path = f"{SOURCE_PATH}/branches"

branch_checkpoint_path = (
    f"{CHECKPOINT_PATH}/branches/checkpoint"
)

branch_schema_path = (
    f"{CHECKPOINT_PATH}/branches/schema"
)

branch_target_table = (
    f"{CATALOG_NAME}.{BRONZE_SCHEMA}.branches"
)

print("Source:", branch_source_path)
print("Checkpoint:", branch_checkpoint_path)
print("Schema location:", branch_schema_path)
print("Target table:", branch_target_table)

# COMMAND ----------

# MAGIC %md
# MAGIC Verify source files and prepare directories

# COMMAND ----------

display(dbutils.fs.ls(branch_source_path))

dbutils.fs.mkdirs(branch_checkpoint_path)
dbutils.fs.mkdirs(branch_schema_path)

# COMMAND ----------

# MAGIC %md
# MAGIC Define the Bronze schema

# COMMAND ----------

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)

branch_bronze_schema = StructType([
    StructField("BranchID", StringType(), True),
    StructField("BranchName", StringType(), True),
    StructField("SortCode", StringType(), True),
    StructField("City", StringType(), True),
    StructField("Region", StringType(), True),
    StructField("Country", StringType(), True),
    StructField("BranchType", StringType(), True),
    StructField("OpeningDate", StringType(), True),
    StructField("EmployeeCount", StringType(), True),
    StructField("BranchStatus", StringType(), True),
    StructField("LastUpdated", StringType(), True)
])

# COMMAND ----------

# MAGIC %md
# MAGIC Configure Autoloader

# COMMAND ----------

df_branch_stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("header", "true")
    .option("cloudFiles.schemaLocation", branch_schema_path)
    .option("cloudFiles.schemaEvolutionMode", "rescue")
    .option("cloudFiles.includeExistingFiles", "true")
    .option("cloudFiles.useNotifications", "false")
    .option("cloudFiles.useManagedFileEvents", "false")
    .option("recursiveFileLookup", "true")
    .option("pathGlobFilter", "*.csv")
    .option("rescuedDataColumn", "_rescued_data")
    .schema(branch_bronze_schema)
    .load(branch_source_path)
)

df_branch_stream.printSchema()

print("Is streaming:", df_branch_stream.isStreaming)

# COMMAND ----------

# MAGIC %md
# MAGIC Add metadata lineage

# COMMAND ----------

from pyspark.sql import functions as F

df_branch_bronze = (
    df_branch_stream
    .withColumn(
        "_source_file_name",
        F.col("_metadata.file_name")
    )
    .withColumn(
        "_source_file_path",
        F.col("_metadata.file_path")
    )
    .withColumn(
        "_source_file_size",
        F.col("_metadata.file_size")
    )
    .withColumn(
        "_source_file_modified_at",
        F.col("_metadata.file_modification_time")
    )
    .withColumn(
        "_bronze_ingested_at",
        F.current_timestamp()
    )
)

df_branch_bronze.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Write to Bronze Delta table

# COMMAND ----------

branch_query = (
    df_branch_bronze.writeStream
    .format("delta")
    .outputMode("append")
    .option(
        "checkpointLocation",
        branch_checkpoint_path
    )
    .trigger(availableNow=True)
    .toTable(branch_target_table)
)

branch_query.awaitTermination()

print("Branch Bronze ingestion completed.")
print("Stream active:", branch_query.isActive)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate ingestion 

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalRecords,
# MAGIC     COUNT(DISTINCT BranchID) AS UniqueBranches,
# MAGIC     COUNT(DISTINCT SortCode) AS UniqueSortCodes,
# MAGIC     COUNT(*) - COUNT(DISTINCT BranchID)
# MAGIC         AS DuplicateRecords,
# MAGIC     COUNT(_rescued_data) AS RescuedRecords
# MAGIC FROM financeflow.bronze.branches;

# COMMAND ----------

# MAGIC %md
# MAGIC Validate Regional distribution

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

df_branches = spark.table(branch_target_table)

assert df_branches.count() == 30

assert (
    df_branches.select("BranchID")
    .distinct().count() == 30
)

assert (
    df_branches.select("SortCode")
    .distinct().count() == 30
)

assert (
    df_branches.filter(
        F.col("_rescued_data").isNotNull()
    ).count() == 0
)

print("Branch Bronze ingestion validation passed.")