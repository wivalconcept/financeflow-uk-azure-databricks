# Databricks notebook source
# MAGIC %run ./00_Project_Configuration

# COMMAND ----------

print(PROJECT_NAME)
print(CATALOG_NAME)
print(PROJECT_STORAGE_PATH)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS financeflow.raw
# MAGIC COMMENT 'Source files and ingestion checkpoints';
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS financeflow.bronze
# MAGIC COMMENT 'Raw ingested banking data stored in Delta format';
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS financeflow.silver
# MAGIC COMMENT 'Cleansed, validated and enriched banking data';
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS financeflow.gold
# MAGIC COMMENT 'Business-ready dimensional models and financial KPIs';
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS financeflow.audit
# MAGIC COMMENT 'Pipeline execution logs, data quality and reconciliation metrics';

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE CATALOG IF NOT EXISTS financeflow
# MAGIC MANAGED LOCATION
# MAGIC 'abfss://databricks-training@yourstorageaccount.dfs.core.windows.net/financeflow/managed'
# MAGIC COMMENT 'FinanceFlow UK Banking Data Engineering Project';

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW CATALOGS;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE CATALOG EXTENDED financeflow;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS financeflow.raw
# MAGIC COMMENT 'Source files and ingestion checkpoints';
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS financeflow.bronze
# MAGIC COMMENT 'Raw ingested banking data stored in Delta format';
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS financeflow.silver
# MAGIC COMMENT 'Cleansed, validated and enriched banking data';
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS financeflow.gold
# MAGIC COMMENT 'Business-ready dimensional models and financial KPIs';
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS financeflow.audit
# MAGIC COMMENT 'Pipeline execution logs, data quality and reconciliation metrics';

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW SCHEMAS IN financeflow;

# COMMAND ----------

display(spark.sql(f"SHOW SCHEMAS IN {CATALOG_NAME}"))

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE EXTERNAL VOLUME IF NOT EXISTS financeflow.raw.source_files
# MAGIC LOCATION 'abfss://databricks-training@yourstorageaccount.dfs.core.windows.net/financeflow/landing'
# MAGIC COMMENT 'External landing zone for incoming banking source files';

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE VOLUME IF NOT EXISTS financeflow.raw.checkpoints
# MAGIC COMMENT 'Managed storage for Auto Loader checkpoints and schema tracking';

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW VOLUMES IN financeflow.raw;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE VOLUME financeflow.raw.source_files;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE VOLUME financeflow.raw.checkpoints;

# COMMAND ----------

print("Source Volume:")
display(dbutils.fs.ls(SOURCE_PATH))

# COMMAND ----------

print("Checkpoint Volume:")
display(dbutils.fs.ls(CHECKPOINT_PATH))

# COMMAND ----------

# MAGIC %md
# MAGIC Create the source directories using Python

# COMMAND ----------

source_directories = [
    "customers/initial",
    "customers/incremental",
    "accounts/initial",
    "accounts/incremental",
    "transactions/initial",
    "transactions/incremental",
    "branches",
    "exchange_rates"
]

for directory in source_directories:
    full_path = f"{SOURCE_PATH}/{directory}"
    dbutils.fs.mkdirs(full_path)
    print(f"Created: {full_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Auto Loader checkpoint directories

# COMMAND ----------

checkpoint_directories = [
    "customers",
    "accounts",
    "transactions",
    "branches",
    "exchange_rates"
]

for directory in checkpoint_directories:
    full_path = f"{CHECKPOINT_PATH}/{directory}"
    dbutils.fs.mkdirs(full_path)
    print(f"Created: {full_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Verify directory Structure

# COMMAND ----------

display(dbutils.fs.ls(SOURCE_PATH))

# COMMAND ----------

display(dbutils.fs.ls(CHECKPOINT_PATH))

# COMMAND ----------

display(
    dbutils.fs.ls(f"{SOURCE_PATH}/transactions")
)

# COMMAND ----------

display(dbutils.fs.ls(CHECKPOINT_PATH))