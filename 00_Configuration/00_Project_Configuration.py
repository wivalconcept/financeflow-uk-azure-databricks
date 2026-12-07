# Databricks notebook source
# FinanceFlow UK - Central Project Configuration

PROJECT_NAME = "FinanceFlow UK"
ENVIRONMENT = "Development"

# Unity Catalog
CATALOG_NAME = "financeflow"

# Schema names
RAW_SCHEMA = "raw"
BRONZE_SCHEMA = "bronze"
SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"
AUDIT_SCHEMA = "audit"

# Azure Storage configuration
STORAGE_ACCOUNT = "yourstorageaccount"
CONTAINER_NAME = "databricks-training"

# Base storage path
BASE_STORAGE_PATH = (
    f"abfss://{CONTAINER_NAME}@"
    f"{STORAGE_ACCOUNT}.dfs.core.windows.net"
)

# Project storage path
PROJECT_STORAGE_PATH = f"{BASE_STORAGE_PATH}/financeflow"

# Project volumes
SOURCE_VOLUME = "source_files"
CHECKPOINT_VOLUME = "checkpoints"

# Unity Catalog volume paths
SOURCE_PATH = (
    f"/Volumes/{CATALOG_NAME}/{RAW_SCHEMA}/{SOURCE_VOLUME}"
)

CHECKPOINT_PATH = (
    f"/Volumes/{CATALOG_NAME}/{RAW_SCHEMA}/{CHECKPOINT_VOLUME}"
)

# Project settings
BASE_CURRENCY = "GBP"
RANDOM_SEED = 42

# COMMAND ----------

print("=" * 60)
print("FINANCEFLOW UK - PROJECT CONFIGURATION")
print("=" * 60)

print(f"Project:          {PROJECT_NAME}")
print(f"Environment:      {ENVIRONMENT}")
print(f"Catalog:          {CATALOG_NAME}")
print(f"Storage Account:  {STORAGE_ACCOUNT}")
print(f"Container:        {CONTAINER_NAME}")
print(f"Project Path:     {PROJECT_STORAGE_PATH}")
print(f"Source Path:      {SOURCE_PATH}")
print(f"Checkpoint Path:  {CHECKPOINT_PATH}")
print(f"Base Currency:    {BASE_CURRENCY}")

print("=" * 60)
print("Configuration loaded successfully.")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SHOW EXTERNAL LOCATIONS;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DESCRIBE EXTERNAL LOCATION ext_de_training;