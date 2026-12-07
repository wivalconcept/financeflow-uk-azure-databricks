# Databricks notebook source
# MAGIC %md
# MAGIC Project Configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Create runtime parameters

# COMMAND ----------

from datetime import datetime, timezone, date
import uuid

dbutils.widgets.text(
    "batch_id", "FINANCEFLOW_INC_001"
)

dbutils.widgets.dropdown(
    "processing_mode",
    "VALIDATION",
    ["VALIDATION", "INCREMENTAL"]
)

dbutils.widgets.text(
    "batch_date", "2026-12-01"
)

BATCH_ID = dbutils.widgets.get("batch_id")

PROCESSING_MODE = dbutils.widgets.get(
    "processing_mode"
)

BATCH_DATE = date.fromisoformat(
    dbutils.widgets.get("batch_date")
)

RUN_ID = str(uuid.uuid4())

RUN_STARTED_AT = datetime.now(timezone.utc)

assert BATCH_ID.strip()

print("PROJECT:", PROJECT_NAME)
print("BATCH ID:", BATCH_ID)
print("PROCESSING MODE:", PROCESSING_MODE)
print("BATCH DATE:", BATCH_DATE)
print("RUN ID:", RUN_ID)
print("STARTED AT:", RUN_STARTED_AT)

# COMMAND ----------

# MAGIC %md
# MAGIC