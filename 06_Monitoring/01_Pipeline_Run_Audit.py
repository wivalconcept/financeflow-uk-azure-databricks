# Databricks notebook source
# MAGIC %md
# MAGIC Load configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Define execution parameters

# COMMAND ----------

from pyspark.sql import functions as F
from delta.tables import DeltaTable

parameters = {
    "job_id": "",
    "job_run_id": "",
    "batch_id": "FINANCEFLOW_INC_001",
    "bronze_status": "",
    "silver_status": "",
    "gold_status": "",
    "quality_gate_status": ""
}

for name, default in parameters.items():
    dbutils.widgets.text(name, default)

params = {
    name: dbutils.widgets.get(name)
    for name in parameters
}

print(params)

# COMMAND ----------

# MAGIC %md
# MAGIC Create Persisitent Audi

# COMMAND ----------

assert params["job_run_id"], "Job run ID is required"
assert params["job_id"], "Job ID is required"

task_statuses = [
    params["bronze_status"],
    params["silver_status"],
    params["gold_status"],
    params["quality_gate_status"]
]

assert all(task_statuses), "Missing task execution status"

pipeline_status = (
    "SUCCEEDED"
    if all(s.lower() == "success" for s in task_statuses)
    else "NOT_SUCCEEDED"
)

df_run_audit = spark.createDataFrame(
    [(
        params["job_id"],
        params["job_run_id"],
        params["batch_id"],
        *task_statuses,
        pipeline_status
    )],
    """
    JobID STRING,
    JobRunID STRING,
    BatchID STRING,
    BronzeStatus STRING,
    SilverStatus STRING,
    GoldStatus STRING,
    QualityGateStatus STRING,
    PipelineStatus STRING
    """
).withColumn("AuditedAt", F.current_timestamp())

audit_table = f"{CATALOG_NAME}.audit.pipeline_run_audit"

if not spark.catalog.tableExists(audit_table):

    df_run_audit.write.format("delta").saveAsTable(
        audit_table
    )

else:

    (
        DeltaTable.forName(spark, audit_table)
        .alias("t")
        .merge(
            df_run_audit.alias("s"),
            "t.JobID = s.JobID AND t.JobRunID = s.JobRunID"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

display(df_run_audit)

print("PIPELINE EXECUTION AUDIT: SAVED")