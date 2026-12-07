# Databricks notebook source
# MAGIC %md
# MAGIC Execution Audit History

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM financeflow.audit.pipeline_run_audit
# MAGIC ORDER BY AuditedAt DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC Operation monitoring KPI

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS TotalRuns,
# MAGIC     COUNT_IF(PipelineStatus = 'SUCCEEDED') AS SuccessfulRuns,
# MAGIC     COUNT_IF(PipelineStatus != 'SUCCEEDED') AS UnsuccessfulRuns,
# MAGIC     ROUND(
# MAGIC         100.0 * COUNT_IF(PipelineStatus = 'SUCCEEDED')
# MAGIC         / NULLIF(COUNT(*), 0), 2
# MAGIC     ) AS SuccessRate
# MAGIC FROM financeflow.audit.pipeline_run_audit;