# FinanceFlow UK — Azure Data Factory Orchestration

## Overview

This pipeline integrates Azure Data Factory with Azure Databricks to orchestrate, monitor and validate the FinanceFlow UK banking data engineering workflow.

## Pipeline Architecture

![ADF Pipeline](screenshots/adf-pipeline.png)

## Pipeline Activities

| Activity | Type | Purpose |
|---|---|---|
| Trigger_Databricks_Job | Web | Initiates the Databricks workflow |
| Until_Databricks_Completed | Until | Monitors job execution |
| Wait_Before_Check | Wait | Introduces a 20-second polling interval |
| Get_Databricks_Run_Status | Web | Retrieves Databricks job status |
| Set_Job_Result_State | Set Variable | Captures execution result |
| Set_Job_Lifecycle_State | Set Variable | Captures job lifecycle state |
| Check_Databricks_Job_Result | If Condition | Evaluates execution success |
| Fail_Databricks_Execution | Fail | Reports unsuccessful job execution |

## Authentication and Security

The pipeline uses Azure system-assigned managed identity authentication to communicate with the Databricks Jobs REST API.

This eliminates the need to store personal access tokens or passwords in the pipeline definition.

## Execution Monitoring

The Until activity polls the Databricks Jobs API at intervals of approximately 20 seconds until a terminal lifecycle state is reached.

The monitoring loop has a configured timeout of 15 minutes.

![ADF Status Monitoring](screenshots/adf-status-monitoring.png)

## Failure Handling

The pipeline evaluates both lifecycle and result states.

A successful execution requires:

- Lifecycle state: TERMINATED
- Result state: SUCCESS

An unsuccessful result triggers the custom error code:

`DATABRICKS_JOB_FAILED`

## Execution Evidence

### Azure Data Factory

![Successful ADF Execution](screenshots/adf-successful-run.png)

The demonstrated execution contains 19 activity executions, including repeated status polling and successful conditional evaluation.

### Azure Databricks

![Successful Databricks Jobs](screenshots/databricks-job-success.png)

Three successful workflow executions were recorded with the following durations:

| Execution | Duration | Status |
|---|---|---|
| Run 1 | 1 minute 43 seconds | Succeeded |
| Run 2 | 9 minutes 52 seconds | Succeeded |
| Run 3 | 1 minute 40 seconds | Succeeded |

## Deployment Configuration

The pipeline definition is available in [PL_FinanceFlow_UK.json](PL_FinanceFlow_UK.json).

Before deployment:

- Replace the placeholder Databricks workspace hostname.
- Replace the placeholder job ID.
- Enable the Azure Data Factory managed identity.
- Grant the identity appropriate Databricks workspace and job execution permissions.
- Validate the pipeline configuration.

## Current Limitations

- Bronze ingestion is executed by the Databricks workflow, while Silver and Gold tasks validate existing tables.
- Successful execution has been demonstrated, but the conditional failure branch has not been explicitly tested.
- Automatic scheduling is disabled to minimise development costs.
- Production retry policies and automated deployment remain future enhancements.

## Skills Demonstrated

Azure Data Factory | REST API Integration | Managed Identity | Databricks Lakeflow Jobs | Pipeline Orchestration | Execution Monitoring | Conditional Logic | Error Handling | Cloud Security
