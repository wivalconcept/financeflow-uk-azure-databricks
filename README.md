# FinanceFlow UK — Azure Databricks Data Engineering

![Azure](https://img.shields.io/badge/Azure-Cloud-0078D4)
![Databricks](https://img.shields.io/badge/Databricks-Data%20Engineering-FF3621)
![PySpark](https://img.shields.io/badge/PySpark-Processing-E25A1C)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-Storage-00ADD8)
![Power BI](https://img.shields.io/badge/Power%20BI-Analytics-F2C811)
![CI Validation](https://github.com/wivalconcept/financeflow-uk-azure-databricks/actions/workflows/ci-validation.yml/badge.svg)

## 1. Project Overview

FinanceFlow UK is an end-to-end banking data engineering portfolio project designed to simulate a modern financial services data platform using Microsoft Azure and Databricks.

The project implements a Medallion Architecture (Bronze, Silver and Gold), transforming synthetic banking data into reliable, analytics-ready datasets for financial reporting, customer segmentation and transaction risk monitoring.

## 2. Business Objectives

- Consolidate banking data from multiple source systems.
- Implement scalable batch and incremental data ingestion.
- Improve data quality through validation, deduplication and quarantine management.
- Maintain historical customer records using Slowly Changing Dimensions.
- Process late-arriving transactions and customer record corrections.
- Standardise multi-currency transactions into GBP.
- Deliver executive banking analytics and risk monitoring dashboards.
- Implement pipeline orchestration, monitoring and reconciliation.

## 3. Technology Stack

| Technology | Purpose |
|---|---|
| Azure Data Lake Storage Gen2 | Cloud data storage |
| Azure Databricks | Distributed data processing |
| Apache Spark / PySpark | Data transformation |
| Spark SQL | Data querying and analytics |
| Delta Lake | ACID transactions, MERGE and versioning |
| Unity Catalog | Data governance and access management |
| Databricks Auto Loader | Incremental file ingestion |
| Azure Data Factory | External pipeline orchestration |
| Databricks Lakeflow Jobs | Workflow execution |
| Microsoft Power BI | Business intelligence and reporting |
| Python | Synthetic data generation and validation |
| GitHub | Source code management and documentation |
| GitHub Actions | Continuous Integration and automated code validation |

## 4. Solution Architecture

The solution follows the Medallion Architecture:
```mermaid
flowchart TD
    subgraph Sources["1. Synthetic Banking Sources"]
        A["Customers & Branches — CSV"]
        B["Accounts — Parquet"]
        C["Transactions — Nested JSON"]
        D["Exchange Rates — JSON"]
    end

    subgraph Azure["2. Microsoft Azure"]
        E["ADLS Gen2 — Landing Zone"]
        F["Azure Data Factory"]
    end

    subgraph Databricks["3. Azure Databricks — Unity Catalog"]
        G["Auto Loader — Checkpoints"]
        H["Bronze — Raw Delta Tables"]
        I["Silver — Cleansing & Validation"]
        J["Incremental MERGE — SCD 1 & 2"]
        K["Gold — Star Schema & KPIs"]
        L["Quarantine & Rejected Records"]
        M["Audit Tables & Quality Gates"]
        N["Lakeflow Jobs"]
    end

    subgraph Analytics["4. Business Intelligence"]
        O["Power BI Semantic Model"]
        P["Executive Overview"]
        Q["Customer & Risk Monitoring"]
    end

    A --> E
    B --> E
    C --> E
    D --> E
    E --> G
    G --> H
    H --> I
    I --> J
    J --> K
    I --> L
    J --> L
    H --> M
    I --> M
    K --> M
    F -->|Managed Identity REST API| N
    N -->|Execute ingestion| G
    N -.->|Validate| I
    N -.->|Validate| K
    N --> M
    K --> O
    O --> P
    O --> Q

    classDef source fill:#E8EDF5,stroke:#64748B,color:#142B45
    classDef azure fill:#0078D4,stroke:#005A9E,color:#FFFFFF
    classDef bronze fill:#CD7F32,stroke:#92551E,color:#FFFFFF
    classDef silver fill:#CBD5E1,stroke:#64748B,color:#142B45
    classDef gold fill:#F5C542,stroke:#B8960C,color:#142B45
    classDef audit fill:#FEE2E2,stroke:#DC2626,color:#7F1D1D
    classDef bi fill:#142B45,stroke:#142B45,color:#FFFFFF

    class A,B,C,D source
    class E,F,G,N azure
    class H bronze
    class I,J silver
    class K gold
    class L,M audit
    class O,P,Q bi
```

Azure Data Factory integrates with the Databricks Jobs REST API using a managed identity to trigger and monitor workflow execution.

Unity Catalog provides centralised governance across the data platform.

## 5. Source Datasets

All datasets are synthetically generated for educational and portfolio purposes.

| Dataset | File Format | Initial Records | Incremental Records |
|---|---|---:|---:|
| Customers | CSV | 1,020 | 200 |
| Branches | CSV | 30 | 0 |
| Accounts | Parquet | 1,500 | 0 |
| Transactions | Nested JSON | 50,200 | 5,000 |
| Exchange Rates | JSON | 365 | 1 |
| **Total** | | **53,115** | **5,201** |

The datasets intentionally include duplicate records, missing values, invalid amounts, inconsistent formatting, invalid references and late-arriving records.

## 6. Bronze Layer — Data Ingestion

The Bronze layer preserves raw source records using Delta Lake tables.

Key implementations:

- Databricks Auto Loader.
- Explicit schema definitions.
- Incremental file discovery.
- Checkpoint-based processing.
- Schema rescue mechanisms.
- Source file metadata capture.
- Idempotent ingestion.
- Source-to-target reconciliation.

Total Bronze records after incremental ingestion: **58,316**.

## 7. Silver Layer — Data Transformation

The Silver layer transforms raw records into validated, standardised and enriched datasets.

Key implementations:

- Reusable data quality framework.
- Null and missing-value handling.
- Window-based deduplication.
- Business rule validation.
- Referential integrity checks.
- Customer and account enrichment.
- Nested JSON flattening.
- Exchange rate conversion into GBP.
- Rejected-record quarantine.
- Data quality auditing.

### Final Silver Tables

| Dataset | Valid Records |
|---|---:|
| Customers | 1,100 |
| Accounts | 1,500 |
| Branches | 30 |
| Transactions | 53,800 |
| Exchange Rates | 1,098 |

## 8. Incremental Processing and Change Management

The project demonstrates incremental processing using simulated source change events and Delta Lake MERGE operations.

Implemented techniques include:

- Incremental batch ingestion.
- Change Data Capture concepts.
- Slowly Changing Dimension Type 1.
- Slowly Changing Dimension Type 2.
- Stale update detection.
- Late-arriving transaction processing.
- Transaction status updates.
- Historical record preservation.
- Recovery of previously rejected records.

### Incremental Processing Results

| Metric | Result |
|---|---:|
| New valid customers | 100 |
| Existing customer updates | 50 |
| Recovered customer records | 20 |
| Recovered account records | 33 |
| New valid transactions | 4,300 |
| Existing transaction updates | 400 |
| Late-arriving transactions | 300 |
| Recovered transactions | 1,098 |
| Historical customer versions | 50 |
| Total SCD Type 2 versions | 1,150 |

Late-arriving transactions are included within the 4,300 new valid transactions.

## 9. Gold Layer — Dimensional Modelling

The Gold layer implements a star schema optimised for analytical reporting.

### Fact Table

- fact_transactions

### Dimension Tables

- dim_customer
- dim_account
- dim_branch
- dim_date

### Business Reporting Views

- vw_banking_summary
- vw_monthly_performance
- vw_branch_performance
- vw_channel_performance
- vw_historical_customer_segments
- vw_current_customer_segments
- vw_risk_monitoring

### Performance Optimisation

- Delta Lake OPTIMIZE.
- Liquid clustering.
- File compaction.
- Financial integrity validation.
- Query execution analysis.

## 10. Business Intelligence and Analytics

Microsoft Power BI connects to the Gold layer using an imported semantic model with DAX measures and star schema relationships.

Two interactive reporting pages were developed:

### Executive Overview

- Total transaction volume.
- Completed transaction value.
- Transaction completion rate.
- Monthly banking performance.
- Banking channel distribution.
- Credit and debit analysis.
- Net financial flow.

### Customer and Risk Monitoring

- Customer and account population.
- Branch performance.
- Customer segmentation.
- Risk indicator monitoring.
- Monthly risk trends.
- Historical customer matching.

### Executive Overview Dashboard

![Executive Overview](screenshots/executive-overview.png)

### Customer and Risk Monitoring Dashboard

![Customer and Risk Monitoring](screenshots/customer-risk-monitoring.png)

### Final Business KPIs

| KPI | Result |
|---|---:|
| Total Transactions | 53,800 |
| Completed Transactions | 48,784 |
| Completion Rate | 90.68% |
| Total Transaction Value | £115,369,712.24 |
| Completed Transaction Value | £104,673,533.08 |
| Completed Credit Value | £24,884,546.62 |
| Completed Debit Value | £79,788,986.46 |
| Net Financial Flow | -£54,904,439.84 |
| Risk Flagged Transactions | 6,231 |
| Risk Flag Rate | 11.58% |
| Total Customers | 1,100 |
| Total Accounts | 1,500 |
| Total Branches | 30 |

## 11. Pipeline Orchestration

Azure Data Factory triggers Databricks Lakeflow Jobs through the Jobs REST API.

The orchestration workflow includes:

```text
Azure Data Factory
        |
        v
Databricks Job Trigger
        |
        v
Bronze Ingestion
        |
        v
Silver Validation
        |
        v
Gold Validation
        |
        v
Pipeline Quality Gate
        |
        v
Pipeline Run Audit
```

ADF polls the Databricks job execution status and evaluates the final result to determine pipeline success or failure.

Authentication is implemented using an Azure managed identity.

## 12. Data Quality and Monitoring

The project implements:

- Source-to-target record reconciliation.
- Duplicate detection.
- Data quality thresholds.
- Referential integrity validation.
- Financial amount reconciliation.
- Persistent Delta audit tables.
- Pipeline quality gates.
- Execution status monitoring.
- Incremental processing reconciliation.

## 13. Repository Structure

```text
financeflow-uk-azure-databricks/
├── 00_Configuration/
├── 01_Source_Data/
├── 02_Bronze/
├── 03_Silver/
├── 04_Gold/
├── 05_Orchestration/
├── 06_Monitoring/
├── 07_Testing/
├── 08_Incremental/
├── README.md
├── .gitignore
└── LICENSE
```

## 14. Security and Governance

- Unity Catalog governance.
- Azure managed identity authentication.
- External storage locations.
- Governed storage volumes.
- Separation of raw, processed and reporting datasets.
- Removal of environment-specific storage account identifiers from the public repository.

## 15. Cost Management

The development environment uses cost-conscious Azure resource configurations, including:

- On-demand Databricks compute.
- Automatic cluster termination.
- Manual workflow execution.
- SQL warehouse auto-stop.
- Power BI Import mode.
- Azure budget alerts.

## Continuous Integration

GitHub Actions provides automated static validation
of the FinanceFlow UK repository.

The workflow performs:

- Python syntax validation.
- JSON configuration validation.
- Automated validation on pushes and pull requests.
- Manual workflow execution.

The initial CI run detected a Python syntax error
in the Silver accounts processing notebook.
Following correction, the workflow successfully
passed all configured validation checks.

Production deployment and runtime integration
testing remain future enhancements.

## 16. Project Limitations and Future Enhancements

- The current orchestration workflow executes Bronze ingestion and validates existing Silver and Gold tables. Full incremental transformation orchestration is a future enhancement.
- Change Data Capture is simulated rather than connected to a live transactional database.
- Historical customer matching covers approximately 18% of transactions because historical customer versions before the initial snapshot are unavailable.
- Risk indicators represent synthetic risk signals, not confirmed fraudulent transactions.
- December 2026 reporting represents a partial reporting period.
- Production CI/CD, automated deployment and scheduled execution are future enhancements.

## 17. Skills Demonstrated

Azure Data Engineering | Databricks | PySpark | Spark SQL | Delta Lake | Medallion Architecture | Unity Catalog | Auto Loader | Incremental Processing | CDC | SCD Type 1 and Type 2 | Dimensional Modelling | Data Quality | Pipeline Orchestration | Data Governance | Power BI | DAX

## 18. Author

**Valentine**

MSc Applied Data Science — University of Essex, UK.

GitHub: https://github.com/wivalconcept

## Disclaimer

FinanceFlow UK is an independent educational portfolio project. All banking records are synthetic and do not represent real customers, financial institutions or financial transactions.
