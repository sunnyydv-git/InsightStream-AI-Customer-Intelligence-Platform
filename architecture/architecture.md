# InsightStream Architecture

## 1. Overview

InsightStream is a lakehouse-first customer intelligence platform on Azure. It ingests customer
data from e-commerce, fintech, and SaaS domains, conforms it through a medallion architecture,
resolves identities into a canonical customer model, and serves business-ready data to analytics,
ML, and AI consumers.

Core flow: **Ingest → Unify → Understand → Predict → Reason → Act**

## 2. Data Flow

```
DATA SOURCES
    │
    ├── Batch ──────► Azure Data Factory
    │
    └── Streaming ──► Azure Event Hubs
                            │
                            ▼
                        ADLS Gen2
                            │
                           RAW
                            │
                            ▼
                    Azure Databricks
                     Spark + Delta
                            │
                    ┌───────┴────────┐
                    ▼                ▼
                 BRONZE         QUARANTINE
                    │
                    ▼
                  SILVER
                    │
                    ▼
           Identity Resolution
                    │
                    ▼
          Canonical Customer Model
                    │
                    ▼
                   GOLD
                    │
                    ├── Customer 360
                    ├── Analytics
                    └── ML Features
                            │
                    ┌───────┼────────┐
                    ▼       ▼        ▼
                  dbt       ML       AI
                    │
                    ▼
              Power BI / Applications
```

## 3. Component Responsibilities

### Azure Data Factory (ADF)
- Batch ingestion from source systems into RAW
- Orchestration and scheduling of pipelines
- Pipeline-level control flow and monitoring
- Intentionally **not** the primary transformation engine — ADF can transform, but the bulk of
  transformation logic lives in Databricks and dbt.

### Azure Event Hubs
- Streaming ingestion path for real-time events (e.g., web events, usage events, transactions)
- Lands streaming data into ADLS Gen2 RAW alongside batch data

### ADLS Gen2 — RAW
- Immutable, source-of-truth landing zone
- Preserves original source data exactly as received
- Enables replay, audit, debugging, and recovery
- Never mutated in place

### Azure Databricks (Spark + Delta Lake)
- **Bronze**: Delta conversion, ingestion metadata, schema handling, technical standardization.
  Records that fail schema/technical checks are routed to **Quarantine** rather than silently
  dropped.
- **Silver**: Cleaning, deduplication, standardization, validation, enrichment. This is where
  **identity resolution** happens, producing the **canonical customer model** — a single trusted
  representation of each customer across domains.
- Also owns large-scale Spark transformations, streaming processing, and ML feature engineering.

### Gold Layer
- Business-ready data: Customer 360, analytics-ready tables, ML feature tables.
- Feeds three downstream consumers: dbt (business modeling), ML (training/inference), and AI
  (reasoning/agents).

### dbt
- SQL-based business transformations on top of Gold
- Staging → Intermediate → Marts layering
- Tests, documentation, and lineage

### ML
- Feature engineering (on top of Gold ML Features)
- Model training, evaluation, and tracking (MLflow / Azure ML)

### AI
- Prompts, agents, and evaluation harnesses that reason over Customer 360 + predictions to
  recommend or trigger actions (Azure AI / Azure OpenAI ecosystem)

### Power BI / Applications
- Final consumption layer for business users and downstream applications

## 4. Supporting Platform Services

| Service | Role |
|---|---|
| Azure Key Vault | Secrets management |
| Microsoft Entra ID | Identity and access management; managed identities for service-to-service auth |
| Azure Monitor / Log Analytics | Observability, logging, alerting |
| Microsoft Purview | Data governance, cataloging, lineage across the platform |

## 5. Why Not Synapse

This project deliberately uses a Databricks + dbt lakehouse pattern rather than Synapse. See
[ADR-001](decisions/ADR-001-lakehouse-first-architecture.md) for the full reasoning.

## 6. Environments

Three environments are planned: `dev`, `test`, `prod`. Only `dev` currently exists, provisioned
manually via the Azure Portal for learning/validation purposes. Terraform will progressively take
over infrastructure management (see [infrastructure/README.md](../infrastructure/README.md)).

## 7. Related Documents

- [Architecture Decision Records](decisions/)
- [Root README](../README.md)
