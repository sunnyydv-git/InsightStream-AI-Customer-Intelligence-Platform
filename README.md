# InsightStream

**InsightStream** is an AI-powered Customer Intelligence Platform that ingests customer data from
multiple business domains, builds a unified Customer 360, analyzes customer behavior, predicts
outcomes, and uses AI to help businesses make decisions and take action.

> Status: **Foundation stage.** The Databricks **Bronze ingestion layer** is implemented (see
> [databricks/](databricks/)); dbt models, Silver/identity resolution, ML, and AI components are
> not implemented yet. See [Development Roadmap](#development-roadmap) for what's planned vs. in
> progress vs. done.

---

## 1. Project Overview

Core flow:

```
Ingest → Unify → Understand → Predict → Reason → Act
```

InsightStream simulates a realistic multi-domain business (e-commerce, fintech, SaaS) and builds
the full data platform needed to turn raw operational data into customer intelligence: a lakehouse
on Azure, identity resolution into a canonical customer model, business-ready marts via dbt,
ML-driven predictions, and an AI reasoning/action layer on top.

This is a portfolio project built to demonstrate production-style data engineering practices —
not a tutorial. It is built incrementally, phase by phase, with clear documentation of what is
implemented versus planned.

## 2. Business Problem

Businesses fragment their customer data across systems: e-commerce platforms, payment processors,
support tools, marketing platforms, product analytics. No single system has a full picture of a
customer. InsightStream addresses this by:

- Unifying customer identities across domains into a single **Customer 360**
- Understanding behavior across the full customer lifecycle
- Predicting outcomes (churn, fraud, lifetime value, etc.)
- Using AI to reason over customer data and recommend or trigger actions

## 3. Core Architecture

Lakehouse-first architecture on Azure (Synapse is intentionally **not** used):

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

See [architecture/architecture.md](architecture/architecture.md) for the detailed breakdown and
[architecture/decisions/](architecture/decisions/) for the reasoning behind each major choice.

## 4. Technology Stack

| Concern              | Technology                                   |
|----------------------|-----------------------------------------------|
| Ingestion / orchestration | Azure Data Factory                       |
| Streaming            | Azure Event Hubs                              |
| Data lake storage    | ADLS Gen2                                     |
| Lakehouse processing | Azure Databricks (Serverless) + Delta Lake    |
| Business modeling    | dbt                                           |
| ML                   | MLflow / Azure ML (where appropriate)         |
| AI                   | Azure AI / Azure OpenAI ecosystem             |
| BI                   | Power BI                                      |
| Secrets              | Azure Key Vault                               |
| Identity             | Microsoft Entra ID                            |
| Observability        | Azure Monitor / Log Analytics                 |
| Data governance      | Microsoft Purview                             |
| Infrastructure as Code | Terraform                                   |

## 5. Data Domains

| Domain      | Share | Example entities |
|-------------|-------|-------------------|
| E-commerce  | ~60%  | customers, orders, order_items, payments, products, reviews, returns, cart_events, web_events |
| FinTech     | ~25%  | customers, accounts, cards, transactions, fraud_events |
| SaaS        | ~15%  | customers, organizations, subscriptions, invoices, usage_events |
| Shared      | —     | addresses, preferences, support tickets, campaigns, campaign events |

A synthetic data generator (see [data-generator/](data-generator/)) will produce realistic data
across these domains. Generated datasets are never committed to this repository (see
[Security Principles](#security-principles)).

## 6. Medallion Architecture

| Layer       | Purpose |
|-------------|---------|
| **Raw**     | Immutable source-of-truth landing zone. Preserves original source data for replay, audit, debugging, and recovery. |
| **Bronze**  | Technical processing: Delta conversion, ingestion metadata, schema handling, technical standardization. |
| **Silver**  | Trusted/conformed data: cleaning, deduplication, standardization, validation, enrichment, identity resolution, canonical entities. |
| **Gold**    | Business-ready data: Customer 360, analytics, ML features, business metrics for downstream consumption. |

Architectural boundary: **ADF** handles ingestion, orchestration, and scheduling (it can transform,
but is not the primary transformation engine). **Databricks** owns large-scale Spark/Delta
processing, identity resolution, and feature engineering. **dbt** owns SQL-based business modeling,
tests, documentation, and lineage on top of Gold.

## 7. Development Roadmap

Status legend: ✅ Completed · 🚧 In Progress · ⏳ Planned

| Phase | Description | Status |
|-------|-------------|--------|
| 0 | Repository foundation & architecture documentation | ✅ Completed |
| 1 | Synthetic data generator | ⏳ Planned |
| 2 | Terraform: core Azure infrastructure (dev) | ⏳ Planned |
| 3 | ADF ingestion pipelines (batch) | ⏳ Planned |
| 4 | Event Hubs streaming ingestion | ⏳ Planned |
| 5 | Databricks Bronze/Silver processing | 🚧 In Progress (Bronze implemented; Silver ⏳ Planned) |
| 6 | Identity resolution & canonical customer model | ⏳ Planned |
| 7 | dbt Gold marts (Customer 360, analytics) | ⏳ Planned |
| 8 | ML features & models | ⏳ Planned |
| 9 | AI reasoning/agent layer | ⏳ Planned |
| 10 | Power BI dashboards | ⏳ Planned |
| 11 | CI/CD automation | ⏳ Planned |

Nothing beyond Phase 0 is implemented. Do not assume any pipeline, notebook, model, or AI component
exists in this repository yet.

## 8. Repository Structure

```
insightstream/
├── architecture/       # Architecture docs, diagrams, and ADRs
├── infrastructure/      # Terraform IaC (structure only, not yet applied)
├── adf/                 # Azure Data Factory pipelines/datasets/linked services/triggers
├── databricks/          # Notebooks, PySpark source, jobs, workflows
├── dbt/                 # dbt project: staging → intermediate → marts
├── streaming/           # Event Hubs config and stream processing code
├── ml/                  # Feature engineering, training, models, evaluation
├── ai/                  # Prompts, agents, evaluation for the AI reasoning layer
├── data-generator/      # Synthetic data generator (code only; data is gitignored)
├── tests/               # Unit, integration, and data-quality tests
├── scripts/             # Operational/dev scripts
├── docs/                # Setup guides, data dictionary, runbooks, interview notes
└── .github/workflows/   # CI/CD (documentation for now)
```

Each directory has its own README explaining its purpose and current status.

## 9. Local Setup

This is a documentation/foundation-stage repository. There is nothing to run yet. As each phase is
implemented, this section will be updated with concrete setup steps (Python environment, Terraform
init, dbt profile setup, etc.). For now:

1. Copy `.env.example` to `.env` and leave placeholder values (no real secrets exist yet).
2. Review [architecture/architecture.md](architecture/architecture.md) to understand the target design.
3. Review [architecture/decisions/](architecture/decisions/) for the rationale behind key choices.

## 10. Security Principles

- Never commit secrets: passwords, access keys, connection strings, tokens, API keys, or `.env`
  files with real values. Only `.env.example` (placeholders) is committed.
- Azure Key Vault + Microsoft Entra ID (managed identities) are the intended credential-management
  pattern for all deployed components.
- Synthetic generated datasets are never committed — see `.gitignore`.
- Infrastructure configuration parameterizes environment-specific values (resource names, regions);
  these are never hardcoded into application code.

## 11. Cost-Awareness

This project is developed under a limited Azure credit budget. Development practices are
cost-conscious by design:

- Azure Databricks **Serverless** is used to avoid always-on cluster costs.
- No compute, networking, or storage is provisioned from this repository without explicit,
  deliberate action outside of source control (Azure Portal, reviewed `terraform apply`).
- Resources are torn down or scaled down when not actively in use.
- Terraform in this repository currently only defines structure/documentation — it has not been
  applied to any environment.

## 12. Future CI/CD

Planned pipeline (not yet implemented — see [.github/workflows/README.md](.github/workflows/README.md)):

```
Pull Request → Lint → Unit Tests → Data/SQL Tests → Terraform Validation
             → Build → Deploy to Dev → Test → Promote
```

## 13. Architecture Diagrams

Diagrams live in [architecture/diagrams/](architecture/diagrams/) (placeholder for now — diagrams
will be added as the platform is built out).

---

## Environments

| Environment | Status |
|-------------|--------|
| dev  | Active (Azure Portal-provisioned; not yet managed by Terraform) |
| test | Planned |
| prod | Planned |

Current dev resources (names only — never hardcoded into app code, referenced here for context):
`insightstream-dev-rg`, `stinsightstreamdev01`, `adf-insightstream-dev`, `dbw-insightstream-dev`,
`kv-insightstream-dev`.

## License

MIT — see [LICENSE](LICENSE).
