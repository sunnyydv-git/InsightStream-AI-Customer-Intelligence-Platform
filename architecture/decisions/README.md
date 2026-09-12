# Architecture Decision Records (ADRs)

This directory records significant architectural decisions for InsightStream, why they were made,
what alternatives were considered, and their consequences.

## Format

Each ADR follows this structure:

- **Context** — the situation that prompted the decision
- **Decision** — what was decided
- **Why** — the reasoning behind it
- **Alternatives Considered** — other options and why they were not chosen
- **Consequences** — trade-offs, follow-on work, or constraints introduced

## Index

| ADR | Title |
|-----|-------|
| [001](ADR-001-lakehouse-first-architecture.md) | Lakehouse-first architecture |
| [002](ADR-002-adls-gen2-storage.md) | ADLS Gen2 as data lake storage |
| [003](ADR-003-azure-databricks-processing.md) | Azure Databricks for lakehouse processing |
| [004](ADR-004-adf-batch-ingestion.md) | ADF for batch ingestion/orchestration |
| [005](ADR-005-dbt-business-modeling.md) | dbt for business modeling |
| [006](ADR-006-medallion-architecture.md) | Medallion architecture |
| [007](ADR-007-canonical-customer-identity-resolution.md) | Canonical Customer Model and Identity Resolution |

New ADRs should be added incrementally as new significant decisions are made, numbered
sequentially.
