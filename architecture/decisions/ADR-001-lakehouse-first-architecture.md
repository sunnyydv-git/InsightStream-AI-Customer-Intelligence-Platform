# ADR-001: Lakehouse-first Architecture

## Context

InsightStream needs a data platform that can handle batch and streaming ingestion, large-scale
transformation, and serve both BI and AI/ML workloads on the same underlying data, while remaining
affordable to run on a limited Azure credit budget.

## Decision

Adopt a **lakehouse-first architecture** built on ADLS Gen2 + Delta Lake + Azure Databricks, with
dbt for business modeling. Azure Synapse is explicitly **not** part of this architecture.

## Why

- A single storage layer (ADLS Gen2 + Delta) serves both data-warehouse-style analytics and
  data-science/ML workloads, avoiding duplicated pipelines for each.
- Delta Lake provides ACID transactions, schema enforcement, and time travel directly on open file
  formats, without requiring a proprietary warehouse engine.
- Databricks Serverless lets compute scale to zero, which matters under a constrained budget.
- This pattern (medallion + lakehouse) reflects current industry practice for modern data
  platforms, making the project a stronger portfolio demonstration.

## Alternatives Considered

- **Azure Synapse Analytics**: a valid alternative, but adds a second compute/storage paradigm
  (dedicated SQL pools) alongside Spark, increasing cost and architectural complexity without a
  corresponding benefit for this project's scale.
- **Pure data warehouse (e.g., Synapse SQL only, no lake)**: simpler for BI, but poorly suited to
  ML feature engineering, streaming, and semi-structured data.

## Consequences

- All transformation logic is split between Databricks (Spark/Delta, technical + identity
  resolution) and dbt (SQL business modeling), rather than living in a single warehouse engine.
- The team must manage two processing paradigms (Spark notebooks/jobs and dbt SQL models) instead
  of one, in exchange for flexibility and cost control.
- Synapse-specific skills are not exercised by this project; this is an intentional scope decision.
