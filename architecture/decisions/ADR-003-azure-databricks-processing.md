# ADR-003: Azure Databricks for Lakehouse Processing

## Context

The platform needs an engine for large-scale transformation, technical standardization, identity
resolution, feature engineering, and streaming processing across Raw → Bronze → Silver.

## Decision

Use **Azure Databricks (Serverless compute)** with **Spark and Delta Lake** as the primary
processing engine for Bronze and Silver layers, identity resolution, and ML feature engineering.

## Why

- Databricks is the reference implementation for Delta Lake and offers the tightest integration
  with it (optimized writes, auto-compaction, change data feed).
- Spark's DataFrame/SQL APIs are well suited to the deduplication, standardization, enrichment, and
  identity-resolution logic required in Silver.
- **Serverless** compute means no idle clusters running up cost — compute spins up per job/query
  and scales to zero, which matters under a limited Azure credit budget (see cost-awareness
  principles in the root README).
- Supports both batch and structured streaming from the same codebase, matching the platform's
  dual batch/streaming ingestion paths.

## Alternatives Considered

- **Azure Synapse Spark pools**: excluded along with Synapse generally (see ADR-001).
- **Self-managed Spark clusters (e.g., on AKS)**: far more operational overhead for a
  single-engineer portfolio project, with no corresponding benefit.
- **Doing all transformation in dbt/SQL only**: dbt is SQL-first and not well suited to
  streaming, complex identity-resolution logic, or ML feature engineering.

## Consequences

- Databricks Serverless is the default; interactive all-purpose clusters are avoided unless
  explicitly needed for development, and are expected to be terminated when not in use.
- Notebooks and reusable code live under [databricks/](../../databricks/), separated into
  notebooks (exploration/orchestration) and `src/` (reusable, testable Python/PySpark modules).
- Workspace URLs, tokens, and credentials are never hardcoded — they are supplied via environment
  configuration / Key Vault at runtime.
