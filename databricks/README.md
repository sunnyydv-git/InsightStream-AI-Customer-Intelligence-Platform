# Databricks

Notebooks, reusable PySpark/Python source code, jobs, and workflows for lakehouse processing on
**Azure Databricks Serverless**.

## Status

⏳ Planned. No notebooks or processing code exist yet.

## Structure

```
databricks/
├── notebooks/   # Exploratory / orchestration notebooks
├── src/         # Reusable, testable Python/PySpark modules
├── jobs/        # Job definitions (Bronze/Silver/identity-resolution/feature-engineering jobs)
└── workflows/   # Databricks Workflows definitions
```

## Scope

Per [ADR-003](../architecture/decisions/ADR-003-azure-databricks-processing.md), Databricks owns:

- Bronze processing (Delta conversion, ingestion metadata, schema handling)
- Silver processing (cleaning, deduplication, standardization, enrichment)
- Identity resolution and the canonical customer model
  ([ADR-007](../architecture/decisions/ADR-007-canonical-customer-identity-resolution.md))
- ML feature engineering
- Streaming processing (Structured Streaming from Event Hubs)

## Principles

- Business logic belongs in `src/` as reusable, unit-testable modules; notebooks should be thin
  orchestration layers that call into `src/`.
- Databricks workspace URLs, tokens, and credentials are never hardcoded — supplied via
  environment configuration / Key Vault at runtime.
- Serverless compute is the default; avoid always-on interactive clusters (see
  [cost-awareness principles](../README.md#11-cost-awareness)).
