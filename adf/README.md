# Azure Data Factory (ADF)

Source-controlled definitions for ADF: pipelines, datasets, linked services, and triggers.

## Status

⏳ Planned. No ADF definitions exist yet. This directory provides the location where actual
exported/managed Git-integrated ADF definitions will be added as pipelines are built — nothing is
fabricated ahead of implementation.

## Structure

```
adf/
├── pipelines/         # Pipeline definitions (JSON, via ADF Git integration)
├── datasets/          # Dataset definitions
├── linked-services/   # Linked service definitions (connections; credentials via Key Vault)
└── triggers/          # Schedule/event triggers
```

## Scope

Per [ADR-004](../architecture/decisions/ADR-004-adf-batch-ingestion.md), ADF is responsible for
**ingestion, orchestration, and scheduling** — not the primary transformation engine. Heavy
transformation logic lives in [databricks/](../databricks/) and [dbt/](../dbt/).

## Principles

- Linked service connection details are parameterized and backed by Azure Key Vault; no
  connection strings or credentials are committed.
- Definitions here should reflect what is actually configured in the `dev` ADF instance
  (`adf-insightstream-dev`) via Git integration, not speculative pipelines.
