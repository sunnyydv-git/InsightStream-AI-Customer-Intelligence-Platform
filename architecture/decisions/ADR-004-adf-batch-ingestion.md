# ADR-004: ADF for Batch Ingestion/Orchestration

## Context

The platform ingests batch data from e-commerce, fintech, and SaaS source systems and needs a
reliable, schedulable way to move that data into ADLS Gen2 Raw, plus a way to orchestrate the
broader pipeline (Raw → Bronze → Silver → Gold → dbt).

## Decision

Use **Azure Data Factory (ADF)** for batch ingestion, pipeline orchestration, and scheduling. ADF
is intentionally scoped to ingestion/orchestration and is **not** the primary transformation
engine.

## Why

- ADF is Azure's native orchestration service with first-class connectors, triggers, and
  monitoring, and integrates cleanly with Databricks (notebook/job activities) and Key Vault
  (linked service credentials).
- Keeping ADF focused on ingestion/orchestration — rather than embedding heavy transformation logic
  in it — keeps transformation logic centralized, version-controlled, and testable in Databricks
  and dbt instead of scattered across ADF pipeline JSON.
- ADF's trigger/scheduling model fits the batch side of the dual batch/streaming ingestion
  architecture, complementing Event Hubs for streaming.

## Alternatives Considered

- **Databricks Workflows as sole orchestrator**: viable for the Bronze→Silver→Gold chain, but ADF
  is better suited to heterogeneous source-system connectivity and batch scheduling, and is the
  natural front door for ingestion in an Azure-native design.
- **Custom orchestration (e.g., Airflow)**: adds an extra service to provision, secure, and pay for,
  with no clear benefit over ADF for an Azure-native project.

## Consequences

- ADF pipeline/dataset/linked-service/trigger definitions are source-controlled under
  [adf/](../../adf/) as they are built (exported or managed via Git integration), rather than
  fabricated ahead of time.
- Any transformation logic that does end up in ADF (e.g., simple copy/format activities) should
  stay minimal and not duplicate Databricks/dbt responsibilities.
- Linked service connection details are parameterized and backed by Key Vault, never hardcoded.
