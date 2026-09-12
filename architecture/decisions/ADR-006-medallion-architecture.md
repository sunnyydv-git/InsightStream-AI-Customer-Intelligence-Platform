# ADR-006: Medallion Architecture

## Context

Data arrives from many heterogeneous source systems (e-commerce, fintech, SaaS, shared entities)
via both batch and streaming paths, in varying quality and structure. The platform needs a
consistent, auditable way to progressively refine this data into business-ready outputs.

## Decision

Adopt the **medallion architecture** (Raw → Bronze → Silver → Gold) as the organizing structure
for all data as it moves through the lakehouse, with an additional **Quarantine** zone alongside
Bronze for records that fail technical validation.

## Why

- Each layer has a single, clear responsibility (see [architecture.md](../architecture.md)),
  which keeps transformation logic modular and testable instead of one monolithic transformation.
- **Raw** preserves an immutable copy of source data, enabling replay and audit regardless of bugs
  introduced downstream.
- **Bronze/Quarantine** separates technically valid data from invalid data early, preventing bad
  records from silently propagating.
- **Silver** is the natural home for identity resolution and canonical modeling, since it operates
  on already-standardized, deduplicated data.
- **Gold** gives consumers (dbt, ML, AI, BI) a stable, business-ready contract, decoupling them
  from upstream technical detail.
- This is a widely adopted pattern (Databricks' own reference architecture), which strengthens the
  project as a demonstration of industry-standard practice.

## Alternatives Considered

- **Two-layer (raw + curated) model**: simpler, but conflates technical cleaning with business
  modeling and identity resolution, making the pipeline harder to reason about and test.
- **Skipping Quarantine**: rejected because silently dropping or failing on invalid records
  reduces auditability; explicit quarantine supports debugging and data-quality reporting.

## Consequences

- Every dataset in the platform is expected to pass through Raw → Bronze → Silver → Gold in order;
  no layer is skipped.
- Identity resolution and canonical customer modeling are explicitly placed in Silver (see
  [ADR-007](ADR-007-canonical-customer-identity-resolution.md)), not Bronze or Gold.
- Storage costs scale with the number of layers retained; lifecycle/retention policies for Raw and
  Bronze will need to be defined as the project matures (tracked as future work, not yet
  implemented).
