# ADR-005: dbt for Business Modeling

## Context

Gold-layer data produced by Databricks needs a layer of business-facing modeling — metrics,
dimensional models, documentation, and tests — that is easy for analytics engineers to read,
review, and extend using SQL, with strong lineage and testing built in.

## Decision

Use **dbt** for all SQL-based business transformations on top of Gold, structured as
staging → intermediate → marts.

## Why

- dbt is the standard tool for SQL-first business modeling: version-controlled models, built-in
  testing, auto-generated documentation, and lineage graphs.
- Keeping business logic (metrics definitions, dimensional marts) in SQL/dbt — separate from
  Spark/Python in Databricks — gives a clear boundary: Databricks handles technical/large-scale
  processing and identity resolution; dbt handles business semantics on top of already-clean Gold
  data.
- dbt tests provide a lightweight, declarative way to enforce data-quality expectations on
  business models (uniqueness, referential integrity, accepted values, etc.).

## Alternatives Considered

- **Doing business modeling entirely in Databricks notebooks/SQL**: possible, but loses dbt's
  testing/documentation/lineage tooling and blurs the boundary between technical and business
  transformation layers.
- **Stored procedures / views managed manually**: no version control, testing, or lineage —
  unsuitable for a project meant to demonstrate modern engineering practice.

## Consequences

- The dbt project lives under [dbt/](../../dbt/) with `models/staging`, `models/intermediate`,
  and `models/marts`, plus `tests/`, `macros/`, `seeds/`, and `snapshots/`.
- dbt models are expected to read from Gold Delta tables (via the configured warehouse/lakehouse
  connection) rather than duplicating Silver-layer cleaning logic.
- No dbt models are implemented yet; the structure exists ahead of implementation intentionally.
