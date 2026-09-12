# ADR-002: ADLS Gen2 as Data Lake Storage

## Context

The lakehouse architecture ([ADR-001](ADR-001-lakehouse-first-architecture.md)) requires a
foundational storage layer that holds Raw, Bronze, Silver, and Gold data, is Delta-Lake-compatible,
and integrates natively with Databricks and ADF.

## Decision

Use **Azure Data Lake Storage Gen2** as the single storage layer underlying all medallion zones
(Raw, Bronze, Silver, Gold), organized as separate containers/filesystems per zone.

## Why

- ADLS Gen2 provides a hierarchical namespace over Blob Storage, giving POSIX-like directory
  semantics that Spark and Delta Lake rely on for efficient reads/writes.
- Native, first-class integration with Databricks and ADF — no extra connectors required.
- Supports fine-grained access control (POSIX ACLs + Entra ID / RBAC) needed to separate access
  across zones and domains.
- Cost-effective at rest, with tiering options if needed later.

## Alternatives Considered

- **Standard Blob Storage (flat namespace)**: cheaper in theory, but lacks the hierarchical
  namespace performance benefits and directory-level ACLs that Spark workloads benefit from.
- **Multiple storage accounts per zone**: considered for isolation, but adds operational overhead
  disproportionate to this project's scale; a single account with separate containers per zone is
  sufficient and simpler to manage under Terraform.

## Consequences

- One storage account (`stinsightstreamdev01` in dev) with containers per medallion zone
  (`raw`, `bronze`, `silver`, `gold`, plus `quarantine`).
- Access control and lifecycle policies will be defined per-container as the platform matures.
- Any future move to a different storage pattern (e.g., per-domain accounts) would require a
  follow-up ADR.
