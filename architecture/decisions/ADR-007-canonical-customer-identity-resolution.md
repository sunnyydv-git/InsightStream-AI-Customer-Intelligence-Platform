# ADR-007: Canonical Customer Model and Identity Resolution

## Context

Customer data enters the platform from three separate domains (e-commerce, fintech, SaaS) plus
shared entities (addresses, preferences, support tickets, campaigns). The same real-world customer
may appear with different identifiers, contact details, or profile data across domains. Without
resolving these into a single identity, a true "Customer 360" is impossible.

## Decision

Perform **identity resolution** in the Silver layer, producing a **canonical customer model**: a
single, deduplicated, cross-domain representation of each customer, keyed by a stable canonical
customer ID, which downstream Gold models (especially Customer 360) are built on.

## Why

- Identity resolution logically belongs in Silver: it requires already-cleaned, standardized,
  deduplicated per-domain data as input, and its output (the canonical model) is itself a trusted,
  conformed entity — the definition of Silver.
- Centralizing identity resolution in one place (rather than repeating matching logic in every
  Gold model) ensures a single consistent definition of "who is this customer" across analytics,
  ML, and AI consumers.
- Spark/Databricks is well suited to the matching/blocking logic (deterministic and, later,
  probabilistic matching) that identity resolution typically requires at scale.

## Alternatives Considered

- **Resolve identity at query time in Gold/dbt**: rejected — would force every downstream model to
  re-implement matching logic, and SQL-only matching is a poor fit for more advanced (fuzzy/
  probabilistic) matching techniques.
- **Rely on a single domain's customer ID as the canonical key**: rejected — no single domain
  (e-commerce, fintech, SaaS) has visibility into customers from the other domains, so this would
  under-represent cross-domain customers.

## Consequences

- Silver-layer processing must include an explicit identity-resolution step, implemented in
  Databricks, producing a canonical customer ID and a mapping table from source-system identifiers
  to that canonical ID.
- Gold's Customer 360 model is built directly on top of the canonical customer model rather than
  joining raw per-domain customer tables.
- Identity-resolution logic (matching rules, confidence scoring, etc.) is a nontrivial component
  that will be designed and implemented incrementally — not fabricated ahead of time in this
  foundation phase.
