# Databricks

Notebooks, reusable PySpark/Python source code, jobs, and workflows for lakehouse processing on
**Azure Databricks Serverless**.

## Status

🚧 In Progress. **Bronze ingestion is implemented** (see below). Silver, identity resolution, ML
feature engineering, and streaming processing are still ⏳ Planned.

## Structure

```
databricks/
├── notebooks/
│   └── bronze_ingestion.py   # Thin orchestration notebook — calls into src/bronze
├── src/
│   └── bronze/                # Reusable Bronze ingestion module
│       ├── config.py           # Registry of Raw -> Bronze table mappings
│       └── ingestion.py        # Read Raw Parquet, add metadata, write Delta to Unity Catalog
├── jobs/         # Job definitions (Bronze/Silver/identity-resolution/feature-engineering jobs)
└── workflows/    # Databricks Workflows definitions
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

## Bronze Layer (Implemented)

### What Bronze means here

Bronze is the **technical landing layer** inside the lakehouse: source data becomes a queryable
Delta table with almost no interpretation of its meaning. Per [ADR-006](../architecture/decisions/ADR-006-medallion-architecture.md),
Bronze's single responsibility is Delta conversion, ingestion metadata, and schema handling —
nothing else. Business cleaning, deduplication, standardization, and identity resolution are
explicitly out of scope for Bronze and belong to Silver, which is not implemented yet.

Concretely, the current Bronze implementation:

- Reads the existing Parquet files under ADLS Gen2 `raw/<domain>/<table>`.
- Writes them as Delta tables in Unity Catalog (`insightstream_dev.bronze`).
- Adds ingestion metadata columns only.
- Does **not** rename, cast, clean, deduplicate, or drop any source column or row.
- Uses `overwrite` mode — this is a bootstrap/MVP load, not an incremental pipeline. Append/merge
  (CDC-style) loading is future work once Raw lands data incrementally via ADF.

### Why Delta Lake for Bronze

- Delta gives every Bronze table ACID writes, schema enforcement, and time travel over data that
  started as plain Parquet files — without that, a partial/failed write could leave a table
  half-overwritten with no way to recover the prior version.
- It's the native table format for Unity Catalog and Databricks (see
  [ADR-003](../architecture/decisions/ADR-003-azure-databricks-processing.md)), so no extra
  connectors or table formats are introduced.
- Silver and Gold (when implemented) will read Bronze as governed Delta tables through Unity
  Catalog rather than re-parsing raw files, which is only possible once Raw has been converted to
  Delta somewhere in the pipeline — that's Bronze's job.

### Why Bronze preserves source data as-is

Bronze intentionally does not "fix" anything. If a business rule or cleaning step later turns out
to be wrong, Bronze still holds an unmodified, replayable copy of what Raw contained (in Delta
form), so Silver can be recomputed from scratch without re-ingesting from source systems. Mixing
cleaning logic into the ingestion step would also make a single reusable ingestion path
impossible — every table would need its own bespoke transformation code.

### Ingestion metadata

Every Bronze table has three columns appended to the original source schema:

| Column            | Meaning |
|-------------------|---------|
| `_ingested_at`    | UTC timestamp when this row was written to Bronze (`current_timestamp()`). |
| `_source_file`    | The specific Raw file this row was read from (`input_file_name()`), for traceability back to a physical file. |
| `_ingestion_date` | Calendar date of ingestion (`current_date()`), useful for partition pruning once Bronze moves to incremental loads. |

These are purely technical/audit columns — they carry no business meaning and are never used for
business logic downstream.

### Implemented Bronze tables

All tables use the `insightstream_dev.bronze` schema in Unity Catalog. Raw source paths are
relative to the `raw` ADLS Gen2 container.

| Domain     | Raw source                          | Bronze table                          |
|------------|--------------------------------------|-----------------------------------------|
| E-commerce | `raw/ecommerce/customers`            | `insightstream_dev.bronze.ecommerce_customers` |
| E-commerce | `raw/ecommerce/products`             | `insightstream_dev.bronze.ecommerce_products` |
| E-commerce | `raw/ecommerce/orders`               | `insightstream_dev.bronze.ecommerce_orders` |
| E-commerce | `raw/ecommerce/order_items`          | `insightstream_dev.bronze.ecommerce_order_items` |
| E-commerce | `raw/ecommerce/payments`             | `insightstream_dev.bronze.ecommerce_payments` |
| E-commerce | `raw/ecommerce/returns`              | `insightstream_dev.bronze.ecommerce_returns` |
| E-commerce | `raw/ecommerce/reviews`              | `insightstream_dev.bronze.ecommerce_reviews` |
| E-commerce | `raw/ecommerce/web_events`           | `insightstream_dev.bronze.ecommerce_web_events` |
| E-commerce | `raw/ecommerce/cart_events`          | `insightstream_dev.bronze.ecommerce_cart_events` |
| FinTech    | `raw/fintech/customers`              | `insightstream_dev.bronze.fintech_customers` |
| FinTech    | `raw/fintech/accounts`               | `insightstream_dev.bronze.fintech_accounts` |
| FinTech    | `raw/fintech/cards`                  | `insightstream_dev.bronze.fintech_cards` |
| FinTech    | `raw/fintech/transactions`           | `insightstream_dev.bronze.fintech_transactions` |
| FinTech    | `raw/fintech/fraud_events`           | `insightstream_dev.bronze.fintech_fraud_events` |
| SaaS       | `raw/saas/customers`                 | `insightstream_dev.bronze.saas_customers` |
| SaaS       | `raw/saas/organizations`             | `insightstream_dev.bronze.saas_organizations` |
| SaaS       | `raw/saas/subscriptions`             | `insightstream_dev.bronze.saas_subscriptions` |
| SaaS       | `raw/saas/invoices`                  | `insightstream_dev.bronze.saas_invoices` |
| SaaS       | `raw/saas/usage_events`              | `insightstream_dev.bronze.saas_usage_events` |
| Shared     | `raw/shared/customer_addresses`      | `insightstream_dev.bronze.shared_customer_addresses` |
| Shared     | `raw/shared/customer_preferences`    | `insightstream_dev.bronze.shared_customer_preferences` |
| Shared     | `raw/shared/support_tickets`         | `insightstream_dev.bronze.shared_support_tickets` |
| Shared     | `raw/shared/campaigns`               | `insightstream_dev.bronze.shared_campaigns` |
| Shared     | `raw/shared/campaign_events`         | `insightstream_dev.bronze.shared_campaign_events` |

This is the authoritative list — it's generated from (and must stay in sync with)
[`src/bronze/config.py`](src/bronze/config.py).

### Raw → Bronze lineage

```
ADLS Gen2 Raw (Parquet)              e.g. raw/ecommerce/orders
        │
        ▼
Azure Databricks Serverless          databricks/notebooks/bronze_ingestion.py
  (spark.read.parquet)                 -> databricks/src/bronze/ingestion.py
        │
        ▼
+ _ingested_at / _source_file / _ingestion_date
        │
        ▼
Delta table (overwrite)
        │
        ▼
Unity Catalog                        insightstream_dev.bronze.ecommerce_orders
```

Access to `raw/` is granted entirely through the existing Unity Catalog external location and
the workspace's managed identity — no storage account keys, SAS tokens, or cluster mounts are
used anywhere in this implementation.

### Running it

See [`notebooks/bronze_ingestion.py`](notebooks/bronze_ingestion.py). It's a plain Python
notebook (Databricks "notebook source" format) meant to be run manually from a Databricks Repo
checkout on **Serverless** compute:

1. In the Databricks workspace, open `databricks/notebooks/bronze_ingestion.py` from this repo
   (added as a Databricks Repo).
2. Attach it to a **Serverless** compute (no cluster configuration needed).
3. Set the `bronze_table` widget to `all` to ingest every table in
   `src/bronze/config.py`, or to a single Bronze table name (e.g. `ecommerce_orders`) to
   (re)run just that one.
4. Run all cells. Each table is read from Raw, written as Delta with ingestion metadata, and its
   row count is printed.

No jobs/workflow definition exists yet for this — it is currently run manually, matching the
"MVP/bootstrap load" scope of this phase.
