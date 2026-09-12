# Data Generator

Synthetic data generator that produces realistic, multi-domain customer data for InsightStream to
ingest.

## Status

⏳ Planned. No generator code exists yet.

## Structure

```
data-generator/
├── src/       # Generator source code
├── config/    # Generation configuration (row counts, seeds, domain mix, etc.)
├── schemas/   # Table schema definitions
└── tests/     # Tests for generator logic
```

## Scope

The generator will produce approximately:

- ~178,136 rows across 24 tables, ~310 files, ~11 MB total
- **E-commerce** (~60%): `ecommerce_customers`, `orders`, `order_items`, `payments`, `products`,
  `reviews`, `returns`, `cart_events`, `web_events`
- **FinTech** (~25%): `fintech_customers`, `accounts`, `cards`, `transactions`, `fraud_events`
- **SaaS** (~15%): `saas_customers`, `organizations`, `subscriptions`, `invoices`, `usage_events`
- **Shared**: `customer_addresses`, `customer_preferences`, `support_tickets`, `campaigns`,
  `campaign_events`

The generator will also produce `generator_truth/` and `metadata/` assets to support validation and
reproducibility of generated data.

## Important: Generated Data Is Not Committed

Generated datasets (`output/`, `generator_truth/`, `metadata/`, and any `.csv`/`.parquet`/`.jsonl`
files they produce) are excluded via `.gitignore`. Only generator **code, configuration, schemas,
documentation, and tests** are committed to this repository.

## Principles

- Generation should be deterministic given a fixed seed (`DATA_GENERATOR_SEED`), so results are
  reproducible without being committed.
- Schema definitions here are the source of truth for what each generated table looks like, and
  should stay in sync with downstream ingestion expectations.
