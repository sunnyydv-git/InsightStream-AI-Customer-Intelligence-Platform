"""
Bronze ingestion configuration.

This is the single place that lists every Raw source table currently being ingested into
Bronze. Adding a new table to Bronze means adding one entry here — not writing a new notebook.

Nothing in this file is a secret. The storage account name is a resource name (see root
README "Environments" section), not a credential — access is granted through the existing
Unity Catalog external location + managed identity/service credential, not a storage key.
"""

import os
from dataclasses import dataclass

# ADLS Gen2 storage account backing the `raw` container, via the existing Unity Catalog
# external location. No storage keys, SAS tokens, or mounts are used to read this path —
# access is governed entirely by Unity Catalog + the workspace's managed identity.
#
# Read from the `ADLS_ACCOUNT_NAME` env var / Databricks job parameter (see .env.example)
# rather than hardcoded here, since the two known references to this resource in the repo
# disagree (root README lists `stinsightstreamdev01`; .env.example lists `insightstream`).
# Confirm the real value against the Unity Catalog external location before running.
RAW_STORAGE_ACCOUNT = os.environ.get("ADLS_ACCOUNT_NAME", "stinsightstreamdev01")
RAW_CONTAINER = os.environ.get("ADLS_FILESYSTEM_RAW", "raw")

# Unity Catalog destination for all Bronze tables.
BRONZE_CATALOG = "insightstream_dev"
BRONZE_SCHEMA = "bronze"


@dataclass(frozen=True)
class BronzeTableConfig:
    """One Raw -> Bronze mapping."""

    domain: str  # e.g. "ecommerce", "fintech", "saas", "shared"
    source_table: str  # folder name under raw/<domain>/
    bronze_table: str  # destination table name under insightstream_dev.bronze
    source_format: str = "parquet"

    @property
    def raw_path(self) -> str:
        """abfss:// path to the source data in ADLS Gen2 Raw, via the UC external location."""
        return (
            f"abfss://{RAW_CONTAINER}@{RAW_STORAGE_ACCOUNT}.dfs.core.windows.net/"
            f"{self.domain}/{self.source_table}"
        )

    @property
    def full_bronze_table_name(self) -> str:
        return f"{BRONZE_CATALOG}.{BRONZE_SCHEMA}.{self.bronze_table}"


# Every Raw table currently landed by the data generator / ADF, and its Bronze destination.
# Bronze table names are prefixed by domain to avoid collisions (e.g. ecommerce vs. saas
# both have a `customers` source table).
BRONZE_TABLES: list[BronzeTableConfig] = [
    # --- E-commerce ---
    BronzeTableConfig("ecommerce", "customers", "ecommerce_customers"),
    BronzeTableConfig("ecommerce", "products", "ecommerce_products"),
    BronzeTableConfig("ecommerce", "orders", "ecommerce_orders"),
    BronzeTableConfig("ecommerce", "order_items", "ecommerce_order_items"),
    BronzeTableConfig("ecommerce", "payments", "ecommerce_payments"),
    BronzeTableConfig("ecommerce", "returns", "ecommerce_returns"),
    BronzeTableConfig("ecommerce", "reviews", "ecommerce_reviews"),
    BronzeTableConfig("ecommerce", "web_events", "ecommerce_web_events"),
    BronzeTableConfig("ecommerce", "cart_events", "ecommerce_cart_events"),
    # --- FinTech ---
    BronzeTableConfig("fintech", "customers", "fintech_customers"),
    BronzeTableConfig("fintech", "accounts", "fintech_accounts"),
    BronzeTableConfig("fintech", "cards", "fintech_cards"),
    BronzeTableConfig("fintech", "transactions", "fintech_transactions"),
    BronzeTableConfig("fintech", "fraud_events", "fintech_fraud_events"),
    # --- SaaS ---
    BronzeTableConfig("saas", "customers", "saas_customers"),
    BronzeTableConfig("saas", "organizations", "saas_organizations"),
    BronzeTableConfig("saas", "subscriptions", "saas_subscriptions"),
    BronzeTableConfig("saas", "invoices", "saas_invoices"),
    BronzeTableConfig("saas", "usage_events", "saas_usage_events"),
    # --- Shared ---
    BronzeTableConfig("shared", "customer_addresses", "shared_customer_addresses"),
    BronzeTableConfig("shared", "customer_preferences", "shared_customer_preferences"),
    BronzeTableConfig("shared", "support_tickets", "shared_support_tickets"),
    BronzeTableConfig("shared", "campaigns", "shared_campaigns"),
    BronzeTableConfig("shared", "campaign_events", "shared_campaign_events"),
]


def get_table_config(bronze_table: str) -> BronzeTableConfig:
    """Look up a single table config by its Bronze table name (for single-table runs)."""
    for cfg in BRONZE_TABLES:
        if cfg.bronze_table == bronze_table:
            return cfg
    raise ValueError(f"No Bronze table config found for '{bronze_table}'")
