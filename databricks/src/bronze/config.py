"""
Bronze ingestion configuration.

This is the single place that lists every Raw source table currently being ingested into
Bronze. Adding a new table to Bronze means adding one entry here — not writing a new notebook.

Nothing in this file is a secret. The storage account and container names are resource names
(see root README "Environments" section and .env.example), not credentials — read access to
ADLS Gen2 is granted entirely through the existing Unity Catalog Storage Credential and
External Location, not a storage key, SAS token, or mount.
"""

import os
from dataclasses import dataclass

# ADLS Gen2 location backing Raw, reached exclusively through the existing Unity Catalog
# configuration:
#
#   Databricks Serverless -> Unity Catalog -> Storage Credential (cred_insightstream_adls)
#   -> External Location (loc_insightstream_adls) -> Access Connector (ac-insightstream-dev)
#   -> ADLS Gen2 (stinsightstreamdev01)
#
# No storage account key, SAS token, or mount is configured anywhere in this module — Unity
# Catalog vends the credential automatically for any path underneath the registered External
# Location. That only works if the abfss:// path built here actually falls inside that
# location, so the values below must match it exactly:
#
#   abfss://insightstream@stinsightstreamdev01.dfs.core.windows.net/raw/...
#
# i.e. a single ADLS container named `insightstream` (per `ADLS_ACCOUNT_NAME` in
# .env.example — the name is a pre-existing repo convention, even though it denotes the
# container/filesystem, not the storage account), with `raw` as a folder inside it
# (`ADLS_FILESYSTEM_RAW`), not a separate container.
RAW_STORAGE_ACCOUNT = os.environ.get("AZURE_STORAGE_ACCOUNT", "stinsightstreamdev01")
RAW_CONTAINER = os.environ.get("ADLS_ACCOUNT_NAME", "insightstream")
RAW_ROOT_FOLDER = os.environ.get("ADLS_FILESYSTEM_RAW", "raw")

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
            f"{RAW_ROOT_FOLDER}/{self.domain}/{self.source_table}/"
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
