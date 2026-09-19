"""Configuration for the Bronze -> Silver bootstrap transformation."""

from dataclasses import dataclass

BRONZE_CATALOG = "insightstream_dev"
BRONZE_SCHEMA = "bronze"
SILVER_CATALOG = "insightstream_dev"
SILVER_SCHEMA = "silver"


@dataclass(frozen=True)
class SilverTableConfig:
    """One Bronze -> Silver mapping and its conservative deduplication rule.

    ``business_key_columns`` are evaluated after column-name normalization. If any configured
    key is absent in a source schema, transformation safely falls back to exact-row
    deduplication rather than making an assumption about an alternate key.
    """

    bronze_table: str
    silver_table: str
    business_key_columns: tuple[str, ...] = ()

    @property
    def full_bronze_table_name(self) -> str:
        return f"{BRONZE_CATALOG}.{BRONZE_SCHEMA}.{self.bronze_table}"

    @property
    def full_silver_table_name(self) -> str:
        return f"{SILVER_CATALOG}.{SILVER_SCHEMA}.{self.silver_table}"


# The Silver target names deliberately match their Bronze source names. Keys are table-specific
# identifiers from the synthetic domains; a table whose expected key is unavailable is only
# exact-row deduplicated by the transformation module.
SILVER_TABLES: list[SilverTableConfig] = [
    # E-commerce
    SilverTableConfig("ecommerce_customers", "ecommerce_customers", ("customer_id",)),
    SilverTableConfig("ecommerce_products", "ecommerce_products", ("product_id",)),
    SilverTableConfig("ecommerce_orders", "ecommerce_orders", ("order_id",)),
    SilverTableConfig("ecommerce_order_items", "ecommerce_order_items", ("order_item_id",)),
    SilverTableConfig("ecommerce_payments", "ecommerce_payments", ("payment_id",)),
    SilverTableConfig("ecommerce_returns", "ecommerce_returns", ("return_id",)),
    SilverTableConfig("ecommerce_reviews", "ecommerce_reviews", ("review_id",)),
    SilverTableConfig("ecommerce_web_events", "ecommerce_web_events", ("event_id",)),
    SilverTableConfig("ecommerce_cart_events", "ecommerce_cart_events", ("event_id",)),
    # FinTech
    SilverTableConfig("fintech_customers", "fintech_customers", ("customer_id",)),
    SilverTableConfig("fintech_accounts", "fintech_accounts", ("account_id",)),
    SilverTableConfig("fintech_cards", "fintech_cards", ("card_id",)),
    SilverTableConfig("fintech_transactions", "fintech_transactions", ("transaction_id",)),
    SilverTableConfig("fintech_fraud_events", "fintech_fraud_events", ("fraud_event_id",)),
    # SaaS
    SilverTableConfig("saas_customers", "saas_customers", ("customer_id",)),
    SilverTableConfig("saas_organizations", "saas_organizations", ("organization_id",)),
    SilverTableConfig("saas_subscriptions", "saas_subscriptions", ("subscription_id",)),
    SilverTableConfig("saas_invoices", "saas_invoices", ("invoice_id",)),
    SilverTableConfig("saas_usage_events", "saas_usage_events", ("event_id",)),
    # Shared
    SilverTableConfig("shared_customer_addresses", "shared_customer_addresses", ("address_id",)),
    SilverTableConfig("shared_customer_preferences", "shared_customer_preferences", ("preference_id",)),
    SilverTableConfig("shared_support_tickets", "shared_support_tickets", ("ticket_id",)),
    SilverTableConfig("shared_campaigns", "shared_campaigns", ("campaign_id",)),
    SilverTableConfig("shared_campaign_events", "shared_campaign_events", ("event_id",)),
]


def get_table_config(silver_table: str) -> SilverTableConfig:
    """Look up a mapping by its Silver destination table for single-table runs."""
    for config in SILVER_TABLES:
        if config.silver_table == silver_table:
            return config
    raise ValueError(f"No Silver table config found for '{silver_table}'")
