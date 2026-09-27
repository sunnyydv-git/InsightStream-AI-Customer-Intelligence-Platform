"""Configuration for the InsightStream Gold layer."""

from dataclasses import dataclass


GOLD_CATALOG = "insightstream_dev"
GOLD_SCHEMA = "gold"

SILVER_CATALOG = "insightstream_dev"
SILVER_SCHEMA = "silver"

@dataclass(frozen=True)
class GoldTableConfig:
    """Configuration for one Gold metric table."""

    name: str
    description: str

    @property
    def full_table_name(self) -> str:
        return f"{GOLD_CATALOG}.{GOLD_SCHEMA}.{self.name}"


GOLD_TABLES = {
    "ecommerce_customer_metrics": GoldTableConfig(
        name="ecommerce_customer_metrics",
        description="Customer-level e-commerce order metrics.",
    ),
    "ecommerce_payment_metrics": GoldTableConfig(
        name="ecommerce_payment_metrics",
        description="Customer-level e-commerce payment metrics.",
    ),
    "ecommerce_return_metrics": GoldTableConfig(
        name="ecommerce_return_metrics",
        description="Customer-level e-commerce return metrics.",
    ),
    "fintech_customer_metrics": GoldTableConfig(
        name="fintech_customer_metrics",
        description="Customer-level FinTech transaction metrics.",
    ),    
    "fintech_fraud_metrics": GoldTableConfig(
        name="fintech_fraud_metrics",
        description="Customer-level FinTech fraud event metrics.",
    ),
        "fintech_account_metrics": GoldTableConfig(
        name="fintech_account_metrics",
        description="Customer-level FinTech account metrics.",
    ),
    "fintech_card_metrics": GoldTableConfig(
    name="fintech_card_metrics",
    description="Customer-level FinTech card metrics.",
    ),
    "saas_subscription_metrics": GoldTableConfig(
    name="saas_subscription_metrics",
    description="Organization-level SaaS subscription metrics.",
    ),
    "saas_usage_metrics": GoldTableConfig(
    name="saas_usage_metrics",
    description="User-level SaaS product usage metrics.",
    ),
    "saas_billing_metrics": GoldTableConfig(
    name="saas_billing_metrics",
    description="Organization-level SaaS billing and invoice metrics.",
    ),
}