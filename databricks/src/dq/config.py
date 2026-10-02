"""Data quality configuration for InsightStream."""

DQ_CONFIG = {
    "gold.customer_360": {
        "primary_key": ["canonical_customer_id"],
        "required_columns": [
            "canonical_customer_id",
        ],
    },
    "gold.ecommerce_metrics": {
        "primary_key": [
            "source_customer_id",
            "currency",
        ],
        "required_columns": [
            "source_customer_id",
        ],
    },
    "gold.fintech_customer_metrics": {
        "primary_key": [
            "cust_id",
            "normalized_currency",
        ],
        "required_columns": [
            "cust_id",
        ],
    },
    "gold.fintech_account_metrics": {
        "primary_key": [
            "cust_id",
            "normalized_currency",
        ],
        "required_columns": [
            "cust_id",
        ],
    },
    "gold.fintech_card_metrics": {
        "primary_key": [
            "cust_id",
            "normalized_currency",
        ],
        "required_columns": [
            "cust_id",
        ],
    },
    "gold.fintech_fraud_metrics": {
        "primary_key": [
            "cust_id",
        ],
        "required_columns": [
            "cust_id",
        ],
    },
    "gold.saas_subscription_metrics": {
        "primary_key": [
            "organization_id",
        ],
        "required_columns": [
            "organization_id",
        ],
    },
    "gold.saas_usage_metrics": {
        "primary_key": [
            "user_id",
            "organization_id",
        ],
        "required_columns": [
            "user_id",
        ],
    },
    "gold.saas_billing_metrics": {
        "primary_key": [
            "organization_id",
            "normalized_currency",
        ],
        "required_columns": [
            "organization_id",
        ],
    },
}