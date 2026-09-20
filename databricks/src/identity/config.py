"""Configuration for the Silver customer identity-map bootstrap job."""

from dataclasses import dataclass

CATALOG = "insightstream_dev"
SILVER_SCHEMA = "silver"
IDENTITY_MAP_TABLE = "customer_identity_map"


@dataclass(frozen=True)
class CustomerIdentitySourceConfig:
    """Column mapping from one Silver customer table to the common identity shape."""

    source_system: str
    source_table: str
    customer_id_column: str
    email_column: str
    phone_column: str | None
    first_name_column: str
    last_name_column: str
    date_of_birth_column: str | None
    country_column: str
    transformed_at_column: str = "_transformed_at"

    @property
    def full_table_name(self) -> str:
        return f"{CATALOG}.{SILVER_SCHEMA}.{self.source_table}"


CUSTOMER_IDENTITY_SOURCES: list[CustomerIdentitySourceConfig] = [
    CustomerIdentitySourceConfig(
        "ecommerce",
        "ecommerce_customers",
        "customer_id",
        "email_address",
        "phone",
        "first_name",
        "last_name",
        "date_of_birth",
        "country",
    ),
    CustomerIdentitySourceConfig(
        "fintech",
        "fintech_customers",
        "cust_id",
        "email_address",
        "mobile_no",
        "fname",
        "lname",
        "dob",
        "country_code",
    ),
    CustomerIdentitySourceConfig(
        "saas",
        "saas_customers",
        "user_id",
        "email",
        None,
        "given_name",
        "surname",
        None,
        "country",
    ),
]


def full_identity_map_table_name() -> str:
    """Return the Unity Catalog name of the sole MVP identity-map output."""
    return f"{CATALOG}.{SILVER_SCHEMA}.{IDENTITY_MAP_TABLE}"


def get_identity_table(table_name: str) -> str:
    """Validate the single-table selection used by the orchestration notebook."""
    if table_name != IDENTITY_MAP_TABLE:
        raise ValueError(f"No identity table config found for '{table_name}'")
    return table_name
