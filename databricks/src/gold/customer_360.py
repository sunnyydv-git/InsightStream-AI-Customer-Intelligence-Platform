"""Customer 360 Gold-layer base dimension."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_customer_360_base(
    identity_map: DataFrame,
    ecommerce_customers: DataFrame,
    fintech_customers: DataFrame,
    saas_customers: DataFrame,
) -> DataFrame:
    """Build the Customer 360 base dimension.

    Grain:
        One row per canonical_customer_id.

    The identity map provides the canonical customer bridge across
    E-commerce, FinTech, and SaaS.

    Source customer records are deduplicated by their business key
    before joining to the identity map.
    """

    # =========================================================
    # 1. Deduplicate source customer dimensions
    # =========================================================

    ecommerce_customers = (
        ecommerce_customers
        .dropDuplicates(["customer_id"])
    )

    fintech_customers = (
        fintech_customers
        .dropDuplicates(["cust_id"])
    )

    saas_customers = (
        saas_customers
        .dropDuplicates(["user_id"])
    )

    # =========================================================
    # 2. E-commerce customer profile
    # =========================================================

    ecommerce = (
        identity_map
        .filter(
            F.col("source_system") == "ecommerce"
        )
        .select(
            "canonical_customer_id",
            F.col("source_customer_id")
            .alias("ecommerce_customer_id"),
        )
        .join(
            ecommerce_customers,
            F.col("ecommerce_customer_id")
            == F.col("customer_id"),
            "left",
        )
        .select(
            "canonical_customer_id",

            F.col("first_name")
            .alias("ecommerce_first_name"),

            F.col("last_name")
            .alias("ecommerce_last_name"),

            F.col("email_address")
            .alias("ecommerce_email"),

            F.col("phone")
            .alias("ecommerce_phone"),

            F.col("date_of_birth")
            .alias("ecommerce_date_of_birth"),

            F.col("country")
            .alias("ecommerce_country"),

            F.col("acquisition_channel"),

            F.col("customer_tier"),

            F.col("customer_segment"),
        )
    )

    # =========================================================
    # 3. FinTech customer profile
    # =========================================================

    fintech = (
        identity_map
        .filter(
            F.col("source_system") == "fintech"
        )
        .select(
            "canonical_customer_id",
            F.col("source_customer_id")
            .alias("fintech_customer_id"),
        )
        .join(
            fintech_customers,
            F.col("fintech_customer_id")
            == F.col("cust_id"),
            "left",
        )
        .select(
            "canonical_customer_id",

            F.col("fname")
            .alias("fintech_first_name"),

            F.col("lname")
            .alias("fintech_last_name"),

            F.col("email_address")
            .alias("fintech_email"),

            F.col("mobile_no")
            .alias("fintech_phone"),

            F.col("dob")
            .alias("fintech_date_of_birth"),

            F.col("country_code")
            .alias("fintech_country"),

            F.col("risk_tier"),

            F.col("kyc_status"),
        )
    )

    # =========================================================
    # 4. SaaS customer profile
    # =========================================================

    saas = (
        identity_map
        .filter(
            F.col("source_system") == "saas"
        )
        .select(
            "canonical_customer_id",
            F.col("source_customer_id")
            .alias("saas_user_id"),
        )
        .join(
            saas_customers,
            F.col("saas_user_id")
            == F.col("user_id"),
            "left",
        )
        .select(
            "canonical_customer_id",

            F.col("given_name")
            .alias("saas_first_name"),

            F.col("surname")
            .alias("saas_last_name"),

            F.col("email")
            .alias("saas_email"),

            F.col("country")
            .alias("saas_country"),

            F.col("organization_id"),
        )
    )

    # =========================================================
    # 5. Domain presence
    # =========================================================

    presence = (
        identity_map
        .groupBy("canonical_customer_id")
        .agg(
            F.max(
                F.when(
                    F.col("source_system")
                    == "ecommerce",
                    1,
                ).otherwise(0)
            ).alias("has_ecommerce"),

            F.max(
                F.when(
                    F.col("source_system")
                    == "fintech",
                    1,
                ).otherwise(0)
            ).alias("has_fintech"),

            F.max(
                F.when(
                    F.col("source_system")
                    == "saas",
                    1,
                ).otherwise(0)
            ).alias("has_saas"),

            F.countDistinct(
                F.when(
                    F.col("source_system")
                    == "saas",
                    F.col("source_customer_id"),
                )
            ).alias("saas_user_count"),
        )
    )

    # =========================================================
    # 6. Combine all customer profiles
    # =========================================================

    result = (
        presence

        .join(
            ecommerce,
            "canonical_customer_id",
            "left",
        )

        .join(
            fintech,
            "canonical_customer_id",
            "left",
        )

        .join(
            saas,
            "canonical_customer_id",
            "left",
        )

        .select(
            "canonical_customer_id",

            # -------------------------------------------------
            # Unified identity
            # -------------------------------------------------

            F.coalesce(
                "ecommerce_first_name",
                "fintech_first_name",
                "saas_first_name",
            ).alias("first_name"),

            F.coalesce(
                "ecommerce_last_name",
                "fintech_last_name",
                "saas_last_name",
            ).alias("last_name"),

            F.coalesce(
                "ecommerce_email",
                "fintech_email",
                "saas_email",
            ).alias("email"),

            F.coalesce(
                "ecommerce_phone",
                "fintech_phone",
            ).alias("phone"),

            F.coalesce(
                "ecommerce_date_of_birth",
                "fintech_date_of_birth",
            ).alias("date_of_birth"),

            F.coalesce(
                "ecommerce_country",
                "fintech_country",
                "saas_country",
            ).alias("country"),

            # -------------------------------------------------
            # Domain presence
            # -------------------------------------------------

            "has_ecommerce",
            "has_fintech",
            "has_saas",
            "saas_user_count",

            # -------------------------------------------------
            # E-commerce attributes
            # -------------------------------------------------

            "acquisition_channel",
            "customer_tier",
            "customer_segment",

            # -------------------------------------------------
            # FinTech attributes
            # -------------------------------------------------

            "risk_tier",
            "kyc_status",
        )
    )

    # =========================================================
    # 7. Final grain enforcement
    # =========================================================

    return (
        result
        .groupBy("canonical_customer_id")
        .agg(
            F.first("first_name", ignorenulls=True)
            .alias("first_name"),

            F.first("last_name", ignorenulls=True)
            .alias("last_name"),

            F.first("email", ignorenulls=True)
            .alias("email"),

            F.first("phone", ignorenulls=True)
            .alias("phone"),

            F.first("date_of_birth", ignorenulls=True)
            .alias("date_of_birth"),

            F.first("country", ignorenulls=True)
            .alias("country"),

            F.first("has_ecommerce")
            .alias("has_ecommerce"),

            F.first("has_fintech")
            .alias("has_fintech"),

            F.first("has_saas")
            .alias("has_saas"),

            F.first("saas_user_count")
            .alias("saas_user_count"),

            F.first(
                "acquisition_channel",
                ignorenulls=True,
            ).alias("acquisition_channel"),

            F.first(
                "customer_tier",
                ignorenulls=True,
            ).alias("customer_tier"),

            F.first(
                "customer_segment",
                ignorenulls=True,
            ).alias("customer_segment"),

            F.first(
                "risk_tier",
                ignorenulls=True,
            ).alias("risk_tier"),

            F.first(
                "kyc_status",
                ignorenulls=True,
            ).alias("kyc_status"),
        )
    )