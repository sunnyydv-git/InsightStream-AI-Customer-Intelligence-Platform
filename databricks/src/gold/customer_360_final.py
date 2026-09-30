"""Final Customer 360 Gold model."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_customer_360_final(
    customer_360_base: DataFrame,
    identity_map: DataFrame,
    ecommerce_360: DataFrame,
    fintech_360: DataFrame,
    saas_360: DataFrame,
) -> DataFrame:
    """Build the final Customer 360 model.

    Grain:
        Exactly one row per canonical_customer_id.
    """

    # =========================================================
    # 1. Map E-commerce → canonical customer
    # =========================================================

    ecommerce_bridge = (
        identity_map
        .filter(F.col("source_system") == "ecommerce")
        .select(
            "canonical_customer_id",
            F.col("source_customer_id")
            .alias("ecommerce_customer_id"),
        )
        .dropDuplicates(["ecommerce_customer_id"])
    )

    ecommerce = (
        ecommerce_bridge
        .join(
            ecommerce_360,
            F.col("ecommerce_customer_id")
            == F.col("source_customer_id"),
            "left",
        )
        .drop("ecommerce_customer_id", "source_customer_id")
    )

    # =========================================================
    # 2. Map FinTech → canonical customer
    # =========================================================

    fintech_bridge = (
        identity_map
        .filter(F.col("source_system") == "fintech")
        .select(
            "canonical_customer_id",
            F.col("source_customer_id")
            .alias("fintech_customer_id"),
        )
        .dropDuplicates(["fintech_customer_id"])
    )

    fintech = (
        fintech_bridge
        .join(
            fintech_360,
            F.col("fintech_customer_id")
            == F.col("cust_id"),
            "left",
        )
        .drop("fintech_customer_id", "cust_id")
    )

    # =========================================================
    # 3. Map SaaS → canonical customer
    # =========================================================

    saas_bridge = (
        identity_map
        .filter(F.col("source_system") == "saas")
        .select(
            "canonical_customer_id",
            F.col("source_customer_id")
            .alias("saas_user_id"),
        )
        .dropDuplicates(["saas_user_id"])
    )

    saas = (
        saas_bridge
        .join(
            saas_360,
            F.col("saas_user_id")
            == F.col("user_id"),
            "left",
        )
        .drop("saas_user_id", "user_id")
    )

    # =========================================================
    # 4. Ensure each domain is one row per canonical customer
    # =========================================================

    ecommerce = (
        ecommerce
        .groupBy("canonical_customer_id")
        .agg(
            *[
                F.first(
                    F.col(column),
                    ignorenulls=True,
                ).alias(column)
                for column in ecommerce.columns
                if column != "canonical_customer_id"
            ]
        )
    )

    fintech = (
        fintech
        .groupBy("canonical_customer_id")
        .agg(
            *[
                F.first(
                    F.col(column),
                    ignorenulls=True,
                ).alias(column)
                for column in fintech.columns
                if column != "canonical_customer_id"
            ]
        )
    )

    saas = (
        saas
        .groupBy("canonical_customer_id")
        .agg(
            *[
                F.first(
                    F.col(column),
                    ignorenulls=True,
                ).alias(column)
                for column in saas.columns
                if column != "canonical_customer_id"
            ]
        )
    )

    # =========================================================
    # 5. Combine with Customer 360 base
    # =========================================================

    result = (
        customer_360_base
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
    )

    # =========================================================
    # 6. Final grain enforcement
    # =========================================================

    return (
        result
        .groupBy("canonical_customer_id")
        .agg(
            *[
                F.first(
                    F.col(column),
                    ignorenulls=True,
                ).alias(column)
                for column in result.columns
                if column != "canonical_customer_id"
            ]
        )
    )