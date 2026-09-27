"""FinTech account Gold-layer customer metrics."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_fintech_account_metrics(
    accounts: DataFrame,
) -> DataFrame:
    """Build customer-level FinTech account metrics.

    Grain:
        One row per customer and normalized currency.

    Unknown or invalid currency values are preserved as separate
    groups rather than being converted to a known currency.
    """

    prepared = (
        accounts
        .withColumn(
            "normalized_status",
            F.lower(F.trim(F.col("account_status"))),
        )
        .withColumn(
            "normalized_currency",
            F.upper(F.trim(F.col("currency"))),
        )
        .withColumn(
            "current_balance_value",
            F.col("current_balance").cast("double"),
        )
        .withColumn(
            "available_balance_value",
            F.col("available_balance").cast("double"),
        )
        .withColumn(
            "opened_ts",
            F.try_to_timestamp(
                F.col("opened_date"),
            ),
        )
    )

    return (
        prepared
        .groupBy(
            "cust_id",
            "normalized_currency",
        )
        .agg(
            F.countDistinct("account_id")
            .alias("total_accounts"),

            F.countDistinct(
                F.when(
                    F.col("normalized_status") == "active",
                    F.col("account_id"),
                )
            )
            .alias("active_accounts"),

            F.countDistinct(
                F.when(
                    F.col("normalized_status") == "dormant",
                    F.col("account_id"),
                )
            )
            .alias("dormant_accounts"),

            F.countDistinct(
                F.when(
                    F.col("normalized_status") == "closed",
                    F.col("account_id"),
                )
            )
            .alias("closed_accounts"),

            F.countDistinct(
                F.when(
                    F.col("normalized_status") == "frozen",
                    F.col("account_id"),
                )
            )
            .alias("frozen_accounts"),

            F.sum("current_balance_value")
            .cast("decimal(18,2)")
            .alias("total_current_balance"),

            F.sum("available_balance_value")
            .cast("decimal(18,2)")
            .alias("total_available_balance"),

            F.min("opened_ts")
            .alias("first_account_opened_date"),

            F.max("opened_ts")
            .alias("last_account_opened_date"),
        )
    )