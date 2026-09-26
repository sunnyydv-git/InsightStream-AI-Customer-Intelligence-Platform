"""FinTech Gold-layer customer metrics."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_fintech_customer_metrics(
    transactions: DataFrame,
) -> DataFrame:
    """Build customer-level FinTech transaction metrics.

    Grain:
        One row per customer and normalized currency.

    The function keeps currency as part of the grain so that
    different currencies are never combined without an explicit
    FX conversion strategy.
    """

    prepared = (
        transactions

        # Normalize transaction status.
        .withColumn(
            "normalized_status",
            F.upper(F.trim(F.col("status"))),
        )

        # Normalize currency casing but do not invent meanings
        # for invalid/unknown currency codes.
        .withColumn(
            "normalized_currency",
            F.upper(F.trim(F.col("currency"))),
        )

        # Source timestamps use dd-MM-yyyy HH:mm:ss.
        # try_to_timestamp prevents malformed values such as
        # "TBD" from failing the entire transformation.
        .withColumn(
            "transaction_ts",
            F.expr(
                "try_to_timestamp("
                "transaction_timestamp, "
                "'dd-MM-yyyy HH:mm:ss'"
                ")"
            ),
        )

        # Extract the numeric portion from values such as
        # "6858.30" even when the source contains formatting noise.
        .withColumn(
            "transaction_amount",
            F.regexp_extract(
                F.col("amount").cast("string"),
                r"[-+]?\d*\.?\d+",
                0,
            ).cast("double"),
        )
    )

    return (
        prepared
        .groupBy(
            "cust_id",
            "normalized_currency",
        )
        .agg(
            F.countDistinct("transaction_id").alias(
                "total_transactions"
            ),

            F.countDistinct(
                F.when(
                    F.col("normalized_status") == "SUCCESS",
                    F.col("transaction_id"),
                )
            ).alias("successful_transactions"),

            F.countDistinct(
                F.when(
                    F.col("normalized_status") == "FAILED",
                    F.col("transaction_id"),
                )
            ).alias("failed_transactions"),

            F.countDistinct(
                F.when(
                    F.col("normalized_status") == "PENDING",
                    F.col("transaction_id"),
                )
            ).alias("pending_transactions"),

            F.countDistinct(
                F.when(
                    F.col("normalized_status") == "REVERSED",
                    F.col("transaction_id"),
                )
            ).alias("reversed_transactions"),

            F.sum(
                F.when(
                    F.col("normalized_status") == "SUCCESS",
                    F.coalesce(
                        F.col("transaction_amount"),
                        F.lit(0.0),
                    ),
                )
            )
            .cast("decimal(18,2)")
            .alias("successful_transaction_value"),

            F.avg(
                F.when(
                    F.col("normalized_status") == "SUCCESS",
                    F.col("transaction_amount"),
                )
            )
            .cast("decimal(18,2)")
            .alias("average_successful_transaction_value"),

            F.min(
                F.when(
                    F.col("normalized_status") == "SUCCESS",
                    F.col("transaction_ts"),
                )
            ).alias("first_transaction_date"),

            F.max(
                F.when(
                    F.col("normalized_status") == "SUCCESS",
                    F.col("transaction_ts"),
                )
            ).alias("last_transaction_date"),
        )
    )