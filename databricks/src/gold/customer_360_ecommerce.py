"""E-commerce metrics for Customer 360."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_customer_360_ecommerce(
    ecommerce_metrics: DataFrame,
    payment_metrics: DataFrame,
    return_metrics: DataFrame,
) -> DataFrame:
    """Build customer-level E-commerce metrics.

    Grain:
        One row per valid source_customer_id.

    Monetary values are not combined across currencies.
    """

    # =========================================================
    # 1. Order metrics
    # =========================================================

    orders = (
        ecommerce_metrics
        .filter(F.col("source_customer_id").isNotNull())
        .groupBy("source_customer_id")
        .agg(
            F.sum("total_orders").alias("total_orders"),
            F.sum("delivered_orders").alias("delivered_orders"),
            F.sum("cancelled_orders").alias("cancelled_orders"),
            F.min("first_order_date").alias("first_order_date"),
            F.max("last_order_date").alias("last_order_date"),
        )
    )

    # =========================================================
    # 2. Payment metrics
    # =========================================================

    payments = (
        payment_metrics
        .filter(F.col("source_customer_id").isNotNull())
        .groupBy("source_customer_id")
        .agg(
            F.sum("total_payment_attempts")
            .alias("total_payment_attempts"),

            F.sum("successful_payments")
            .alias("successful_payments"),

            F.sum("failed_payments")
            .alias("failed_payments"),

            F.sum("pending_payments")
            .alias("pending_payments"),

            F.sum("successful_payment_amount")
            .cast("decimal(18,2)")
            .alias("successful_payment_amount"),

            F.max("last_successful_payment_date")
            .alias("last_successful_payment_date"),
        )
    )

    # =========================================================
    # 3. Return metrics
    # =========================================================

    returns = (
        return_metrics
        .filter(F.col("source_customer_id").isNotNull())
        .groupBy("source_customer_id")
        .agg(
            F.sum("total_returns")
            .alias("total_returns"),

            F.sum("refunded_returns")
            .alias("refunded_returns"),

            F.sum("approved_returns")
            .alias("approved_returns"),

            F.sum("rejected_returns")
            .alias("rejected_returns"),

            F.sum("total_refund_amount")
            .cast("decimal(18,2)")
            .alias("total_refund_amount"),

            F.min("first_return_date")
            .alias("first_return_date"),

            F.max("last_return_date")
            .alias("last_return_date"),
        )
    )

    # =========================================================
    # 4. Combine domain metrics
    # =========================================================

    result = (
        orders
        .join(
            payments,
            "source_customer_id",
            "full",
        )
        .join(
            returns,
            "source_customer_id",
            "full",
        )
        .filter(
            F.col("source_customer_id").isNotNull()
        )
    )

    return result