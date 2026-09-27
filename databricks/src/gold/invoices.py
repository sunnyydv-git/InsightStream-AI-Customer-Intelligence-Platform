"""SaaS Gold-layer billing metrics."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_saas_billing_metrics(
    invoices: DataFrame,
) -> DataFrame:
    """Build organization-level SaaS billing metrics.

    Grain:
        One row per organization and normalized currency.

    Monetary values are kept separately by currency.
    No FX conversion is performed.
    """

    prepared = (
        invoices
        .withColumn(
            "normalized_currency",
            F.upper(F.trim(F.col("currency"))),
        )
        .withColumn(
            "normalized_payment_status",
            F.lower(
                F.trim(F.col("payment_status"))
            ),
        )
        .withColumn(
            "invoice_amount",
            F.col("amount")
            .cast("double"),
        )
        .withColumn(
            "invoice_total_amount",
            F.col("total_amount")
            .cast("double"),
        )
        .withColumn(
            "invoice_ts",
            F.expr(
                "try_to_timestamp(invoice_date, 'yyyy-MM-dd')"
            ),
        )
        .withColumn(
            "paid_ts",
            F.expr(
                "try_to_timestamp(paid_date, 'yyyy-MM-dd')"
            ),
        )
    )

    return (
        prepared
        .groupBy(
            "organization_id",
            "normalized_currency",
        )
        .agg(
            # Invoice counts
            F.countDistinct("invoice_id")
            .alias("total_invoices"),

            F.countDistinct(
                F.when(
                    F.col("normalized_payment_status") == "paid",
                    F.col("invoice_id"),
                )
            )
            .alias("paid_invoices"),

            F.countDistinct(
                F.when(
                    F.col("normalized_payment_status") == "unpaid",
                    F.col("invoice_id"),
                )
            )
            .alias("unpaid_invoices"),

            F.countDistinct(
                F.when(
                    F.col("normalized_payment_status") == "failed",
                    F.col("invoice_id"),
                )
            )
            .alias("failed_invoices"),

            F.countDistinct(
                F.when(
                    F.col("normalized_payment_status") == "pending",
                    F.col("invoice_id"),
                )
            )
            .alias("pending_invoices"),

            # Billing amounts
            F.sum("invoice_total_amount")
            .cast("decimal(18,2)")
            .alias("total_billed_amount"),

            F.sum(
                F.when(
                    F.col("normalized_payment_status") == "paid",
                    F.coalesce(
                        F.col("invoice_total_amount"),
                        F.lit(0.0),
                    ),
                )
            )
            .cast("decimal(18,2)")
            .alias("total_paid_amount"),

            F.sum(
                F.when(
                    F.col("normalized_payment_status").isin(
                        "unpaid",
                        "pending",
                    ),
                    F.coalesce(
                        F.col("invoice_total_amount"),
                        F.lit(0.0),
                    ),
                )
            )
            .cast("decimal(18,2)")
            .alias("total_outstanding_amount"),

            # Invoice timeline
            F.min("invoice_ts")
            .alias("first_invoice_date"),

            F.max("invoice_ts")
            .alias("last_invoice_date"),

            F.max("paid_ts")
            .alias("last_paid_date"),
        )
    )