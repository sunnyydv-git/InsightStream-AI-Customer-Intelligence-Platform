"""SaaS Gold-layer subscription metrics."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_saas_subscription_metrics(
    subscriptions: DataFrame,
) -> DataFrame:
    """Build organization-level SaaS subscription metrics.

    Grain:
        One row per organization.

    Monetary values are kept in their source representation because
    the subscription source does not contain a currency column.
    """

    prepared = (
        subscriptions
        .withColumn(
            "normalized_status",
            F.lower(F.trim(F.col("status"))),
        )
        .withColumn(
            "mrr_value",
            F.regexp_extract(
                F.col("monthly_recurring_revenue").cast("string"),
                r"[-+]?\d*\.?\d+",
                0,
            ).cast("double"),
        )
        .withColumn(
            "start_ts",
            F.expr(
                "try_to_timestamp(start_date, 'yyyy-MM-dd')"
            ),
        )
        .withColumn(
            "end_ts",
            F.expr(
                "try_to_timestamp(end_date, 'yyyy-MM-dd')"
            ),
        )
    )

    return (
        prepared
        .groupBy("organization_id")
        .agg(
            F.countDistinct("subscription_id")
            .alias("total_subscriptions"),

            F.countDistinct(
                F.when(
                    F.col("normalized_status") == "active",
                    F.col("subscription_id"),
                )
            )
            .alias("active_subscriptions"),

            F.countDistinct(
                F.when(
                    F.col("normalized_status") == "paused",
                    F.col("subscription_id"),
                )
            )
            .alias("paused_subscriptions"),

            F.countDistinct(
                F.when(
                    F.col("normalized_status") == "expired",
                    F.col("subscription_id"),
                )
            )
            .alias("expired_subscriptions"),

            F.countDistinct(
                F.when(
                    F.col("normalized_status") == "cancelled",
                    F.col("subscription_id"),
                )
            )
            .alias("cancelled_subscriptions"),

            F.countDistinct(
                F.when(
                    F.col("normalized_status") == "trial",
                    F.col("subscription_id"),
                )
            )
            .alias("trial_subscriptions"),

            F.sum("mrr_value")
            .cast("decimal(18,2)")
            .alias("total_monthly_recurring_revenue"),

            F.avg("mrr_value")
            .cast("decimal(18,2)")
            .alias("average_monthly_recurring_revenue"),

            F.sum(
                F.coalesce(
                    F.col("seats"),
                    F.lit(0),
                )
            )
            .alias("total_subscription_seats"),

            F.min("start_ts")
            .alias("first_subscription_start_date"),

            F.max("start_ts")
            .alias("last_subscription_start_date"),

            F.max("end_ts")
            .alias("last_subscription_end_date"),
        )
    )