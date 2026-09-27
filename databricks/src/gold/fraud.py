"""FinTech fraud Gold-layer customer metrics."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_fintech_fraud_metrics(
    fraud_events: DataFrame,
) -> DataFrame:
    """Build customer-level FinTech fraud metrics.

    Grain:
        One row per FinTech customer.

    Unknown statuses are preserved in the source data but are not
    included in the explicit known-status counters.
    """

    prepared = (
        fraud_events
        .withColumn(
            "normalized_status",
            F.lower(F.trim(F.col("status"))),
        )
        .withColumn(
            "fraud_risk_score",
            F.col("risk_score").cast("double"),
        )
        .withColumn(
            "fraud_amount",
            F.col("amount_involved").cast("double"),
        )
    )

    return (
        prepared
        .groupBy("cust_id")
        .agg(
            F.countDistinct("fraud_event_id")
            .alias("total_fraud_events"),

            F.countDistinct("transaction_id")
            .alias("distinct_flagged_transactions"),

            F.countDistinct(
                F.when(
                    F.col("normalized_status") == "confirmed",
                    F.col("fraud_event_id"),
                )
            )
            .alias("confirmed_fraud_events"),

            F.countDistinct(
                F.when(
                    F.col("normalized_status") == "investigating",
                    F.col("fraud_event_id"),
                )
            )
            .alias("investigating_fraud_events"),

            F.countDistinct(
                F.when(
                    F.col("normalized_status") == "open",
                    F.col("fraud_event_id"),
                )
            )
            .alias("open_fraud_events"),

            F.countDistinct(
                F.when(
                    F.col("normalized_status") == "closed",
                    F.col("fraud_event_id"),
                )
            )
            .alias("closed_fraud_events"),

            F.countDistinct(
                F.when(
                    F.col("normalized_status") == "false_positive",
                    F.col("fraud_event_id"),
                )
            )
            .alias("false_positive_events"),

            F.avg("fraud_risk_score")
            .cast("decimal(10,4)")
            .alias("average_risk_score"),

            F.max("fraud_risk_score")
            .cast("decimal(10,4)")
            .alias("maximum_risk_score"),

            F.sum("fraud_amount")
            .cast("decimal(18,2)")
            .alias("total_amount_involved"),

            F.min("detected_timestamp")
            .alias("first_fraud_detected_at"),

            F.max("detected_timestamp")
            .alias("last_fraud_detected_at"),
        )
    )