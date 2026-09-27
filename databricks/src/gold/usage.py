"""SaaS Gold-layer usage metrics."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_saas_usage_metrics(
    usage_events: DataFrame,
) -> DataFrame:
    """Build user-level SaaS usage metrics.

    Grain:
        One row per user and organization.
    """

    prepared = (
        usage_events
        .withColumn(
            "event_ts",
            F.expr(
                "try_to_timestamp(event_timestamp)"
            ),
        )
        .withColumn(
            "normalized_event_type",
            F.lower(
                F.trim(F.col("event_type"))
            ),
        )
        .withColumn(
            "normalized_feature",
            F.lower(
                F.trim(F.col("feature_key"))
            ),
        )
    )

    return (
        prepared
        .groupBy(
            "user_id",
            "organization_id",
        )
        .agg(
            # Overall usage
            F.countDistinct("usage_event_id")
            .alias("total_usage_events"),

            F.countDistinct("session_id")
            .alias("distinct_sessions"),

            F.countDistinct("feature_key")
            .alias("distinct_features_used"),

            F.countDistinct("event_date")
            .alias("active_usage_days"),

            # Event behavior
            F.countDistinct(
                F.when(
                    F.col("normalized_event_type") == "create",
                    F.col("usage_event_id"),
                )
            )
            .alias("create_events"),

            F.countDistinct(
                F.when(
                    F.col("normalized_event_type") == "update",
                    F.col("usage_event_id"),
                )
            )
            .alias("update_events"),

            F.countDistinct(
                F.when(
                    F.col("normalized_event_type") == "delete",
                    F.col("usage_event_id"),
                )
            )
            .alias("delete_events"),

            F.countDistinct(
                F.when(
                    F.col("normalized_event_type") == "login",
                    F.col("usage_event_id"),
                )
            )
            .alias("login_events"),

            F.countDistinct(
                F.when(
                    F.col("normalized_event_type") == "logout",
                    F.col("usage_event_id"),
                )
            )
            .alias("logout_events"),

            # Usage timeline
            F.min("event_ts")
            .alias("first_usage_timestamp"),

            F.max("event_ts")
            .alias("last_usage_timestamp"),
        )
    )