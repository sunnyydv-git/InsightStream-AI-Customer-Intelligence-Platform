"""SaaS metrics for Customer 360."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_customer_360_saas(
    usage_metrics: DataFrame,
    subscription_metrics: DataFrame,
    billing_metrics: DataFrame,
    saas_customers: DataFrame,
) -> DataFrame:
    """Build customer-level SaaS metrics.

    Grain:
        One row per user_id.

    Usage metrics are already user-level.
    Subscription and billing metrics are organization-level and
    are mapped to users through saas_customers.
    """

    # =========================================================
    # 1. User → Organization mapping
    # =========================================================

    user_org = (
        saas_customers
        .select(
            "user_id",
            "organization_id",
        )
        .dropDuplicates(["user_id"])
        .filter(
            F.col("user_id").isNotNull()
        )
    )

    # =========================================================
    # 2. Usage metrics
    # =========================================================

    usage = (
        usage_metrics
        .filter(F.col("user_id").isNotNull())
        .groupBy("user_id")
        .agg(
            F.sum("total_usage_events")
            .alias("total_usage_events"),

            F.sum("distinct_sessions")
            .alias("distinct_sessions"),

            F.sum("distinct_features_used")
            .alias("distinct_features_used"),

            F.sum("active_usage_days")
            .alias("active_usage_days"),

            F.sum("create_events")
            .alias("create_events"),

            F.sum("update_events")
            .alias("update_events"),

            F.sum("delete_events")
            .alias("delete_events"),

            F.sum("login_events")
            .alias("login_events"),

            F.sum("logout_events")
            .alias("logout_events"),

            F.min("first_usage_timestamp")
            .alias("first_usage_timestamp"),

            F.max("last_usage_timestamp")
            .alias("last_usage_timestamp"),
        )
    )

    # =========================================================
    # 3. Subscription metrics
    # =========================================================

    subscriptions = (
        subscription_metrics
        .filter(
            F.col("organization_id").isNotNull()
        )
        .groupBy("organization_id")
        .agg(
            F.sum("total_subscriptions")
            .alias("total_subscriptions"),

            F.sum("active_subscriptions")
            .alias("active_subscriptions"),

            F.sum("paused_subscriptions")
            .alias("paused_subscriptions"),

            F.sum("expired_subscriptions")
            .alias("expired_subscriptions"),

            F.sum("cancelled_subscriptions")
            .alias("cancelled_subscriptions"),

            F.sum("trial_subscriptions")
            .alias("trial_subscriptions"),

            F.sum("total_monthly_recurring_revenue")
            .cast("decimal(18,2)")
            .alias("total_monthly_recurring_revenue"),

            F.sum("total_subscription_seats")
            .alias("total_subscription_seats"),

            F.min("first_subscription_start_date")
            .alias("first_subscription_start_date"),

            F.max("last_subscription_start_date")
            .alias("last_subscription_start_date"),

            F.max("last_subscription_end_date")
            .alias("last_subscription_end_date"),
        )
    )

    # =========================================================
    # 4. Billing metrics
    # =========================================================

    billing = (
        billing_metrics
        .filter(
            F.col("organization_id").isNotNull()
        )
        .groupBy("organization_id")
        .agg(
            F.sum("total_invoices")
            .alias("total_invoices"),

            F.sum("paid_invoices")
            .alias("paid_invoices"),

            F.sum("unpaid_invoices")
            .alias("unpaid_invoices"),

            F.sum("failed_invoices")
            .alias("failed_invoices"),

            F.sum("pending_invoices")
            .alias("pending_invoices"),

            F.sum("total_billed_amount")
            .cast("decimal(18,2)")
            .alias("total_billed_amount"),

            F.sum("total_paid_amount")
            .cast("decimal(18,2)")
            .alias("total_paid_amount"),

            F.sum("total_outstanding_amount")
            .cast("decimal(18,2)")
            .alias("total_outstanding_amount"),

            F.min("first_invoice_date")
            .alias("first_invoice_date"),

            F.max("last_invoice_date")
            .alias("last_invoice_date"),

            F.max("last_paid_date")
            .alias("last_paid_date"),
        )
    )

    # =========================================================
    # 5. Combine organization-level metrics
    # =========================================================

    organization_metrics = (
        subscriptions
        .join(
            billing,
            "organization_id",
            "full",
        )
    )

    # =========================================================
    # 6. Map organization metrics to users
    # =========================================================

    organization_by_user = (
        user_org
        .join(
            organization_metrics,
            "organization_id",
            "left",
        )
    )

    # =========================================================
    # 7. Combine usage + organization metrics
    # =========================================================

    result = (
        user_org
        .join(
            usage,
            "user_id",
            "left",
        )
        .join(
            organization_by_user.drop("organization_id"),
            "user_id",
            "left",
        )
        .filter(
            F.col("user_id").isNotNull()
        )
    )

    return result