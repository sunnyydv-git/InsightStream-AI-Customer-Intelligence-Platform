"""FinTech metrics for Customer 360."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_customer_360_fintech(
    transaction_metrics: DataFrame,
    account_metrics: DataFrame,
    card_metrics: DataFrame,
    fraud_metrics: DataFrame,
) -> DataFrame:
    """Build customer-level FinTech metrics.

    Grain:
        One row per valid cust_id.

    Currency-specific monetary values are not combined across
    currencies.
    """

    # =========================================================
    # 1. Transaction metrics
    # =========================================================

    transactions = (
        transaction_metrics
        .filter(F.col("cust_id").isNotNull())
        .groupBy("cust_id")
        .agg(
            F.sum("total_transactions")
            .alias("total_transactions"),

            F.sum("successful_transactions")
            .alias("successful_transactions"),

            F.sum("failed_transactions")
            .alias("failed_transactions"),

            F.sum("pending_transactions")
            .alias("pending_transactions"),

            F.sum("reversed_transactions")
            .alias("reversed_transactions"),

            F.sum("successful_transaction_value")
            .cast("decimal(18,2)")
            .alias("successful_transaction_value"),

            F.min("first_transaction_date")
            .alias("first_transaction_date"),

            F.max("last_transaction_date")
            .alias("last_transaction_date"),
        )
    )

    # =========================================================
    # 2. Account metrics
    # =========================================================

    accounts = (
        account_metrics
        .filter(F.col("cust_id").isNotNull())
        .groupBy("cust_id")
        .agg(
            F.sum("total_accounts")
            .alias("total_accounts"),

            F.sum("active_accounts")
            .alias("active_accounts"),

            F.sum("dormant_accounts")
            .alias("dormant_accounts"),

            F.sum("closed_accounts")
            .alias("closed_accounts"),

            F.sum("frozen_accounts")
            .alias("frozen_accounts"),

            F.sum("total_current_balance")
            .cast("decimal(18,2)")
            .alias("total_current_balance"),

            F.sum("total_available_balance")
            .cast("decimal(18,2)")
            .alias("total_available_balance"),

            F.min("first_account_opened_date")
            .alias("first_account_opened_date"),

            F.max("last_account_opened_date")
            .alias("last_account_opened_date"),
        )
    )

    # =========================================================
    # 3. Card metrics
    # =========================================================

    cards = (
        card_metrics
        .filter(F.col("cust_id").isNotNull())
        .groupBy("cust_id")
        .agg(
            F.sum("total_cards")
            .alias("total_cards"),

            F.sum("active_cards")
            .alias("active_cards"),

            F.sum("expired_cards")
            .alias("expired_cards"),

            F.sum("blocked_cards")
            .alias("blocked_cards"),

            F.sum("replaced_cards")
            .alias("replaced_cards"),

            F.sum("not_activated_cards")
            .alias("not_activated_cards"),

            F.sum("total_credit_limit")
            .cast("decimal(18,2)")
            .alias("total_credit_limit"),

            F.sum("total_available_limit")
            .cast("decimal(18,2)")
            .alias("total_available_limit"),

            F.min("first_card_issue_date")
            .alias("first_card_issue_date"),

            F.max("last_card_issue_date")
            .alias("last_card_issue_date"),
        )
    )

    # =========================================================
    # 4. Fraud metrics
    # =========================================================

    fraud = (
        fraud_metrics
        .filter(F.col("cust_id").isNotNull())
        .groupBy("cust_id")
        .agg(
            F.sum("total_fraud_events")
            .alias("total_fraud_events"),

            F.sum("distinct_flagged_transactions")
            .alias("distinct_flagged_transactions"),

            F.sum("confirmed_fraud_events")
            .alias("confirmed_fraud_events"),

            F.sum("investigating_fraud_events")
            .alias("investigating_fraud_events"),

            F.sum("open_fraud_events")
            .alias("open_fraud_events"),

            F.sum("closed_fraud_events")
            .alias("closed_fraud_events"),

            F.sum("false_positive_events")
            .alias("false_positive_events"),

            F.avg("average_risk_score")
            .cast("decimal(10,4)")
            .alias("average_risk_score"),

            F.max("maximum_risk_score")
            .cast("decimal(10,4)")
            .alias("maximum_risk_score"),

            F.sum("total_amount_involved")
            .cast("decimal(18,2)")
            .alias("total_amount_involved"),

            F.min("first_fraud_detected_at")
            .alias("first_fraud_detected_at"),

            F.max("last_fraud_detected_at")
            .alias("last_fraud_detected_at"),
        )
    )

    # =========================================================
    # 5. Combine FinTech metrics
    # =========================================================

    result = (
        transactions
        .join(accounts, "cust_id", "full")
        .join(cards, "cust_id", "full")
        .join(fraud, "cust_id", "full")
        .filter(F.col("cust_id").isNotNull())
    )

    return result