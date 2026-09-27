"""FinTech Card Gold-layer customer metrics."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_fintech_card_metrics(
    cards: DataFrame,
    accounts: DataFrame,
) -> DataFrame:
    """Build customer-level FinTech card metrics.

    Grain:
        One row per customer and normalized currency.

    Currency is inherited from the related account.

    Cards with unresolved account relationships are preserved.
    If an account cannot be resolved, the card's own cust_id is used
    and normalized_currency remains null.
    """

    # ---------------------------------------------------------
    # 1. Prepare account lookup
    # ---------------------------------------------------------
    #
    # Rename account cust_id to avoid an ambiguous cust_id after
    # joining with the cards table.
    #
    normalized_accounts = (
        accounts
        .select(
            "account_id",
            F.col("cust_id").alias("account_cust_id"),
            F.upper(
                F.trim(F.col("currency"))
            ).alias("normalized_currency"),
        )
        .dropDuplicates(["account_id"])
    )

    # ---------------------------------------------------------
    # 2. Join cards to accounts
    # ---------------------------------------------------------
    #
    # LEFT JOIN intentionally preserves cards whose account
    # relationship cannot be resolved.
    #
    prepared = (
        cards
        .join(
            normalized_accounts,
            on="account_id",
            how="left",
        )

        # Prefer customer from the matched account.
        # Fall back to the card's own cust_id if the account
        # could not be resolved.
        .withColumn(
            "resolved_cust_id",
            F.coalesce(
                F.col("account_cust_id"),
                F.col("cust_id"),
            ),
        )

        # -----------------------------------------------------
        # 3. Normalize card status
        # -----------------------------------------------------
        .withColumn(
            "normalized_status",
            F.lower(
                F.trim(F.col("card_status"))
            ),
        )

        # -----------------------------------------------------
        # 4. Parse financial values
        # -----------------------------------------------------
        .withColumn(
            "credit_limit_value",
            F.col("credit_limit").cast("double"),
        )
        .withColumn(
            "available_limit_value",
            F.col("available_limit").cast("double"),
        )

        # -----------------------------------------------------
        # 5. Parse card issue date
        # -----------------------------------------------------
        #
        # Source format:
        #     dd-MM-yyyy
        #
        # Example:
        #     17-09-2024
        #     31-12-2026
        #
        .withColumn(
            "issue_ts",
            F.expr(
                "try_to_timestamp(issue_date, 'dd-MM-yyyy')"
            ),
        )
    )

    # ---------------------------------------------------------
    # 6. Aggregate to Gold business grain
    # ---------------------------------------------------------
    #
    # Grain:
    #     cust_id + normalized_currency
    #
    return (
        prepared
        .groupBy(
            "resolved_cust_id",
            "normalized_currency",
        )
        .agg(
            # -------------------------------------------------
            # Card counts
            # -------------------------------------------------
            F.countDistinct("card_id")
            .alias("total_cards"),

            F.countDistinct(
                F.when(
                    F.col("normalized_status") == "active",
                    F.col("card_id"),
                )
            )
            .alias("active_cards"),

            F.countDistinct(
                F.when(
                    F.col("normalized_status") == "expired",
                    F.col("card_id"),
                )
            )
            .alias("expired_cards"),

            F.countDistinct(
                F.when(
                    F.col("normalized_status") == "blocked",
                    F.col("card_id"),
                )
            )
            .alias("blocked_cards"),

            F.countDistinct(
                F.when(
                    F.col("normalized_status") == "replaced",
                    F.col("card_id"),
                )
            )
            .alias("replaced_cards"),

            F.countDistinct(
                F.when(
                    F.col("normalized_status") == "not_activated",
                    F.col("card_id"),
                )
            )
            .alias("not_activated_cards"),

            # -------------------------------------------------
            # Financial limits
            # -------------------------------------------------
            F.sum("credit_limit_value")
            .cast("decimal(18,2)")
            .alias("total_credit_limit"),

            F.sum("available_limit_value")
            .cast("decimal(18,2)")
            .alias("total_available_limit"),

            # -------------------------------------------------
            # Card lifecycle
            # -------------------------------------------------
            F.min("issue_ts")
            .alias("first_card_issue_date"),

            F.max("issue_ts")
            .alias("last_card_issue_date"),
        )

        # Rename technical grouping column to business column.
        .withColumnRenamed(
            "resolved_cust_id",
            "cust_id",
        )
    )