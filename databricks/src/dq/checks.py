"""Reusable data quality checks for InsightStream."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def check_row_count(df: DataFrame) -> int:
    """Return total row count."""
    return df.count()


def check_nulls(
    df: DataFrame,
    columns: list[str],
) -> DataFrame:
    """Return null counts for selected columns."""

    expressions = [
        F.sum(
            F.when(F.col(column).isNull(), 1).otherwise(0)
        ).alias(column)
        for column in columns
    ]

    return df.select(expressions)


def check_duplicates(
    df: DataFrame,
    keys: list[str],
) -> DataFrame:
    """Return duplicate key combinations and their counts."""

    return (
        df.groupBy(*keys)
        .count()
        .filter(F.col("count") > 1)
        .orderBy(F.desc("count"))
    )


def check_distinct_count(
    df: DataFrame,
    column: str,
) -> int:
    """Return distinct count for a column."""

    return df.select(column).distinct().count()


def check_invalid_values(
    df: DataFrame,
    column: str,
    valid_values: list[str],
) -> DataFrame:
    """Return rows containing values outside the allowed set."""

    return df.filter(
        ~F.col(column).isin(valid_values)
    )


def check_orphans(
    child_df: DataFrame,
    parent_df: DataFrame,
    child_key: str,
    parent_key: str,
) -> DataFrame:
    """Return child records without a matching parent."""

    parent_keys = parent_df.select(
        F.col(parent_key).alias("_parent_key")
    ).dropDuplicates()

    return (
        child_df.alias("child")
        .join(
            parent_keys.alias("parent"),
            F.col(f"child.{child_key}")
            == F.col("parent._parent_key"),
            "left",
        )
        .filter(
            F.col(f"child.{child_key}").isNotNull()
            & F.col("parent._parent_key").isNull()
        )
        .select("child.*")
    )