"""Reusable, conservative Bronze -> Silver transformation functions."""

import re

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from silver.config import SILVER_CATALOG, SILVER_SCHEMA, SilverTableConfig

BRONZE_METADATA_COLUMNS = {"_ingested_at", "_source_file", "_ingestion_date"}


def ensure_silver_schema(spark: SparkSession) -> None:
    """Create the Unity Catalog Silver schema when it does not already exist."""
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SILVER_CATALOG}.{SILVER_SCHEMA}")


def source_table_exists(spark: SparkSession, table_config: SilverTableConfig) -> bool:
    """Return whether the configured Bronze source is registered in Unity Catalog."""
    return spark.catalog.tableExists(table_config.full_bronze_table_name)


def _normalized_column_name(name: str) -> str:
    """Convert a source header to lower snake_case without changing data values."""
    normalized = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name.strip())
    normalized = re.sub(r"[^A-Za-z0-9_]+", "_", normalized)
    return re.sub(r"_+", "_", normalized).strip("_").lower()


def _normalize_column_names(df: DataFrame) -> DataFrame:
    """Normalize column names and reject ambiguous normalized schemas."""
    renamed_columns = [_normalized_column_name(column) for column in df.columns]
    if len(set(renamed_columns)) != len(renamed_columns) or any(not column for column in renamed_columns):
        raise ValueError("Bronze schema has column names that collide or normalize to an empty name")
    return df.toDF(*renamed_columns)


def _clean_string_columns(df: DataFrame) -> DataFrame:
    """Trim business strings and convert whitespace-only values to null, preserving their type."""
    for field in df.schema.fields:
        if isinstance(field.dataType, StringType) and field.name not in BRONZE_METADATA_COLUMNS:
            trimmed = F.trim(F.col(field.name))
            df = df.withColumn(
                field.name,
                F.when(trimmed == "", F.lit(None).cast(field.dataType)).otherwise(trimmed),
            )
    return df


def _deduplicate(df: DataFrame, table_config: SilverTableConfig) -> DataFrame:
    """Remove invalid keyed records and duplicate keys, or exact duplicate rows if no safe key exists."""
    keys = table_config.business_key_columns
    if keys and all(key in df.columns for key in keys):
        # A null/blank business identifier cannot identify a usable entity or fact record.
        usable = F.lit(True)
        for key in keys:
            usable = usable & F.col(key).isNotNull()
        return df.filter(usable).dropDuplicates(list(keys))
    return df.dropDuplicates()


def transform_bronze_dataframe(bronze_df: DataFrame, table_config: SilverTableConfig) -> DataFrame:
    """Apply the configured MVP Silver rules while retaining Bronze audit metadata.

    This intentionally preserves numeric and timestamp types, does not impute business values,
    and does not resolve identities across customer sources.
    """
    silver_df = _normalize_column_names(bronze_df)
    silver_df = _clean_string_columns(silver_df)
    silver_df = _deduplicate(silver_df, table_config)
    return silver_df.withColumn("_transformed_at", F.current_timestamp())


def write_silver_table(silver_df: DataFrame, table_config: SilverTableConfig) -> None:
    """Overwrite one managed Unity Catalog Delta Silver table for the MVP/bootstrap load."""
    (
        silver_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table_config.full_silver_table_name)
    )
