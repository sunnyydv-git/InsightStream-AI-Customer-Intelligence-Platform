"""
Reusable Bronze ingestion logic.

One function (`ingest_table`) implements the Raw -> Bronze load for every table in
`config.BRONZE_TABLES`. There is deliberately no per-table code: a new source table is
onboarded by adding a `BronzeTableConfig` entry, not by writing a new function or notebook.

What this module does:
  - Reads Parquet from ADLS Gen2 Raw (via the existing Unity Catalog external location).
  - Adds technical ingestion metadata (_ingested_at, _source_file, _ingestion_date).
  - Writes the result as a managed Delta table in Unity Catalog, in `overwrite` mode.

What this module deliberately does NOT do (out of scope for Bronze):
  - No business/value transformation, cleaning, or renaming of source columns.
  - No deduplication.
  - No identity resolution.
  - No data quality remediation or quarantine routing.
  These belong to Silver (see ADR-006) and are not implemented yet.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from bronze.config import BronzeTableConfig, BRONZE_CATALOG, BRONZE_SCHEMA


def _with_ingestion_metadata(df: DataFrame) -> DataFrame:
    """Add technical ingestion metadata columns without touching source columns.

    Uses the `_metadata.file_path` hidden column rather than `input_file_name()` — Unity
    Catalog does not support `input_file_name()` (UC_COMMAND_NOT_SUPPORTED).
    """
    return (
        df.withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingestion_date", F.current_date())
    )


def ensure_bronze_schema(spark: SparkSession) -> None:
    """Create the Bronze schema in Unity Catalog if it doesn't already exist.

    Does not create the catalog itself — `insightstream_dev` is an existing Unity Catalog
    resource, not something this job provisions.
    """
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {BRONZE_CATALOG}.{BRONZE_SCHEMA}")


def ingest_table(spark: SparkSession, table_config: BronzeTableConfig) -> DataFrame:
    """Read one Raw Parquet source and write it as a Delta table in Unity Catalog.

    Uses `overwrite` mode with schema overwrite, appropriate for the initial MVP/bootstrap
    load. Returns the DataFrame that was written, for the caller to log row counts etc.
    """
    raw_df = spark.read.format(table_config.source_format).load(table_config.raw_path)
    bronze_df = _with_ingestion_metadata(raw_df)

    (
        bronze_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table_config.full_bronze_table_name)
    )

    return bronze_df
