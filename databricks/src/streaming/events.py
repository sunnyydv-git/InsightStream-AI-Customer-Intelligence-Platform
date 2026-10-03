"""InsightStream streaming event definitions."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType,
    DoubleType,
)


CUSTOMER_EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("customer_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("event_timestamp", TimestampType(), True),
    StructField("source", StringType(), True),
    StructField("amount", DoubleType(), True),
])


def parse_customer_events(
    streaming_df: DataFrame,
) -> DataFrame:
    """Prepare customer events from the Auto Loader Parquet stream."""

    return (
        streaming_df
        .withColumn(
            "_processed_at",
            F.current_timestamp(),
        )
    )