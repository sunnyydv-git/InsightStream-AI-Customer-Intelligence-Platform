# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Gold Customer Metrics
# MAGIC
# MAGIC Thin orchestration notebook for the Gold layer.
# MAGIC
# MAGIC Reads governed Silver Delta tables, applies reusable domain-specific
# MAGIC metric transformations from `src/gold`, and writes managed Delta
# MAGIC tables to `insightstream_dev.gold`.

# COMMAND ----------

import os
import sys

_NOTEBOOK_DIR = (
    os.path.dirname(os.path.abspath(__file__))
    if "__file__" in dir()
    else os.getcwd()
)

_SRC_PATH = os.path.abspath(
    os.path.join(_NOTEBOOK_DIR, "..", "src")
)

if _SRC_PATH not in sys.path:
    sys.path.append(_SRC_PATH)

from gold.config import (
    GOLD_CATALOG,
    GOLD_SCHEMA,
    SILVER_CATALOG,
    SILVER_SCHEMA,
    GOLD_TABLES,
)
from gold.fintech import build_fintech_customer_metrics

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters
# MAGIC
# MAGIC `gold_table` controls which Gold metric table is built.
# MAGIC
# MAGIC For now:
# MAGIC - `fintech_customer_metrics` → build FinTech transaction metrics
# MAGIC - `all` → build all currently supported Gold metrics

# COMMAND ----------

dbutils.widgets.text("gold_table", "fintech_customer_metrics")

selected_table = dbutils.widgets.get("gold_table").strip()

# COMMAND ----------

spark.sql(
    f"CREATE SCHEMA IF NOT EXISTS {GOLD_CATALOG}.{GOLD_SCHEMA}"
)

# COMMAND ----------

if selected_table not in GOLD_TABLES and selected_table != "all":
    raise ValueError(
        f"Unsupported Gold table: {selected_table}. "
        f"Supported values: {list(GOLD_TABLES.keys())} or 'all'."
    )

# COMMAND ----------

def write_gold_table(df, table_name: str) -> None:
    """Write a Gold DataFrame as a managed Delta table."""

    full_table_name = GOLD_TABLES[table_name].full_table_name

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(full_table_name)
    )


def build_fintech_table() -> None:
    """Build and validate the FinTech customer metrics table."""

    source_table = f"{SILVER_CATALOG}.{SILVER_SCHEMA}.fintech_transactions"
    target_table = GOLD_TABLES[
        "fintech_customer_metrics"
    ].full_table_name

    transactions = spark.table(source_table)

    source_row_count = transactions.count()

    metrics_df = build_fintech_customer_metrics(
        transactions
    )

    output_row_count = metrics_df.count()

    print(
        f"[gold] source={source_table} "
        f"source_rows={source_row_count} "
        f"output={target_table} "
        f"output_rows={output_row_count} "
        f"schema={metrics_df.schema.simpleString()}"
    )

    display(metrics_df.limit(20))

    write_gold_table(
        metrics_df,
        "fintech_customer_metrics",
    )

    written_df = spark.table(target_table)

    print(
        f"[gold] written={target_table} "
        f"rows={written_df.count()} "
        f"schema={written_df.schema.simpleString()}"
    )

# COMMAND ----------

if selected_table == "fintech_customer_metrics":
    build_fintech_table()

elif selected_table == "all":
    build_fintech_table()

print(
    f"Gold metric processing complete for: {selected_table}"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS source_rows,
# MAGIC     COUNT(DISTINCT transaction_id) AS distinct_transactions
# MAGIC FROM insightstream_dev.silver.fintech_transactions;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     SUM(total_transactions) AS gold_transaction_count
# MAGIC FROM insightstream_dev.gold.fintech_customer_metrics;

# COMMAND ----------

