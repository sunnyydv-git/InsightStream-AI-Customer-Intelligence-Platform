# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Bronze Ingestion
# MAGIC
# MAGIC Thin orchestration notebook for the Bronze layer. All logic lives in
# MAGIC [`databricks/src/bronze`](../src/bronze) — this notebook just calls into it.
# MAGIC
# MAGIC **What it does:** reads Parquet from ADLS Gen2 Raw and writes it as a Delta table in
# MAGIC Unity Catalog (`insightstream_dev.bronze`), adding ingestion metadata only.
# MAGIC No business cleaning, deduplication, or identity resolution happens here (see
# MAGIC [databricks/README.md](../README.md)).
# MAGIC
# MAGIC Runs on **Databricks Serverless** — no cluster configuration required.

# COMMAND ----------

# MAGIC %restart_python

# COMMAND ----------

import os
import sys

# Make the reusable `bronze` package importable when this notebook runs from a Databricks
# Repo checkout of this repository (databricks/notebooks/../src).
#
# `__file__` is used when it's available (e.g. running this as a plain .py script); Databricks
# notebook execution doesn't define `__file__`, so it falls back to `os.getcwd()`, which
# Databricks sets to the notebook's own directory inside a Repo checkout.
_NOTEBOOK_DIR = os.path.dirname(os.path.abspath(__file__)) if "__file__" in dir() else os.getcwd()
_SRC_PATH = os.path.abspath(os.path.join(_NOTEBOOK_DIR, "..", "src"))
if _SRC_PATH not in sys.path:
    sys.path.append(_SRC_PATH)

from bronze.config import BRONZE_TABLES, get_table_config
from bronze.ingestion import ensure_bronze_schema, ingest_table

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters
# MAGIC
# MAGIC - `bronze_table`: name of a single Bronze table to (re)ingest (e.g. `ecommerce_orders`).
# MAGIC   Leave as `all` to ingest every table in `BRONZE_TABLES`.

# COMMAND ----------

dbutils.widgets.remove("bronze_table")
dbutils.widgets.text("bronze_table", "all")

# COMMAND ----------

selected_table = dbutils.widgets.get("bronze_table").strip()
print(f"Selected table: {selected_table}")

# COMMAND ----------

ensure_bronze_schema(spark)

if selected_table == "all":
    table_configs = BRONZE_TABLES
else:
    table_configs = [get_table_config(selected_table)]

# COMMAND ----------

for table_config in table_configs:
    bronze_df = ingest_table(spark, table_config)
    row_count = bronze_df.count()
    print(
        f"[bronze] {table_config.raw_path} -> {table_config.full_bronze_table_name} "
        f"({row_count} rows)"
    )

print(f"Bronze ingestion complete for {len(table_configs)} table(s).")

# COMMAND ----------

