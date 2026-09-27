# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Silver Transformation
# MAGIC
# MAGIC Thin orchestration notebook for the Silver layer. It reads only governed Bronze Delta
# MAGIC tables, applies reusable transformations from `src/silver`, and writes managed Delta
# MAGIC tables to `insightstream_dev.silver`. It is compatible with Databricks Serverless.

# COMMAND ----------

import os
import sys

_NOTEBOOK_DIR = os.path.dirname(os.path.abspath(__file__)) if "__file__" in dir() else os.getcwd()
_SRC_PATH = os.path.abspath(os.path.join(_NOTEBOOK_DIR, "..", "src"))
if _SRC_PATH not in sys.path:
    sys.path.append(_SRC_PATH)

from silver.config import SILVER_TABLES, get_table_config
from silver.transformation import (
    ensure_silver_schema,
    source_table_exists,
    transform_bronze_dataframe,
    write_silver_table,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters
# MAGIC
# MAGIC - `silver_table`: Silver destination table to transform (for example,
# MAGIC   `ecommerce_orders`). Leave as `all` to transform all configured mappings.

# COMMAND ----------

dbutils.widgets.text("silver_table", "all")
selected_table = dbutils.widgets.get("silver_table").strip()

# COMMAND ----------

ensure_silver_schema(spark)

if selected_table == "all":
    table_configs = SILVER_TABLES
else:
    table_configs = [get_table_config(selected_table)]

# COMMAND ----------

for table_config in table_configs:
    if not source_table_exists(spark, table_config):
        raise ValueError(f"Bronze source table does not exist: {table_config.full_bronze_table_name}")

    bronze_df = spark.table(table_config.full_bronze_table_name)
    source_row_count = bronze_df.count()
    silver_df = transform_bronze_dataframe(bronze_df, table_config)
    write_silver_table(silver_df, table_config)

    written_df = spark.table(table_config.full_silver_table_name)
    silver_row_count = written_df.count()
    print(
        f"[silver] source={table_config.full_bronze_table_name} "
        f"source_rows={source_row_count} output={table_config.full_silver_table_name} "
        f"silver_rows={silver_row_count} schema={written_df.schema.simpleString()}"
    )

print(f"Silver transformation complete for {len(table_configs)} table(s).")

# COMMAND ----------

