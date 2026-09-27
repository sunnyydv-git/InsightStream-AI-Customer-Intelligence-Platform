# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Customer Identity Resolution
# MAGIC
# MAGIC Thin orchestration for deterministic, cross-domain customer identity mapping. It reads
# MAGIC only the three Silver customer tables and writes a Delta identity map in
# MAGIC `insightstream_dev.silver`; it does not read generator truth or build Customer 360.

# COMMAND ----------

# MAGIC %restart_python

# COMMAND ----------

import os
import sys
from pyspark.sql import functions as F
_NOTEBOOK_DIR = os.path.dirname(os.path.abspath(__file__)) if "__file__" in dir() else os.getcwd()
_SRC_PATH = os.path.abspath(os.path.join(_NOTEBOOK_DIR, "..", "src"))
if _SRC_PATH not in sys.path:
    sys.path.append(_SRC_PATH)

from identity.config import CUSTOMER_IDENTITY_SOURCES, IDENTITY_MAP_TABLE, get_identity_table
from identity.resolution import (
    ensure_identity_schema,
    load_identity_inputs,
    resolve_customer_identities,
    source_table_exists,
    write_identity_map,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters
# MAGIC
# MAGIC - `identity_table`: Leave as `all`, or select `customer_identity_map`. The MVP has one
# MAGIC   identity-map output, so both options run the same complete three-source resolution.

# COMMAND ----------

dbutils.widgets.text("identity_table", "all")
selected_table = dbutils.widgets.get("identity_table").strip()
if selected_table != "all":
    get_identity_table(selected_table)

# COMMAND ----------

ensure_identity_schema(spark)

for source in CUSTOMER_IDENTITY_SOURCES:
    if not source_table_exists(spark, source):
        raise ValueError(f"Silver customer source does not exist: {source.full_table_name}")
    print(f"[identity] source={source.full_table_name} source_rows={spark.table(source.full_table_name).count()}")

identity_inputs = load_identity_inputs(spark)
identity_map_df = resolve_customer_identities(identity_inputs)
write_identity_map(identity_map_df)

written_df = spark.table("insightstream_dev.silver.customer_identity_map")
print(f"[identity] output=insightstream_dev.silver.customer_identity_map output_rows={written_df.count()}")
status_counts = {
    row["match_status"]: row["count"]
    for row in written_df.groupBy("match_status").count().collect()
}
for status in ("matched", "unmatched", "ambiguous", "conflict", "candidate"):
    print(f"[identity] {status}={status_counts.get(status, 0)}")
print(f"[identity] schema={written_df.schema.simpleString()}")

# COMMAND ----------

print("Source total:", 701 + 993 + 561)
print("Identity map total:", spark.table(
    "insightstream_dev.silver.customer_identity_map"
).count())

# COMMAND ----------

display(
    spark.table("insightstream_dev.silver.customer_identity_map")
    .groupBy("match_status")
    .count()
    .orderBy("match_status")
)

# COMMAND ----------

identity_df = spark.table(
    "insightstream_dev.silver.customer_identity_map"
)

source_df = load_identity_inputs(spark)

missing_df = (
    source_df
    .select(
        "source_system",
        "source_table",
        "source_customer_id"
    )
    .join(
        identity_df.select(
            "source_system",
            "source_table",
            "source_customer_id"
        ),
        ["source_system", "source_table", "source_customer_id"],
        "left_anti"
    )
)

print(f"Missing identity records: {missing_df.count()}")
display(missing_df)


# COMMAND ----------

identity_df.groupBy("canonical_customer_id").count().orderBy("count", ascending=False).show(10)

# COMMAND ----------

display(
    identity_df
    .groupBy("canonical_customer_id")
    .agg(
        F.count("*").alias("source_records"),
        F.collect_set("source_system").alias("systems")
    )
    .filter(F.col("source_records") > 1)
    .orderBy(F.col("source_records").desc())
)

# COMMAND ----------

