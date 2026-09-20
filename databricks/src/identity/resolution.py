"""Conservative, deterministic Spark identity resolution for the three customer sources."""

from functools import reduce

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark import StorageLevel

from identity.config import (
    CATALOG,
    CUSTOMER_IDENTITY_SOURCES,
    SILVER_SCHEMA,
    CustomerIdentitySourceConfig,
    full_identity_map_table_name,
)

_RECORD_KEY_SEPARATOR = "\u001f"
_STRONG_SIGNALS = ("exact_email", "exact_phone", "exact_name_dob")


def ensure_identity_schema(spark: SparkSession) -> None:
    """Create the existing Unity Catalog Silver schema if needed."""
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SILVER_SCHEMA}")


def source_table_exists(spark: SparkSession, source: CustomerIdentitySourceConfig) -> bool:
    """Return whether a configured Silver customer source exists."""
    return spark.catalog.tableExists(source.full_table_name)


def _blank_to_null(column: Column) -> Column:
    trimmed = F.trim(column.cast("string"))
    return F.when(trimmed == "", F.lit(None).cast("string")).otherwise(trimmed)


def _normalize_email(column: Column) -> Column:
    return F.lower(_blank_to_null(column))


def _normalize_phone(column: Column) -> Column:
    digits = F.regexp_replace(_blank_to_null(column), "[^0-9]", "")
    return F.when(F.length(digits).between(7, 15), digits)


def _normalize_name(column: Column) -> Column:
    """Normalize case, whitespace, and punctuation without applying fuzzy matching."""
    normalized = F.regexp_replace(F.lower(_blank_to_null(column)), r"[^\p{L}\p{N}\s]", "")
    normalized = F.trim(F.regexp_replace(normalized, r"\s+", " "))
    return F.when(normalized == "", F.lit(None).cast("string")).otherwise(normalized)


def _normalize_country(column: Column) -> Column:
    return F.lower(_blank_to_null(column))


def _try_cast_column(column_name: str, data_type: str) -> Column:
    """Use Spark's tolerant cast so deliberately corrupt source values become null."""
    escaped_name = column_name.replace("`", "``")
    return F.expr(f"try_cast(`{escaped_name}` AS {data_type})")


def _required_columns(source: CustomerIdentitySourceConfig) -> set[str]:
    columns = {
        source.customer_id_column,
        source.email_column,
        source.first_name_column,
        source.last_name_column,
        source.country_column,
        source.transformed_at_column,
    }
    if source.phone_column:
        columns.add(source.phone_column)
    if source.date_of_birth_column:
        columns.add(source.date_of_birth_column)
    return columns


def _project_source(spark: SparkSession, source: CustomerIdentitySourceConfig) -> DataFrame:
    """Read and normalize one source into the common identity-input shape."""
    source_df = spark.table(source.full_table_name)
    missing = _required_columns(source) - set(source_df.columns)
    if missing:
        raise ValueError(f"{source.full_table_name} is missing required identity columns: {sorted(missing)}")

    phone = _normalize_phone(F.col(source.phone_column)) if source.phone_column else F.lit(None).cast("string")
    date_of_birth = (
        _try_cast_column(source.date_of_birth_column, "DATE")
        if source.date_of_birth_column
        else F.lit(None).cast("date")
    )
    return source_df.select(
        F.lit(source.source_system).alias("source_system"),
        F.lit(source.source_table).alias("source_table"),
        _blank_to_null(F.col(source.customer_id_column)).alias("source_customer_id"),
        _normalize_email(F.col(source.email_column)).alias("email_normalized"),
        phone.alias("phone_normalized"),
        _normalize_name(F.col(source.first_name_column)).alias("first_name_normalized"),
        _normalize_name(F.col(source.last_name_column)).alias("last_name_normalized"),
        date_of_birth.alias("date_of_birth_normalized"),
        _normalize_country(F.col(source.country_column)).alias("country_normalized"),
        _try_cast_column(source.transformed_at_column, "TIMESTAMP").alias("source_transformed_at"),
    )


def load_identity_inputs(
    spark: SparkSession,
    sources: list[CustomerIdentitySourceConfig] = CUSTOMER_IDENTITY_SOURCES,
) -> DataFrame:
    """Load the three Silver customer tables; generator truth is intentionally never read."""
    projected = [_project_source(spark, source) for source in sources]
    if not projected:
        raise ValueError("At least one customer identity source is required")
    inputs = reduce(lambda left, right: left.unionByName(right), projected)
    inputs = inputs.filter(F.col("source_customer_id").isNotNull())
    return inputs.withColumn(
        "_record_key",
        F.concat_ws(_RECORD_KEY_SEPARATOR, F.col("source_system"), F.col("source_customer_id")),
    )


def _strong_signal_rows(records: DataFrame) -> DataFrame:
    """Return non-null normalized strong signals in a join-friendly shape."""
    signal_specs = [
        ("exact_email", F.col("email_normalized")),
        ("exact_phone", F.col("phone_normalized")),
        (
            "exact_name_dob",
            F.concat_ws(
                _RECORD_KEY_SEPARATOR,
                F.col("first_name_normalized"),
                F.col("last_name_normalized"),
                F.col("date_of_birth_normalized").cast("string"),
            ),
        ),
    ]
    rows: list[DataFrame] = []
    for signal_type, signal_value in signal_specs:
        valid = signal_value.isNotNull()
        if signal_type == "exact_name_dob":
            valid = (
                F.col("first_name_normalized").isNotNull()
                & F.col("last_name_normalized").isNotNull()
                & F.col("date_of_birth_normalized").isNotNull()
            )
        rows.append(
            records.filter(valid).select(
                "_record_key", "source_system", F.lit(signal_type).alias("signal_type"), signal_value.alias("signal_value")
            )
        )
    return reduce(lambda left, right: left.unionByName(right), rows)


def _signal_profiles(signal_rows: DataFrame) -> DataFrame:
    """Identify signals shared cross-domain and signals duplicated within a domain."""
    per_source = signal_rows.groupBy("signal_type", "signal_value", "source_system").agg(
        F.countDistinct("_record_key").alias("records_in_source")
    )
    return per_source.groupBy("signal_type", "signal_value").agg(
        F.countDistinct("source_system").alias("source_system_count"),
        F.max("records_in_source").alias("max_records_in_one_source"),
    )


def _ambiguous_records(signal_rows: DataFrame, profiles: DataFrame) -> DataFrame:
    """Flag records whose exact email or phone is shared by multiple records in a source."""
    return (
        signal_rows.join(profiles, ["signal_type", "signal_value"])
        .filter(
            F.col("signal_type").isin("exact_email", "exact_phone")
            & (F.col("max_records_in_one_source") > 1)
        )
        .select("_record_key")
        .distinct()
    )


def _strong_edges(signal_rows: DataFrame, profiles: DataFrame) -> DataFrame:
    """Create unambiguous cross-domain links for the three accepted strong signals."""
    usable = (
        signal_rows.join(profiles, ["signal_type", "signal_value"])
        .filter(
            (F.col("source_system_count") > 1)
            & (F.col("max_records_in_one_source") == 1)
            & F.col("signal_type").isin(*_STRONG_SIGNALS)
        )
        .select("_record_key", "source_system", "signal_type", "signal_value")
    )
    left = usable.alias("left")
    right = usable.alias("right")
    return (
        left.join(
            right,
            (F.col("left.signal_type") == F.col("right.signal_type"))
            & (F.col("left.signal_value") == F.col("right.signal_value"))
            & (F.col("left.source_system") != F.col("right.source_system"))
            & (F.col("left._record_key") < F.col("right._record_key")),
        )
        .select(
            F.col("left._record_key").alias("left_record_key"),
            F.col("right._record_key").alias("right_record_key"),
            F.col("left.signal_type").alias("signal_type"),
        )
        .dropDuplicates()
    )


def _conflict_records(edges: DataFrame) -> DataFrame:
    """Find records whose different strong signals point to different source records."""
    directed = edges.select(
        F.col("left_record_key").alias("_record_key"),
        F.col("right_record_key").alias("target_record_key"),
        "signal_type",
    ).unionByName(
        edges.select(
            F.col("right_record_key").alias("_record_key"),
            F.col("left_record_key").alias("target_record_key"),
            "signal_type",
        )
    )
    conflict_seeds = (
        directed.groupBy("_record_key")
        .agg(
            F.countDistinct("target_record_key").alias("target_count"),
            F.countDistinct("signal_type").alias("signal_count"),
        )
        .filter((F.col("target_count") > 1) & (F.col("signal_count") > 1))
        .select("_record_key")
    )
    # A record with conflicting evidence cannot be safely joined, nor can either direct target
    # of that conflicting evidence. Flag all of them instead of retaining a partial merge.
    involved = edges.join(
        conflict_seeds.alias("left_conflict"),
        edges.left_record_key == F.col("left_conflict._record_key"),
        "inner",
    ).select(F.col("right_record_key").alias("_record_key")).unionByName(
        edges.join(
            conflict_seeds.alias("right_conflict"),
            edges.right_record_key == F.col("right_conflict._record_key"),
            "inner",
        ).select(F.col("left_record_key").alias("_record_key"))
    )
    return conflict_seeds.unionByName(involved).distinct()


def _remove_flagged_edges(edges: DataFrame, ambiguous: DataFrame, conflicts: DataFrame) -> DataFrame:
    """Prevent ambiguous or conflicting records from entering accepted components."""
    flagged = ambiguous.unionByName(conflicts).distinct()
    return (
        edges.join(flagged, edges.left_record_key == flagged._record_key, "left_anti")
        .join(flagged, edges.right_record_key == flagged._record_key, "left_anti")
    )


def _component_labels(records: DataFrame, accepted_edges: DataFrame, max_iterations: int = 50) -> DataFrame:
    """Find deterministic connected components with iterative minimum-anchor propagation."""
    # The graph is small but reused during every propagation pass. Materializing the two changing
    # inputs prevents Spark from re-planning all preceding signal joins on each iteration.
    labels = (
        records.select("_record_key")
        .withColumn("component_anchor", F.col("_record_key"))
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    labels.count()
    connections = accepted_edges.select(
        F.col("left_record_key").alias("_record_key"), F.col("right_record_key").alias("neighbor_key")
    ).unionByName(
        accepted_edges.select(
            F.col("right_record_key").alias("_record_key"), F.col("left_record_key").alias("neighbor_key")
        )
    ).dropDuplicates().persist(StorageLevel.MEMORY_AND_DISK)

    if connections.count() == 0:
        connections.unpersist()
        return labels

    for _ in range(max_iterations):
        neighbor_labels = (
            connections.join(
                labels.select(
                    F.col("_record_key").alias("neighbor_key"),
                    F.col("component_anchor").alias("neighbor_anchor"),
                ),
                "neighbor_key",
            )
            .groupBy("_record_key")
            .agg(F.min("neighbor_anchor").alias("neighbor_anchor"))
        )
        updated = (
            labels.join(neighbor_labels, "_record_key", "left")
            .select(
                "_record_key",
                F.least(F.col("component_anchor"), F.col("neighbor_anchor")).alias("component_anchor"),
            )
            .persist(StorageLevel.MEMORY_AND_DISK)
        )
        # This one-row aggregate both detects convergence and fully materializes ``updated`` for
        # the next pass. It replaces the prior repeated full-plan count checks.
        has_changes = (
            updated.alias("updated")
            .join(labels.alias("current"), "_record_key")
            .agg(
                F.max(
                    F.when(
                        F.col("updated.component_anchor") != F.col("current.component_anchor"), F.lit(1)
                    ).otherwise(F.lit(0))
                ).alias("has_changes")
            )
            .first()["has_changes"]
        )
        if has_changes == 0:
            updated.unpersist()
            connections.unpersist()
            return labels
        labels.unpersist()
        labels = updated
    connections.unpersist()
    raise RuntimeError("Identity component labeling did not converge within 50 iterations")


def _weak_candidate_edges(candidate_records: DataFrame) -> DataFrame:
    """Return non-merging cross-domain name-and-country candidate pairs."""
    eligible = candidate_records.filter(
        F.col("first_name_normalized").isNotNull()
        & F.col("last_name_normalized").isNotNull()
        & F.col("country_normalized").isNotNull()
    )
    left = eligible.alias("left")
    right = eligible.alias("right")
    return (
        left.join(
            right,
            (F.col("left.first_name_normalized") == F.col("right.first_name_normalized"))
            & (F.col("left.last_name_normalized") == F.col("right.last_name_normalized"))
            & (F.col("left.country_normalized") == F.col("right.country_normalized"))
            & (F.col("left.source_system") != F.col("right.source_system"))
            & (F.col("left._record_key") < F.col("right._record_key")),
        )
        .select(
            F.col("left._record_key").alias("left_record_key"),
            F.col("right._record_key").alias("right_record_key"),
        )
        .dropDuplicates()
    )


def resolve_customer_identities(identity_inputs: DataFrame) -> DataFrame:
    """Resolve customer records into a conservative identity map without any truth-data input."""
    records = identity_inputs.dropDuplicates(["_record_key"]).persist(StorageLevel.MEMORY_AND_DISK)
    signal_rows = _strong_signal_rows(records).persist(StorageLevel.MEMORY_AND_DISK)
    profiles = _signal_profiles(signal_rows).persist(StorageLevel.MEMORY_AND_DISK)
    ambiguous = _ambiguous_records(signal_rows, profiles)
    edges = _strong_edges(signal_rows, profiles).persist(StorageLevel.MEMORY_AND_DISK)
    conflicts = _conflict_records(edges)
    accepted_edges = _remove_flagged_edges(edges, ambiguous, conflicts)
    labels = _component_labels(records, accepted_edges)

    component_sizes = labels.groupBy("component_anchor").agg(F.count("*").alias("component_size"))
    accepted_signals = (
        accepted_edges.select(
            F.col("left_record_key").alias("_record_key"), "signal_type"
        ).unionByName(
            accepted_edges.select(F.col("right_record_key").alias("_record_key"), "signal_type")
        )
        .groupBy("_record_key")
        .agg(F.sort_array(F.collect_set("signal_type")).alias("match_signals"))
    )

    eligible_for_candidates = (
        records.join(labels, "_record_key")
        .join(component_sizes, "component_anchor")
        .filter(F.col("component_size") == 1)
        .join(ambiguous, "_record_key", "left_anti")
        .join(conflicts, "_record_key", "left_anti")
        .select(
            "_record_key",
            "source_system",
            "first_name_normalized",
            "last_name_normalized",
            "country_normalized",
        )
    )
    candidate_edges = _weak_candidate_edges(eligible_for_candidates)
    directed_candidates = candidate_edges.select(
        F.col("left_record_key").alias("_record_key"), F.col("right_record_key").alias("candidate_record_key")
    ).unionByName(
        candidate_edges.select(
            F.col("right_record_key").alias("_record_key"), F.col("left_record_key").alias("candidate_record_key")
        )
    )
    candidate_anchors = (
        directed_candidates.join(
            labels.select(
                F.col("_record_key").alias("candidate_record_key"),
                F.col("component_anchor").alias("candidate_anchor"),
            ),
            "candidate_record_key",
        )
        .groupBy("_record_key")
        .agg(F.sort_array(F.collect_set("candidate_anchor")).alias("candidate_anchors"))
        .withColumn(
            "candidate_anchor",
            F.when(F.size("candidate_anchors") == 1, F.element_at("candidate_anchors", 1)),
        )
        .withColumn("has_candidate", F.lit(True))
        .select("_record_key", "candidate_anchor", "has_candidate")
    )

    empty_signals = F.expr("CAST(array() AS ARRAY<STRING>)")
    resolved = (
        records.join(labels, "_record_key")
        .join(component_sizes, "component_anchor")
        .join(accepted_signals, "_record_key", "left")
        .join(ambiguous.withColumn("is_ambiguous", F.lit(True)), "_record_key", "left")
        .join(conflicts.withColumn("is_conflict", F.lit(True)), "_record_key", "left")
        .join(candidate_anchors, "_record_key", "left")
        .withColumn("match_signals", F.coalesce(F.col("match_signals"), empty_signals))
        .withColumn(
            "match_status",
            F.when(F.col("is_conflict"), F.lit("conflict"))
            .when(F.col("is_ambiguous"), F.lit("ambiguous"))
            .when(F.col("component_size") > 1, F.lit("matched"))
            .when(F.col("has_candidate"), F.lit("candidate"))
            .otherwise(F.lit("unmatched")),
        )
        .withColumn(
            "match_rule",
            F.when(F.col("match_status") == "matched", F.concat_ws("+", F.col("match_signals")))
            .when(F.col("match_status") == "candidate", F.lit("name_country_candidate"))
            .otherwise(F.lit("none")),
        )
        .select(
            F.sha2(F.concat(F.lit("identity|"), F.col("component_anchor")), 256).alias("canonical_customer_id"),
            "source_system",
            "source_table",
            "source_customer_id",
            "match_status",
            "match_rule",
            "match_signals",
            F.when(
                F.col("candidate_anchor").isNotNull(),
                F.sha2(F.concat(F.lit("identity|"), F.col("candidate_anchor")), 256),
            ).cast("string").alias("candidate_canonical_customer_id"),
            "source_transformed_at",
            F.current_timestamp().alias("resolved_at"),
        )
    )
    return resolved


def write_identity_map(identity_map_df: DataFrame) -> None:
    """Overwrite the managed Delta identity map for the MVP/bootstrap implementation."""
    (
        identity_map_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(full_identity_map_table_name())
    )
