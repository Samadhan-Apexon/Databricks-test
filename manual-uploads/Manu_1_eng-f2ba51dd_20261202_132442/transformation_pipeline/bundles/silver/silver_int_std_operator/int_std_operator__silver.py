# Databricks notebook source

# COMMAND ----------

import logging
import re
from datetime import datetime

import dlt
import pyspark.sql.functions as F
import pyspark.sql.types as T
from pyspark.sql import DataFrame

# COMMAND ----------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
logger = logging.getLogger("silver_int_std_operator")

# COMMAND ----------

# ---------------------------------------------------------------------------
# Widget declarations — all configurable parameters surfaced here
# ---------------------------------------------------------------------------
dbutils.widgets.text("catalog", "manufacturing_catalog", "Target Catalog")
dbutils.widgets.text("schema", "curated", "Target Schema")
dbutils.widgets.text(
    "uc_volume_path",
    "/Volumes/manufacturing_catalog/default/landing",
    "UC Volume Base Path",
)
dbutils.widgets.text("source_file", "curated.int_std_operator.csv", "Source CSV Filename")
dbutils.widgets.text("pipeline_name", "silver_int_std_operator", "Pipeline/Stage Name")

# COMMAND ----------

# ---------------------------------------------------------------------------
# Resolve widget values
# ---------------------------------------------------------------------------
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
UC_VOLUME_PATH = dbutils.widgets.get("uc_volume_path").rstrip("/")
SOURCE_FILE = dbutils.widgets.get("source_file").strip()
PIPELINE_NAME = dbutils.widgets.get("pipeline_name").strip()

TARGET_TABLE = f"{CATALOG}.{SCHEMA}.int_std_operator"
SOURCE_PATH = f"{UC_VOLUME_PATH}/{SOURCE_FILE}"

logger.info("Pipeline         : %s", PIPELINE_NAME)
logger.info("Target table     : %s", TARGET_TABLE)
logger.info("Source path      : %s", SOURCE_PATH)

# COMMAND ----------

# ---------------------------------------------------------------------------
# Schema definition — explicit column-level schema for the source CSV
# Adjust field names / types to match the actual CSV header as needed.
# ---------------------------------------------------------------------------
SOURCE_SCHEMA = T.StructType(
    [
        T.StructField("operator_id",          T.StringType(),    True),
        T.StructField("operator_code",        T.StringType(),    True),
        T.StructField("operator_name",        T.StringType(),    True),
        T.StructField("operator_type",        T.StringType(),    True),
        T.StructField("department_id",        T.StringType(),    True),
        T.StructField("department_name",      T.StringType(),    True),
        T.StructField("shift_id",             T.StringType(),    True),
        T.StructField("shift_description",    T.StringType(),    True),
        T.StructField("standard_hours",       T.StringType(),    True),  # cast later
        T.StructField("efficiency_rate",      T.StringType(),    True),  # cast later
        T.StructField("certification_level",  T.StringType(),    True),
        T.StructField("is_active",            T.StringType(),    True),  # cast later
        T.StructField("effective_start_date", T.StringType(),    True),  # cast later
        T.StructField("effective_end_date",   T.StringType(),    True),  # cast later
        T.StructField("created_date",         T.StringType(),    True),  # cast later
        T.StructField("updated_date",         T.StringType(),    True),  # cast later
        T.StructField("created_by",           T.StringType(),    True),
        T.StructField("updated_by",           T.StringType(),    True),
        T.StructField("source_system",        T.StringType(),    True),
        T.StructField("record_status",        T.StringType(),    True),
    ]
)

# Business-key columns used for deduplication
BUSINESS_KEY_COLS = ["operator_id", "operator_code"]

# Required (non-nullable) columns — rows missing these are dropped
REQUIRED_COLS = ["operator_id", "operator_code", "operator_name"]

# COMMAND ----------

# ---------------------------------------------------------------------------
# Helper functions
# ---------------------------------------------------------------------------

def _validate_required_columns(df: DataFrame, required: list[str]) -> None:
    """Raise ValueError when any required column is absent from the DataFrame."""
    missing = [c for c in required if c not in df.columns]
    if missing:
        raise ValueError(
            f"[{PIPELINE_NAME}] Source data is missing required columns: {missing}. "
            f"Available columns: {df.columns}"
        )
    logger.info("Column validation passed — all required columns present.")


def _trim_string_columns(df: DataFrame) -> DataFrame:
    """Strip leading/trailing whitespace from all StringType columns."""
    string_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, T.StringType)]
    for col_name in string_cols:
        df = df.withColumn(col_name, F.trim(F.col(col_name)))
    logger.info("Trimmed %d string column(s).", len(string_cols))
    return df


def _normalise_nulls(df: DataFrame) -> DataFrame:
    """Replace common null-sentinel strings with real SQL NULL."""
    null_sentinels = ["", "NULL", "null", "Null", "N/A", "n/a", "NA", "na", "NONE", "None", "none", "#N/A"]
    string_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, T.StringType)]
    for col_name in string_cols:
        df = df.withColumn(
            col_name,
            F.when(F.col(col_name).isin(null_sentinels), F.lit(None).cast(T.StringType()))
             .otherwise(F.col(col_name)),
        )
    logger.info("Null-sentinel normalisation applied to %d string column(s).", len(string_cols))
    return df


def _cast_typed_columns(df: DataFrame) -> DataFrame:
    """Cast columns from raw StringType to their intended semantic types."""
    date_fmt = "yyyy-MM-dd"
    ts_fmt   = "yyyy-MM-dd HH:mm:ss"

    casts: list[tuple[str, object, str | None]] = [
        # (column_name, target_type, optional_format)
        ("standard_hours",       T.DoubleType(),    None),
        ("efficiency_rate",      T.DoubleType(),    None),
        ("effective_start_date", T.DateType(),      date_fmt),
        ("effective_end_date",   T.DateType(),      date_fmt),
        ("created_date",         T.TimestampType(), ts_fmt),
        ("updated_date",         T.TimestampType(), ts_fmt),
        ("is_active",            T.BooleanType(),   None),
    ]

    for col_name, target_type, fmt in casts:
        if col_name not in df.columns:
            logger.warning("Column '%s' not found — skipping cast.", col_name)
            continue
        if isinstance(target_type, (T.DateType,)) and fmt:
            df = df.withColumn(col_name, F.to_date(F.col(col_name), fmt))
        elif isinstance(target_type, T.TimestampType) and fmt:
            df = df.withColumn(col_name, F.to_timestamp(F.col(col_name), fmt))
        else:
            df = df.withColumn(col_name, F.col(col_name).cast(target_type))

    logger.info("Type casting applied to %d column(s).", len(casts))
    return df


def _apply_default_values(df: DataFrame) -> DataFrame:
    """Fill known business defaults for critical nullable columns."""
    df = (
        df
        .withColumn(
            "operator_type",
            F.coalesce(F.col("operator_type"), F.lit("UNKNOWN")),
        )
        .withColumn(
            "record_status",
            F.coalesce(F.col("record_status"), F.lit("ACTIVE")),
        )
        .withColumn(
            "is_active",
            F.coalesce(F.col("is_active"), F.lit(True)),
        )
        .withColumn(
            "standard_hours",
            F.coalesce(F.col("standard_hours"), F.lit(0.0).cast(T.DoubleType())),
        )
        .withColumn(
            "efficiency_rate",
            F.coalesce(F.col("efficiency_rate"), F.lit(0.0).cast(T.DoubleType())),
        )
    )
    logger.info("Default values applied for nullable columns.")
    return df


def _standardise_categorical_columns(df: DataFrame) -> DataFrame:
    """Upper-case categorical/code columns for consistency."""
    upper_cols = ["operator_code", "operator_type", "certification_level", "record_status", "source_system"]
    for col_name in upper_cols:
        if col_name in df.columns:
            df = df.withColumn(col_name, F.upper(F.col(col_name)))
    logger.info("Categorical columns upper-cased.")
    return df


def _deduplicate(df: DataFrame, key_cols: list[str]) -> DataFrame:
    """
    Deduplicate rows using business keys.
    For duplicate keys, keep the record with the most recent updated_date;
    fall back to created_date, then arbitrary row-number ordering.
    """
    sort_col = "updated_date" if "updated_date" in df.columns else "created_date"

    from pyspark.sql.window import Window

    win = (
        Window
        .partitionBy(*key_cols)
        .orderBy(F.col(sort_col).desc_nulls_last(), F.monotonically_increasing_id().desc())
    )

    df_ranked = df.withColumn("_dedup_rank", F.row_number().over(win))
    df_deduped = df_ranked.filter(F.col("_dedup_rank") == 1).drop("_dedup_rank")

    logger.info("Deduplication complete on keys: %s", key_cols)
    return df_deduped


def _add_audit_columns(df: DataFrame) -> DataFrame:
    """Append pipeline audit / lineage columns."""
    df = (
        df
        .withColumn("_pipeline_name",    F.lit(PIPELINE_NAME))
        .withColumn("_source_file_path", F.lit(SOURCE_PATH))
        .withColumn("_ingested_at",      F.current_timestamp())
    )
    logger.info("Audit columns appended.")
    return df


# COMMAND ----------

# ---------------------------------------------------------------------------
# DLT Source layer — read the raw CSV from the UC Volume
# ---------------------------------------------------------------------------

@dlt.table(
    name="bronze_int_std_operator_raw",
    comment="Raw CSV ingest of int_std_operator from UC Volume — no transformations applied.",
    table_properties={
        "quality":                  "bronze",
        "pipelines.autoOptimize.managed": "true",
    },
)
def bronze_int_std_operator_raw() -> DataFrame:
    """Read the source CSV file into a DLT managed table."""
    logger.info("Reading source CSV from: %s", SOURCE_PATH)

    df = (
        spark.read
             .format("csv")
             .option("header",            "true")
             .option("inferSchema",       "false")
             .option("enforceSchema",     "true")
             .option("nullValue",         "")
             .option("emptyValue",        "")
             .option("multiLine",         "false")
             .option("escape",            '"')
             .schema(SOURCE_SCHEMA)
             .load(SOURCE_PATH)
    )

    logger.info("Bronze raw table loaded — schema: %s", df.schema.simpleString())
    return df


# COMMAND ----------

# ---------------------------------------------------------------------------
# DLT Silver layer — cleanse, cast, deduplicate
# ---------------------------------------------------------------------------

@dlt.table(
    name="int_std_operator",
    comment=(
        "Silver curated table for int_std_operator. "
        "Cleansed, type-cast, null-handled, and deduplicated records "
        "sourced from manufacturing_catalog UC Volume CSV."
    ),
    table_properties={
        "quality":                        "silver",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact":   "true",
        "pipelines.autoOptimize.managed":   "true",
    },
)
@dlt.expect_or_drop("valid_operator_id",   "operator_id IS NOT NULL")
@dlt.expect_or_drop("valid_operator_code", "operator_code IS NOT NULL")
@dlt.expect_or_drop("valid_operator_name", "operator_name IS NOT NULL")
@dlt.expect("valid_standard_hours",        "standard_hours >= 0 OR standard_hours IS NULL")
@dlt.expect("valid_efficiency_rate",       "efficiency_rate >= 0 OR efficiency_rate IS NULL")
@dlt.expect("valid_effective_dates",
            "effective_end_date IS NULL OR effective_start_date IS NULL OR "
            "effective_end_date >= effective_start_date")
def int_std_operator() -> DataFrame:
    """
    Silver transformation for int_std_operator.

    Steps
    -----
    1. Read from the bronze raw DLT table.
    2. Validate required columns are present.
    3. Trim whitespace from all string columns.
    4. Normalise null-sentinel strings → SQL NULL.
    5. Cast columns to their target semantic types.
    6. Apply business default values for nullable columns.
    7. Standardise categorical/code columns (upper-case).
    8. Deduplicate on business keys (operator_id, operator_code).
    9. Append pipeline audit columns.
    """

    # ------------------------------------------------------------------
    # Step 1 — Source read from bronze DLT table
    # ------------------------------------------------------------------
    df: DataFrame = dlt.read("bronze_int_std_operator_raw")
    logger.info("Step 1 complete — bronze source loaded. Row count (approx): stream/batch.")

    # ------------------------------------------------------------------
    # Step 2 — Column-level validation (fail fast in non-DLT contexts)
    # ------------------------------------------------------------------
    try:
        _validate_required_columns(df, REQUIRED_COLS)
    except ValueError as exc:
        logger.error("Column validation failed: %s", exc)
        raise

    # ------------------------------------------------------------------
    # Step 3 — Trim whitespace from all string columns
    # ------------------------------------------------------------------
    df = _trim_string_columns(df)
    logger.info("Step 3 complete — string columns trimmed.")

    # ------------------------------------------------------------------
    # Step 4 — Normalise null-sentinel strings to real SQL NULL
    # ------------------------------------------------------------------
    df = _normalise_nulls(df)
    logger.info("Step 4 complete — null sentinels normalised.")

    # ------------------------------------------------------------------
    # Step 5 — Cast columns to target semantic types
    # ------------------------------------------------------------------
    df = _cast_typed_columns(df)
    logger.info("Step 5 complete — column types cast.")

    # ------------------------------------------------------------------
    # Step 6 — Apply business default values for nullable columns
    # ------------------------------------------------------------------
    df = _apply_default_values(df)
    logger.info("Step 6 complete — defaults applied.")

    # ------------------------------------------------------------------
    # Step 7 — Standardise categorical/code columns
    # ------------------------------------------------------------------
    df = _standardise_categorical_columns(df)
    logger.info("Step 7 complete — categorical columns standardised.")

    # ------------------------------------------------------------------
    # Step 8 — Deduplicate on business keys
    # ------------------------------------------------------------------
    df = _deduplicate(df, BUSINESS_KEY_COLS)
    logger.info("Step 8 complete — deduplication applied.")

    # ------------------------------------------------------------------
    # Step 9 — Append audit / lineage columns
    # ------------------------------------------------------------------
    df = _add_audit_columns(df)
    logger.info("Step 9 complete — audit columns appended.")

    # ------------------------------------------------------------------
    # Final column ordering — business keys first, then attributes,
    # then temporal/audit columns last
    # ------------------------------------------------------------------
    ordered_columns = [
        # Business keys
        "operator_id",
        "operator_code",
        # Core attributes
        "operator_name",
        "operator_type",
        "certification_level",
        "is_active",
        # Department / shift
        "department_id",
        "department_name",
        "shift_id",
        "shift_description",
        # Numeric measures
        "standard_hours",
        "efficiency_rate",
        # Effective dating
        "effective_start_date",
        "effective_end_date",
        # Record metadata
        "record_status",
        "source_system",
        # Created / updated
        "created_date",
        "updated_date",
        "created_by",
        "updated_by",
        # Pipeline audit
        "_pipeline_name",
        "_source_file_path",
        "_ingested_at",
    ]

    # Only select columns that exist in the DataFrame (defensive ordering)
    final_cols = [c for c in ordered_columns if c in df.columns]
    extra_cols = [c for c in df.columns if c not in final_cols]
    df = df.select(final_cols + extra_cols)

    logger.info(
        "Silver transformation complete. Final schema: %s",
        df.schema.simpleString(),
    )
    return df

# COMMAND ----------