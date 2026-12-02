# Databricks notebook source

# COMMAND ----------

import dlt
import logging
import re
from datetime import datetime
from functools import reduce

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, LongType, DoubleType,
    TimestampType, DateType, BooleanType
)

# COMMAND ----------

# ---------------------------------------------------------------------------
# Widget / parameter definitions
# ---------------------------------------------------------------------------
dbutils.widgets.text("catalog",        "manufacturing_catalog", "Unity Catalog")
dbutils.widgets.text("schema",         "curated",               "Target Schema")
dbutils.widgets.text("table",          "int_std_quality",       "Target Table")
dbutils.widgets.text("source_volume",  "/Volumes/manufacturing_catalog/default/landing", "Source UC Volume Path")
dbutils.widgets.text("source_file",    "curated.int_std_quality.csv",                   "Source CSV File Name")
dbutils.widgets.text("quarantine_mode","drop",                  "Quality Failure Mode: drop | quarantine")

# COMMAND ----------

# ---------------------------------------------------------------------------
# Logger setup
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s"
)
logger = logging.getLogger("silver_int_std_quality")

# COMMAND ----------

# ---------------------------------------------------------------------------
# Read widget values (resolved at notebook-attachment time; also safe inside
# DLT because DLT evaluates widget defaults when the pipeline runs)
# ---------------------------------------------------------------------------
CATALOG        = dbutils.widgets.get("catalog")
SCHEMA         = dbutils.widgets.get("schema")
TABLE          = dbutils.widgets.get("table")
SOURCE_VOLUME  = dbutils.widgets.get("source_volume").rstrip("/")
SOURCE_FILE    = dbutils.widgets.get("source_file")
QUARANTINE_MODE = dbutils.widgets.get("quarantine_mode").strip().lower()

FULL_TARGET    = f"{CATALOG}.{SCHEMA}.{TABLE}"
SOURCE_PATH    = f"{SOURCE_VOLUME}/{SOURCE_FILE}"

logger.info("Configuration resolved → target=%s  source=%s  quarantine_mode=%s",
            FULL_TARGET, SOURCE_PATH, QUARANTINE_MODE)

# COMMAND ----------

# ---------------------------------------------------------------------------
# Input validation helpers
# ---------------------------------------------------------------------------

def _validate_config() -> None:
    """Fail fast if mandatory configuration values are missing or malformed."""
    errors = []
    if not CATALOG:
        errors.append("'catalog' widget is empty.")
    if not SCHEMA:
        errors.append("'schema' widget is empty.")
    if not TABLE:
        errors.append("'table' widget is empty.")
    if not SOURCE_VOLUME:
        errors.append("'source_volume' widget is empty.")
    if not SOURCE_FILE:
        errors.append("'source_file' widget is empty.")
    if QUARANTINE_MODE not in ("drop", "quarantine"):
        errors.append(f"'quarantine_mode' must be 'drop' or 'quarantine', got '{QUARANTINE_MODE}'.")
    if errors:
        msg = "Configuration validation failed:\n" + "\n".join(f"  • {e}" for e in errors)
        logger.error(msg)
        raise ValueError(msg)

_validate_config()
logger.info("Configuration validation passed.")

# COMMAND ----------

# ---------------------------------------------------------------------------
# Schema definition for the source CSV
# (Adjust column names / types to match the actual CSV header)
# ---------------------------------------------------------------------------

SOURCE_SCHEMA = StructType([
    StructField("quality_id",           StringType(),    True),
    StructField("product_id",           StringType(),    True),
    StructField("batch_id",             StringType(),    True),
    StructField("plant_code",           StringType(),    True),
    StructField("inspection_date",      StringType(),    True),  # cast to DateType later
    StructField("standard_code",        StringType(),    True),
    StructField("measured_value",       StringType(),    True),  # cast to DoubleType later
    StructField("uom",                  StringType(),    True),
    StructField("lower_spec_limit",     StringType(),    True),  # cast to DoubleType later
    StructField("upper_spec_limit",     StringType(),    True),  # cast to DoubleType later
    StructField("pass_fail_flag",       StringType(),    True),
    StructField("inspector_id",         StringType(),    True),
    StructField("remarks",              StringType(),    True),
    StructField("created_ts",           StringType(),    True),  # cast to TimestampType later
    StructField("updated_ts",           StringType(),    True),  # cast to TimestampType later
    StructField("record_source",        StringType(),    True),
])

# Business key columns that must be non-null for a valid record
BUSINESS_KEY_COLS = ["quality_id", "product_id", "batch_id", "plant_code", "inspection_date"]

# COMMAND ----------

# ---------------------------------------------------------------------------
# Transformation helper functions
# ---------------------------------------------------------------------------

def _standardise_column_names(df: DataFrame) -> DataFrame:
    """
    Lower-case all column names and replace spaces / special chars with
    underscores so the schema is consistent regardless of CSV formatting.
    """
    renamed = {c: re.sub(r"[^0-9a-zA-Z_]", "_", c.strip().lower()) for c in df.columns}
    for old, new in renamed.items():
        if old != new:
            logger.info("Renaming column '%s' → '%s'", old, new)
            df = df.withColumnRenamed(old, new)
    return df


def _cast_data_types(df: DataFrame) -> DataFrame:
    """Cast raw string columns to their target data types with safe coercion."""
    df = (
        df
        .withColumn("inspection_date",  F.to_date(F.col("inspection_date"),  "yyyy-MM-dd"))
        .withColumn("measured_value",   F.col("measured_value").cast(DoubleType()))
        .withColumn("lower_spec_limit", F.col("lower_spec_limit").cast(DoubleType()))
        .withColumn("upper_spec_limit", F.col("upper_spec_limit").cast(DoubleType()))
        .withColumn("created_ts",
                    F.coalesce(
                        F.to_timestamp(F.col("created_ts"), "yyyy-MM-dd HH:mm:ss"),
                        F.to_timestamp(F.col("created_ts"), "yyyy-MM-dd'T'HH:mm:ss"),
                    ))
        .withColumn("updated_ts",
                    F.coalesce(
                        F.to_timestamp(F.col("updated_ts"), "yyyy-MM-dd HH:mm:ss"),
                        F.to_timestamp(F.col("updated_ts"), "yyyy-MM-dd'T'HH:mm:ss"),
                    ))
    )
    return df


def _apply_null_handling(df: DataFrame) -> DataFrame:
    """
    Replace empty strings with NULL, trim string columns, and apply default
    values for non-critical nullable fields.
    """
    # Trim all string columns and coerce empty strings to null
    string_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, StringType)]
    for col_name in string_cols:
        df = df.withColumn(
            col_name,
            F.when(F.trim(F.col(col_name)) == "", None)
             .otherwise(F.trim(F.col(col_name)))
        )

    # Apply sensible defaults for nullable non-key fields
    df = (
        df
        .withColumn("pass_fail_flag",
                    F.upper(F.coalesce(F.col("pass_fail_flag"), F.lit("UNKNOWN"))))
        .withColumn("uom",
                    F.coalesce(F.col("uom"), F.lit("N/A")))
        .withColumn("remarks",
                    F.coalesce(F.col("remarks"), F.lit("")))
        .withColumn("record_source",
                    F.coalesce(F.col("record_source"), F.lit(SOURCE_FILE)))
    )
    return df


def _derive_audit_columns(df: DataFrame) -> DataFrame:
    """Add Silver-layer audit / lineage columns."""
    return (
        df
        .withColumn("_silver_processed_ts", F.current_timestamp())
        .withColumn("_silver_source_file",  F.lit(SOURCE_FILE))
        .withColumn("_is_within_spec",
                    F.when(
                        F.col("measured_value").isNotNull()
                        & F.col("lower_spec_limit").isNotNull()
                        & F.col("upper_spec_limit").isNotNull(),
                        (F.col("measured_value") >= F.col("lower_spec_limit"))
                        & (F.col("measured_value") <= F.col("upper_spec_limit"))
                    ).otherwise(None))
    )


def _deduplicate(df: DataFrame) -> DataFrame:
    """
    Deduplicate by business key, keeping the row with the latest updated_ts.
    When updated_ts is null, fall back to created_ts; when both are null,
    any row is acceptable (row_number ties broken arbitrarily).
    """
    from pyspark.sql.window import Window

    dedup_key = BUSINESS_KEY_COLS
    ordering  = (
        F.col("updated_ts").desc_nulls_last(),
        F.col("created_ts").desc_nulls_last(),
    )
    window = Window.partitionBy(*dedup_key).orderBy(*ordering)

    df_ranked = df.withColumn("_row_num", F.row_number().over(window))
    df_deduped = df_ranked.filter(F.col("_row_num") == 1).drop("_row_num")

    logger.info("Deduplication applied on keys: %s", dedup_key)
    return df_deduped


def _validate_required_columns(df: DataFrame, required: list[str]) -> None:
    """Raise ValueError if any required column is absent from the DataFrame schema."""
    actual  = set(df.columns)
    missing = [c for c in required if c not in actual]
    if missing:
        msg = f"Required columns missing from source data: {missing}"
        logger.error(msg)
        raise ValueError(msg)

# COMMAND ----------

# ---------------------------------------------------------------------------
# DLT source: raw CSV ingestion from UC Volume
# ---------------------------------------------------------------------------

@dlt.table(
    name    = f"bronze_raw_{TABLE}",
    comment = f"Raw CSV ingestion from UC Volume for {TABLE}. No transformations applied.",
    table_properties = {
        "quality"          : "bronze",
        "layer"            : "bronze_raw",
        "pipline_stage_id" : "silver_int_std_quality",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact"  : "true",
    }
)
def bronze_raw_int_std_quality() -> DataFrame:
    logger.info("Reading raw CSV from: %s", SOURCE_PATH)
    try:
        df = (
            spark.read
                 .format("csv")
                 .option("header",          "true")
                 .option("inferSchema",     "false")
                 .option("multiLine",       "true")
                 .option("escape",          '"')
                 .option("nullValue",       "NULL")
                 .option("emptyValue",      "")
                 .option("mode",            "PERMISSIVE")
                 .option("columnNameOfCorruptRecord", "_corrupt_record")
                 .schema(SOURCE_SCHEMA)
                 .load(SOURCE_PATH)
        )
        logger.info("Raw CSV loaded successfully.")
        return df
    except Exception as exc:
        logger.error("Failed to read source CSV '%s': %s", SOURCE_PATH, exc)
        raise

# COMMAND ----------

# ---------------------------------------------------------------------------
# DLT target: Silver cleansed & deduplicated table
# ---------------------------------------------------------------------------

@dlt.table(
    name    = TABLE,
    comment = (
        f"Silver layer: cleansed, type-cast, null-handled, and deduplicated records "
        f"from {SOURCE_FILE} targeting {FULL_TARGET}."
    ),
    table_properties = {
        "quality"          : "silver",
        "layer"            : "silver",
        "pipeline_stage_id": "silver_int_std_quality",
        "delta.autoOptimize.optimizeWrite"  : "true",
        "delta.autoOptimize.autoCompact"    : "true",
        "delta.enableChangeDataFeed"        : "true",
    }
)
# ---------------------------------------------------------------------------
# Data quality expectations
# ---------------------------------------------------------------------------
@dlt.expect("quality_id_not_null",       "quality_id IS NOT NULL")
@dlt.expect("product_id_not_null",       "product_id IS NOT NULL")
@dlt.expect("batch_id_not_null",         "batch_id IS NOT NULL")
@dlt.expect("plant_code_not_null",       "plant_code IS NOT NULL")
@dlt.expect("inspection_date_not_null",  "inspection_date IS NOT NULL")
@dlt.expect("measured_value_not_null",   "measured_value IS NOT NULL")
@dlt.expect_or_drop("valid_pass_fail",   "pass_fail_flag IN ('PASS', 'FAIL', 'UNKNOWN')")
@dlt.expect("valid_spec_range",
            "lower_spec_limit IS NULL OR upper_spec_limit IS NULL OR lower_spec_limit <= upper_spec_limit")
def int_std_quality() -> DataFrame:
    """
    Full Silver transformation pipeline for int_std_quality:
      1. Read from DLT bronze staging table
      2. Standardise column names
      3. Validate required columns are present
      4. Cast data types
      5. Apply null / default handling
      6. Deduplicate by business key
      7. Derive audit / lineage columns
    """
    logger.info("Starting Silver transformation for %s", FULL_TARGET)

    # ── Step 1: Read from upstream bronze DLT table ────────────────────────
    df: DataFrame = dlt.read(f"bronze_raw_{TABLE}")
    logger.info("Loaded %s rows from bronze_raw_%s", "N/A (lazy)", TABLE)

    # ── Step 2: Standardise column names ───────────────────────────────────
    df = _standardise_column_names(df)

    # ── Step 3: Validate required columns exist ────────────────────────────
    _validate_required_columns(df, BUSINESS_KEY_COLS + ["measured_value"])

    # ── Step 4: Cast data types ─────────────────────────────────────────────
    df = _cast_data_types(df)
    logger.info("Data type casting applied.")

    # ── Step 5: Null handling & defaults ───────────────────────────────────
    df = _apply_null_handling(df)
    logger.info("Null handling and default values applied.")

    # ── Step 6: Deduplication ───────────────────────────────────────────────
    df = _deduplicate(df)
    logger.info("Deduplication complete.")

    # ── Step 7: Audit columns ──────────────────────────────────────────────
    df = _derive_audit_columns(df)
    logger.info("Audit columns derived. Silver transformation complete.")

    return df

# COMMAND ----------

# ---------------------------------------------------------------------------
# (Optional) Quarantine table — captures records that fail business-key
# nullability so they can be investigated without blocking the pipeline.
# Only materialised when quarantine_mode == "quarantine".
# ---------------------------------------------------------------------------

if QUARANTINE_MODE == "quarantine":

    @dlt.table(
        name    = f"{TABLE}_quarantine",
        comment = (
            f"Quarantine table for {TABLE}: rows that have NULL business keys "
            "or other critical quality failures."
        ),
        table_properties = {
            "quality"          : "silver_quarantine",
            "layer"            : "silver",
            "pipeline_stage_id": "silver_int_std_quality",
            "delta.autoOptimize.optimizeWrite": "true",
        }
    )
    def int_std_quality_quarantine() -> DataFrame:
        df: DataFrame = dlt.read(f"bronze_raw_{TABLE}")
        df = _standardise_column_names(df)
        df = _cast_data_types(df)
        df = _apply_null_handling(df)

        # Build composite NULL filter for all business keys
        null_conditions = reduce(
            lambda a, b: a | b,
            [F.col(c).isNull() for c in BUSINESS_KEY_COLS]
        )
        df_quarantine = (
            df
            .filter(null_conditions)
            .withColumn("_quarantine_reason",
                        F.concat_ws(", ",
                            *[F.when(F.col(c).isNull(), F.lit(f"{c} IS NULL"))
                              for c in BUSINESS_KEY_COLS]))
            .withColumn("_quarantine_ts", F.current_timestamp())
        )
        logger.info("Quarantine table populated.")
        return df_quarantine

# COMMAND ----------

logger.info(
    "DLT notebook 'silver_int_std_quality' parsed successfully. "
    "Pipeline will execute when triggered by the DLT scheduler."
)