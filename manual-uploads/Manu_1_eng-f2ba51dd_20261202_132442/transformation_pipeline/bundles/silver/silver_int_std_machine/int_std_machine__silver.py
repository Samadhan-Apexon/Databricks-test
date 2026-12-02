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
# Logging setup
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s"
)
logger = logging.getLogger("silver_int_std_machine")

# COMMAND ----------

# ---------------------------------------------------------------------------
# Widget / parameter definitions
# ---------------------------------------------------------------------------
dbutils.widgets.text("catalog",         "manufacturing_catalog", "Unity Catalog")
dbutils.widgets.text("schema",          "curated",               "Target Schema")
dbutils.widgets.text("target_table",    "int_std_machine",       "Target Table Name")
dbutils.widgets.text("source_volume",   "/Volumes/manufacturing_catalog/default/landing", "Source Volume Path")
dbutils.widgets.text("source_file",     "curated.int_std_machine.csv",                   "Source CSV File Name")
dbutils.widgets.text("batch_date",      "",                      "Optional batch date override (YYYY-MM-DD)")

CATALOG       = dbutils.widgets.get("catalog")
SCHEMA        = dbutils.widgets.get("schema")
TARGET_TABLE  = dbutils.widgets.get("target_table")
SOURCE_VOLUME = dbutils.widgets.get("source_volume")
SOURCE_FILE   = dbutils.widgets.get("source_file")
BATCH_DATE    = dbutils.widgets.get("batch_date")

logger.info("Parameters resolved — catalog=%s schema=%s table=%s volume=%s file=%s",
            CATALOG, SCHEMA, TARGET_TABLE, SOURCE_VOLUME, SOURCE_FILE)

# COMMAND ----------

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
FULLY_QUALIFIED_TARGET = f"{CATALOG}.{SCHEMA}.{TARGET_TABLE}"
SOURCE_FILE_PATH       = f"{SOURCE_VOLUME}/{SOURCE_FILE}"

# Business-key columns used for deduplication
BUSINESS_KEY_COLS = ["machine_id"]

# Columns that must be present in the source for the pipeline to proceed
REQUIRED_COLUMNS = ["machine_id"]

# Expected schema after type casting — extend as the actual CSV evolves
EXPECTED_DTYPES: dict[str, str] = {
    "machine_id":          "string",
    "machine_code":        "string",
    "machine_name":        "string",
    "machine_type":        "string",
    "machine_category":    "string",
    "manufacturer":        "string",
    "model_number":        "string",
    "serial_number":       "string",
    "installation_date":   "date",
    "decommission_date":   "date",
    "capacity_value":      "double",
    "capacity_unit":       "string",
    "location_id":         "string",
    "department_id":       "string",
    "cost_center":         "string",
    "status":              "string",
    "is_active":           "boolean",
    "created_at":          "timestamp",
    "updated_at":          "timestamp",
    "source_system":       "string",
}

# COMMAND ----------

# ---------------------------------------------------------------------------
# Helper: safe column name normalisation (lowercase, strip whitespace)
# ---------------------------------------------------------------------------
def _normalise_column_names(df: DataFrame) -> DataFrame:
    """Return *df* with all column names lowercased and spaces replaced by '_'."""
    rename_map = {c: re.sub(r"\s+", "_", c.strip().lower()) for c in df.columns}
    for old_name, new_name in rename_map.items():
        if old_name != new_name:
            df = df.withColumnRenamed(old_name, new_name)
            logger.info("Renamed column '%s' → '%s'", old_name, new_name)
    return df


# COMMAND ----------

# ---------------------------------------------------------------------------
# Helper: validate that required columns are present after normalisation
# ---------------------------------------------------------------------------
def _validate_required_columns(df: DataFrame, required: list[str]) -> None:
    """Raise ValueError if any *required* column is absent from *df*."""
    present  = set(df.columns)
    missing  = [c for c in required if c not in present]
    if missing:
        msg = f"Source data is missing required column(s): {missing}"
        logger.error(msg)
        raise ValueError(msg)
    logger.info("All required columns present: %s", required)


# COMMAND ----------

# ---------------------------------------------------------------------------
# Helper: apply data-type casting based on EXPECTED_DTYPES mapping
# ---------------------------------------------------------------------------
def _cast_columns(df: DataFrame, dtype_map: dict[str, str]) -> DataFrame:
    """
    Cast columns that exist in *df* according to *dtype_map*.
    Unknown columns are left untouched; missing columns in *dtype_map* are
    left as-is.
    """
    type_dispatch = {
        "string":    StringType(),
        "integer":   IntegerType(),
        "long":      LongType(),
        "double":    DoubleType(),
        "boolean":   BooleanType(),
        "date":      DateType(),
        "timestamp": TimestampType(),
    }
    for col_name, dtype_str in dtype_map.items():
        if col_name not in df.columns:
            continue
        spark_type = type_dispatch.get(dtype_str)
        if spark_type is None:
            logger.warning("Unknown dtype '%s' for column '%s' — skipping cast.", dtype_str, col_name)
            continue
        df = df.withColumn(col_name, F.col(col_name).cast(spark_type))
    return df


# COMMAND ----------

# ---------------------------------------------------------------------------
# Helper: null / empty-string standardisation
# ---------------------------------------------------------------------------
def _handle_nulls(df: DataFrame) -> DataFrame:
    """
    1. Replace empty strings / 'NULL' / 'null' / 'N/A' literals with NULL.
    2. Trim leading/trailing whitespace from all StringType columns.
    """
    string_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, StringType)]

    for col_name in string_cols:
        df = df.withColumn(
            col_name,
            F.when(
                F.trim(F.col(col_name)).isin("", "NULL", "null", "N/A", "n/a", "NA", "na", "None"),
                F.lit(None).cast(StringType())
            ).otherwise(F.trim(F.col(col_name)))
        )
    return df


# COMMAND ----------

# ---------------------------------------------------------------------------
# Helper: deduplication — keep the most-recently updated record per business key
# ---------------------------------------------------------------------------
def _deduplicate(df: DataFrame, bk_cols: list[str], tiebreak_col: str = "updated_at") -> DataFrame:
    """
    De-duplicate *df* on *bk_cols*.  When *tiebreak_col* exists, the row with
    the latest value is kept; otherwise the first row in natural order wins.
    """
    if tiebreak_col in df.columns:
        logger.info("Deduplicating on %s ordered by %s DESC", bk_cols, tiebreak_col)
        from pyspark.sql.window import Window
        w = Window.partitionBy(*bk_cols).orderBy(F.col(tiebreak_col).desc_nulls_last())
        df = (
            df.withColumn("_row_num", F.row_number().over(w))
              .filter(F.col("_row_num") == 1)
              .drop("_row_num")
        )
    else:
        logger.info("Deduplicating on %s — no tiebreak column '%s' found, using dropDuplicates", bk_cols, tiebreak_col)
        df = df.dropDuplicates(bk_cols)
    return df


# COMMAND ----------

# ---------------------------------------------------------------------------
# Helper: add pipeline audit columns
# ---------------------------------------------------------------------------
def _add_audit_columns(df: DataFrame, batch_date_str: str) -> DataFrame:
    """Attach standard lineage / audit columns."""
    effective_ts = (
        F.to_timestamp(F.lit(batch_date_str), "yyyy-MM-dd")
        if batch_date_str
        else F.current_timestamp()
    )
    df = (
        df.withColumn("_dlt_load_timestamp",  F.current_timestamp())
          .withColumn("_dlt_batch_date",       effective_ts.cast(DateType()))
          .withColumn("_dlt_source_file",      F.lit(SOURCE_FILE_PATH))
          .withColumn("_dlt_pipeline_layer",   F.lit("SILVER"))
    )
    return df


# COMMAND ----------

# ---------------------------------------------------------------------------
# Helper: standardise the 'status' column to a controlled vocabulary
# ---------------------------------------------------------------------------
def _standardise_status(df: DataFrame) -> DataFrame:
    """Map free-text status values to canonical labels (ACTIVE / INACTIVE / DECOMMISSIONED / UNKNOWN)."""
    if "status" not in df.columns:
        return df
    df = df.withColumn(
        "status",
        F.when(F.upper(F.col("status")).isin("ACTIVE", "A", "1", "YES", "Y"), F.lit("ACTIVE"))
         .when(F.upper(F.col("status")).isin("INACTIVE", "I", "0", "NO", "N"), F.lit("INACTIVE"))
         .when(F.upper(F.col("status")).isin("DECOMMISSIONED", "DECOMM", "D"), F.lit("DECOMMISSIONED"))
         .otherwise(F.lit("UNKNOWN"))
    )
    return df


# COMMAND ----------

# ---------------------------------------------------------------------------
# Helper: derive / reconcile the boolean 'is_active' flag
# ---------------------------------------------------------------------------
def _derive_is_active(df: DataFrame) -> DataFrame:
    """
    Ensure is_active is consistent with status when both columns exist.
    If is_active is NULL, infer from status.
    """
    if "is_active" not in df.columns:
        if "status" in df.columns:
            df = df.withColumn(
                "is_active",
                F.when(F.col("status") == "ACTIVE", F.lit(True))
                 .when(F.col("status").isin("INACTIVE", "DECOMMISSIONED"), F.lit(False))
                 .otherwise(F.lit(None).cast(BooleanType()))
            )
        return df

    df = df.withColumn(
        "is_active",
        F.when(F.col("is_active").isNotNull(), F.col("is_active"))
         .when(F.col("status") == "ACTIVE", F.lit(True))
         .when(F.col("status").isin("INACTIVE", "DECOMMISSIONED"), F.lit(False))
         .otherwise(F.lit(None).cast(BooleanType()))
    )
    return df


# COMMAND ----------

# ---------------------------------------------------------------------------
# Core transformation function — called by the DLT decorator below
# ---------------------------------------------------------------------------
def transform_int_std_machine(raw_df: DataFrame) -> DataFrame:
    """
    Full Silver transformation pipeline for int_std_machine.

    Steps
    -----
    1. Normalise column names.
    2. Validate required columns.
    3. Cast data types.
    4. Handle nulls / empty strings.
    5. Standardise controlled-vocabulary columns.
    6. Derive / reconcile derived columns.
    7. Deduplicate on business keys.
    8. Add audit / lineage columns.
    """
    logger.info("Starting Silver transformation for %s — input row count: %s",
                FULLY_QUALIFIED_TARGET, raw_df.count())

    # ── Step 1: Normalise column names ──────────────────────────────────────
    df = _normalise_column_names(raw_df)

    # ── Step 2: Validate required columns ───────────────────────────────────
    _validate_required_columns(df, REQUIRED_COLUMNS)

    # ── Step 3: Cast data types ──────────────────────────────────────────────
    df = _cast_columns(df, EXPECTED_DTYPES)

    # ── Step 4: Null / empty-string handling ────────────────────────────────
    df = _handle_nulls(df)

    # ── Step 5: Standardise controlled vocabulary (status) ──────────────────
    df = _standardise_status(df)

    # ── Step 6: Derive / reconcile is_active ────────────────────────────────
    df = _derive_is_active(df)

    # ── Step 7: Deduplicate on business keys ────────────────────────────────
    df = _deduplicate(df, BUSINESS_KEY_COLS, tiebreak_col="updated_at")

    # ── Step 8: Audit columns ───────────────────────────────────────────────
    df = _add_audit_columns(df, BATCH_DATE)

    logger.info("Silver transformation complete — output row count: %s", df.count())
    return df


# COMMAND ----------

# ---------------------------------------------------------------------------
# DLT source: read raw CSV from Unity Catalog volume
# ---------------------------------------------------------------------------
@dlt.table(
    name="bronze_int_std_machine_raw",
    comment="Raw CSV ingestion from Unity Catalog volume — int_std_machine",
    table_properties={
        "quality":                      "bronze",
        "pipelines.autoOptimize.zorderCols": "",
        "delta.enableChangeDataFeed":   "true",
    }
)
def bronze_int_std_machine_raw():
    """
    Autoloader / CSV reader for the source file sitting in the UC volume.
    _metadata.file_path is surfaced for lineage (input_file_name() NOT used).
    """
    logger.info("Reading source CSV from: %s", SOURCE_FILE_PATH)

    df = (
        spark.read
             .format("csv")
             .option("header",          "true")
             .option("inferSchema",     "false")   # all strings — cast explicitly downstream
             .option("multiLine",       "true")
             .option("escape",          '"')
             .option("nullValue",       "")
             .option("emptyValue",      "")
             .option("ignoreLeadingWhiteSpace",  "true")
             .option("ignoreTrailingWhiteSpace", "true")
             .load(SOURCE_FILE_PATH)
    )

    # Attach source-file metadata without input_file_name()
    df = df.withColumn("_source_file_path", F.lit(SOURCE_FILE_PATH))

    return df


# COMMAND ----------

# ---------------------------------------------------------------------------
# DLT target: Silver table with DQ expectations
# ---------------------------------------------------------------------------
@dlt.table(
    name=TARGET_TABLE,
    comment="Silver cleansed and deduplicated machine master data — int_std_machine",
    table_properties={
        "quality":                      "silver",
        "delta.enableChangeDataFeed":   "true",
        "pipelines.autoOptimize.zorderCols": "machine_id",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact":   "true",
    }
)
# ── Data quality expectations ────────────────────────────────────────────────
@dlt.expect("machine_id is not null",        "machine_id IS NOT NULL")
@dlt.expect("machine_id is not empty",       "machine_id != ''")
@dlt.expect_or_drop("machine_id non-blank",  "TRIM(machine_id) != ''")
@dlt.expect("valid status",                  "status IN ('ACTIVE','INACTIVE','DECOMMISSIONED','UNKNOWN') OR status IS NULL")
@dlt.expect("is_active is boolean-compatible", "is_active IN (true, false) OR is_active IS NULL")
@dlt.expect("installation_date not in future",
            "installation_date IS NULL OR installation_date <= current_date()")
@dlt.expect("decommission_after_installation",
            "decommission_date IS NULL OR installation_date IS NULL OR decommission_date >= installation_date")
@dlt.expect("capacity_value non-negative",
            "capacity_value IS NULL OR capacity_value >= 0")
def silver_int_std_machine():
    """
    Silver DLT table: applies full cleanse/deduplicate transformation
    over the bronze raw layer.
    """
    raw_df = dlt.read("bronze_int_std_machine_raw")
    return transform_int_std_machine(raw_df)