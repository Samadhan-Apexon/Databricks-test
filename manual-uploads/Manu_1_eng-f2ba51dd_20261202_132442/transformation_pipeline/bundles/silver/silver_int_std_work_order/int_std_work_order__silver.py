# Databricks notebook source

# COMMAND ----------

import logging
import re
from datetime import datetime
from functools import reduce
from typing import List, Optional

import dlt
import pyspark.sql.functions as F
import pyspark.sql.types as T
from pyspark.sql import DataFrame
from pyspark.sql.window import Window

# COMMAND ----------

# ---------------------------------------------------------------------------
# Widget definitions – all configurable parameters are exposed as widgets
# ---------------------------------------------------------------------------
dbutils.widgets.text("catalog", "manufacturing_catalog", "Catalog")
dbutils.widgets.text("schema", "curated", "Schema")
dbutils.widgets.text("target_table", "int_std_work_order", "Target Table")
dbutils.widgets.text(
    "uc_volume_path",
    "/Volumes/manufacturing_catalog/default/landing",
    "UC Volume Path",
)
dbutils.widgets.text("batch_date", "", "Batch Date (YYYY-MM-DD, blank = today)")
dbutils.widgets.text("quarantine_bad_rows", "true", "Quarantine Bad Rows (true/false)")

# COMMAND ----------

# ---------------------------------------------------------------------------
# Logging configuration
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s – %(message)s",
)
logger = logging.getLogger("silver_int_std_work_order")

# COMMAND ----------

# ---------------------------------------------------------------------------
# Parameter resolution & validation
# ---------------------------------------------------------------------------

CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
TARGET_TABLE = dbutils.widgets.get("target_table").strip()
UC_VOLUME_PATH = dbutils.widgets.get("uc_volume_path").strip()
_batch_date_raw = dbutils.widgets.get("batch_date").strip()
QUARANTINE_BAD_ROWS = dbutils.widgets.get("quarantine_bad_rows").strip().lower() == "true"

# Resolve batch date
if _batch_date_raw:
    try:
        datetime.strptime(_batch_date_raw, "%Y-%m-%d")
        BATCH_DATE = _batch_date_raw
    except ValueError as exc:
        raise ValueError(
            f"Parameter 'batch_date' must be YYYY-MM-DD or empty; got '{_batch_date_raw}'"
        ) from exc
else:
    BATCH_DATE = datetime.utcnow().strftime("%Y-%m-%d")

# Required widget values
_required_params = {"catalog": CATALOG, "schema": SCHEMA, "target_table": TARGET_TABLE}
_missing = [k for k, v in _required_params.items() if not v]
if _missing:
    raise ValueError(f"The following required parameters are empty: {_missing}")

SOURCE_FULLY_QUALIFIED = f"{CATALOG}.{SCHEMA}.{TARGET_TABLE}"
logger.info(
    "Pipeline parameters resolved – catalog=%s schema=%s target=%s batch_date=%s quarantine=%s",
    CATALOG,
    SCHEMA,
    TARGET_TABLE,
    BATCH_DATE,
    QUARANTINE_BAD_ROWS,
)

# COMMAND ----------

# ---------------------------------------------------------------------------
# Schema & business-key definitions
# ---------------------------------------------------------------------------

# Business (natural) keys used for deduplication
BUSINESS_KEYS: List[str] = ["work_order_id"]

# Expected columns with their target data types
# (column_name, spark_type, nullable)
COLUMN_SPEC = [
    ("work_order_id",           T.StringType(),     False),
    ("work_order_number",       T.StringType(),     True),
    ("work_order_type",         T.StringType(),     True),
    ("work_order_status",       T.StringType(),     True),
    ("work_order_description",  T.StringType(),     True),
    ("item_number",             T.StringType(),     True),
    ("item_description",        T.StringType(),     True),
    ("plant_code",              T.StringType(),     True),
    ("work_center",             T.StringType(),     True),
    ("routing_number",          T.StringType(),     True),
    ("planned_quantity",        T.DoubleType(),     True),
    ("actual_quantity",         T.DoubleType(),     True),
    ("uom",                     T.StringType(),     True),
    ("planned_start_date",      T.DateType(),       True),
    ("planned_end_date",        T.DateType(),       True),
    ("actual_start_date",       T.DateType(),       True),
    ("actual_end_date",         T.DateType(),       True),
    ("planned_hours",           T.DoubleType(),     True),
    ("actual_hours",            T.DoubleType(),     True),
    ("planned_cost",            T.DoubleType(),     True),
    ("actual_cost",             T.DoubleType(),     True),
    ("currency_code",           T.StringType(),     True),
    ("priority",                T.IntegerType(),    True),
    ("created_by",              T.StringType(),     True),
    ("created_date",            T.TimestampType(),  True),
    ("last_modified_by",        T.StringType(),     True),
    ("last_modified_date",      T.TimestampType(),  True),
    ("source_system",           T.StringType(),     True),
    ("batch_date",              T.DateType(),       True),
]

EXPECTED_COLUMNS: List[str] = [c for c, _, _ in COLUMN_SPEC]

# COMMAND ----------

# ---------------------------------------------------------------------------
# Helper functions – type casting
# ---------------------------------------------------------------------------

def _safe_cast_double(col_name: str) -> F.Column:
    """Cast a column to DoubleType, coercing non-numeric strings to NULL."""
    return F.when(
        F.col(col_name).rlike(r"^-?\d+(\.\d+)?([eE][+-]?\d+)?$"),
        F.col(col_name).cast(T.DoubleType()),
    ).otherwise(F.lit(None).cast(T.DoubleType())).alias(col_name)


def _safe_cast_int(col_name: str) -> F.Column:
    """Cast a column to IntegerType, coercing non-integer strings to NULL."""
    return F.when(
        F.col(col_name).rlike(r"^-?\d+$"),
        F.col(col_name).cast(T.IntegerType()),
    ).otherwise(F.lit(None).cast(T.IntegerType())).alias(col_name)


def _safe_cast_date(col_name: str) -> F.Column:
    """
    Cast a column to DateType.  Handles ISO-8601 and common date formats.
    Returns NULL when the value cannot be parsed.
    """
    return F.coalesce(
        F.to_date(F.col(col_name), "yyyy-MM-dd"),
        F.to_date(F.col(col_name), "MM/dd/yyyy"),
        F.to_date(F.col(col_name), "dd-MM-yyyy"),
        F.to_date(F.col(col_name), "yyyyMMdd"),
    ).alias(col_name)


def _safe_cast_timestamp(col_name: str) -> F.Column:
    """Cast a column to TimestampType with multi-format support."""
    return F.coalesce(
        F.to_timestamp(F.col(col_name), "yyyy-MM-dd HH:mm:ss"),
        F.to_timestamp(F.col(col_name), "yyyy-MM-dd'T'HH:mm:ss"),
        F.to_timestamp(F.col(col_name), "yyyy-MM-dd'T'HH:mm:ss.SSS"),
        F.to_timestamp(F.col(col_name), "MM/dd/yyyy HH:mm:ss"),
        F.to_date(F.col(col_name), "yyyy-MM-dd").cast(T.TimestampType()),
    ).alias(col_name)

# COMMAND ----------

# ---------------------------------------------------------------------------
# Helper functions – cleansing
# ---------------------------------------------------------------------------

def normalise_string_columns(df: DataFrame, str_cols: List[str]) -> DataFrame:
    """
    Trim whitespace, collapse internal duplicate spaces, and upper-case
    string values.  Blank strings are converted to NULL.
    """
    for col_name in str_cols:
        if col_name in df.columns:
            df = df.withColumn(
                col_name,
                F.when(
                    F.trim(F.regexp_replace(F.col(col_name), r"\s+", " ")) == "",
                    F.lit(None).cast(T.StringType()),
                ).otherwise(
                    F.upper(F.trim(F.regexp_replace(F.col(col_name), r"\s+", " ")))
                ),
            )
    return df


def apply_type_casts(df: DataFrame) -> DataFrame:
    """
    Apply all data-type casts according to COLUMN_SPEC.
    Only casts columns that are present in the DataFrame.
    """
    double_cols = [
        "planned_quantity", "actual_quantity",
        "planned_hours", "actual_hours",
        "planned_cost", "actual_cost",
    ]
    int_cols = ["priority"]
    date_cols = [
        "planned_start_date", "planned_end_date",
        "actual_start_date", "actual_end_date",
        "batch_date",
    ]
    ts_cols = ["created_date", "last_modified_date"]

    for col_name in double_cols:
        if col_name in df.columns:
            df = df.withColumn(col_name, _safe_cast_double(col_name))

    for col_name in int_cols:
        if col_name in df.columns:
            df = df.withColumn(col_name, _safe_cast_int(col_name))

    for col_name in date_cols:
        if col_name in df.columns:
            df = df.withColumn(col_name, _safe_cast_date(col_name))

    for col_name in ts_cols:
        if col_name in df.columns:
            df = df.withColumn(col_name, _safe_cast_timestamp(col_name))

    return df


def enforce_null_handling(df: DataFrame) -> DataFrame:
    """
    Apply explicit NULL defaults for columns with known business rules:
    - planned/actual quantities/hours/costs default to 0.0 when NULL
    - currency_code defaults to 'USD' when NULL
    - work_order_status defaults to 'UNKNOWN' when NULL
    """
    df = df.withColumn(
        "planned_quantity",
        F.coalesce(F.col("planned_quantity"), F.lit(0.0)),
    )
    df = df.withColumn(
        "actual_quantity",
        F.coalesce(F.col("actual_quantity"), F.lit(0.0)),
    )
    df = df.withColumn(
        "planned_hours",
        F.coalesce(F.col("planned_hours"), F.lit(0.0)),
    )
    df = df.withColumn(
        "actual_hours",
        F.coalesce(F.col("actual_hours"), F.lit(0.0)),
    )
    df = df.withColumn(
        "planned_cost",
        F.coalesce(F.col("planned_cost"), F.lit(0.0)),
    )
    df = df.withColumn(
        "actual_cost",
        F.coalesce(F.col("actual_cost"), F.lit(0.0)),
    )
    df = df.withColumn(
        "currency_code",
        F.coalesce(F.col("currency_code"), F.lit("USD")),
    )
    df = df.withColumn(
        "work_order_status",
        F.coalesce(F.col("work_order_status"), F.lit("UNKNOWN")),
    )
    return df

# COMMAND ----------

# ---------------------------------------------------------------------------
# Helper functions – deduplication
# ---------------------------------------------------------------------------

def deduplicate_on_business_keys(
    df: DataFrame,
    keys: List[str],
    tiebreak_col: str = "last_modified_date",
) -> DataFrame:
    """
    Keep the most-recently-modified record per set of business keys.
    When the tiebreak column is NULL, the row is ranked last.
    """
    missing_keys = [k for k in keys if k not in df.columns]
    if missing_keys:
        raise ValueError(
            f"Business key columns not found in DataFrame: {missing_keys}"
        )

    tiebreak_expr = (
        F.col(tiebreak_col)
        if tiebreak_col in df.columns
        else F.lit(None).cast(T.TimestampType())
    )

    window = Window.partitionBy(*keys).orderBy(
        F.when(tiebreak_expr.isNull(), F.lit(0)).otherwise(F.lit(1)).desc(),
        tiebreak_expr.desc(),
    )
    df = (
        df.withColumn("_dedup_rank", F.row_number().over(window))
        .filter(F.col("_dedup_rank") == 1)
        .drop("_dedup_rank")
    )
    logger.info("Deduplication applied on keys: %s", keys)
    return df

# COMMAND ----------

# ---------------------------------------------------------------------------
# Helper functions – schema alignment
# ---------------------------------------------------------------------------

def align_schema(df: DataFrame, column_spec: list) -> DataFrame:
    """
    Reorder columns to match COLUMN_SPEC, adding missing columns as NULL
    and dropping any extra columns not in the spec.
    """
    result_cols = []
    for col_name, dtype, nullable in column_spec:
        if col_name in df.columns:
            result_cols.append(F.col(col_name).cast(dtype).alias(col_name))
        else:
            logger.warning("Column '%s' missing from source – defaulting to NULL.", col_name)
            result_cols.append(F.lit(None).cast(dtype).alias(col_name))
    return df.select(*result_cols)


def validate_required_columns(df: DataFrame, required: List[str]) -> None:
    """Raise ValueError if any required columns are absent from df."""
    missing = [c for c in required if c not in df.columns]
    if missing:
        raise ValueError(
            f"Required columns missing from source DataFrame: {missing}"
        )

# COMMAND ----------

# ---------------------------------------------------------------------------
# DLT source table definition  (Bronze → intermediate read)
# ---------------------------------------------------------------------------

@dlt.table(
    name="bronze_int_std_work_order_raw",
    comment="Raw CSV ingestion of int_std_work_order from UC Volume – Bronze landing.",
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.managed": "true",
    },
)
def bronze_int_std_work_order_raw():
    """
    Read the source CSV file from the Unity Catalog Volume.
    All columns are ingested as strings to preserve raw fidelity.
    """
    source_path = f"{UC_VOLUME_PATH}/curated/int_std_work_order.csv"
    logger.info("Reading Bronze source CSV from: %s", source_path)

    df = (
        spark.read.format("csv")
        .option("header", "true")
        .option("inferSchema", "false")   # keep everything as string
        .option("multiLine", "true")
        .option("escape", '"')
        .option("nullValue", "")
        .option("nanValue", "NaN")
        .option("mode", "PERMISSIVE")
        .load(source_path)
        .withColumn("_source_file_path", F.col("_metadata.file_path"))
        .withColumn("_ingestion_timestamp", F.current_timestamp())
    )

    logger.info("Bronze raw schema: %s", df.schema.simpleString())
    return df

# COMMAND ----------

# ---------------------------------------------------------------------------
# DLT Silver table definition
# ---------------------------------------------------------------------------

@dlt.table(
    name="int_std_work_order",
    comment=(
        "Silver curated table for standard work orders. "
        "Cleansed, deduplicated, type-cast, and null-handled from Bronze."
    ),
    table_properties={
        "quality": "silver",
        "delta.enableChangeDataFeed": "true",
        "pipelines.autoOptimize.managed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    },
)
@dlt.expect("work_order_id_not_null", "work_order_id IS NOT NULL")
@dlt.expect("work_order_number_not_null", "work_order_number IS NOT NULL")
@dlt.expect_or_drop("planned_quantity_non_negative", "planned_quantity >= 0")
@dlt.expect_or_drop("actual_quantity_non_negative", "actual_quantity >= 0")
@dlt.expect_or_drop("planned_hours_non_negative", "planned_hours >= 0")
@dlt.expect_or_drop("actual_hours_non_negative", "actual_hours >= 0")
@dlt.expect_or_drop("planned_cost_non_negative", "planned_cost >= 0")
@dlt.expect_or_drop("actual_cost_non_negative", "actual_cost >= 0")
@dlt.expect("valid_planned_dates", "planned_end_date >= planned_start_date OR planned_start_date IS NULL OR planned_end_date IS NULL")
@dlt.expect("valid_actual_dates", "actual_end_date >= actual_start_date OR actual_start_date IS NULL OR actual_end_date IS NULL")
def int_std_work_order():
    """
    Silver transformation pipeline for int_std_work_order.

    Steps
    -----
    1. Read from Bronze DLT table.
    2. Validate required columns are present.
    3. Normalise string columns (trim, collapse spaces, upper-case).
    4. Apply type casts for dates, timestamps, numerics.
    5. Enforce null-handling business rules.
    6. Inject pipeline metadata columns.
    7. Deduplicate on business keys.
    8. Align final schema to COLUMN_SPEC.
    """

    # ------------------------------------------------------------------
    # Step 1 – Read Bronze
    # ------------------------------------------------------------------
    logger.info("Step 1: Reading Bronze DLT table 'bronze_int_std_work_order_raw'.")
    df: DataFrame = dlt.read("bronze_int_std_work_order_raw")

    # ------------------------------------------------------------------
    # Step 2 – Column validation
    # ------------------------------------------------------------------
    logger.info("Step 2: Validating required columns.")
    # Drop internal metadata cols before validation so they don't interfere
    data_cols = [c for c in df.columns if not c.startswith("_")]
    logger.info("Source columns detected: %s", data_cols)

    # work_order_id is the only hard-required column; others may be absent
    # and will be defaulted to NULL in schema alignment
    _hard_required = ["work_order_id"]
    missing_hard = [c for c in _hard_required if c not in data_cols]
    if missing_hard:
        raise ValueError(
            f"[silver_int_std_work_order] Hard-required columns missing from "
            f"Bronze source: {missing_hard}. Pipeline cannot proceed."
        )

    # ------------------------------------------------------------------
    # Step 3 – String normalisation
    # ------------------------------------------------------------------
    logger.info("Step 3: Normalising string columns.")
    string_cols = [
        col_name
        for col_name, dtype, _ in COLUMN_SPEC
        if isinstance(dtype, T.StringType) and col_name in df.columns
    ]
    df = normalise_string_columns(df, string_cols)

    # ------------------------------------------------------------------
    # Step 4 – Type casting
    # ------------------------------------------------------------------
    logger.info("Step 4: Applying type casts.")
    df = apply_type_casts(df)

    # ------------------------------------------------------------------
    # Step 5 – Null handling
    # ------------------------------------------------------------------
    logger.info("Step 5: Enforcing null-handling business rules.")
    df = enforce_null_handling(df)

    # ------------------------------------------------------------------
    # Step 6 – Pipeline metadata injection
    # ------------------------------------------------------------------
    logger.info("Step 6: Injecting pipeline metadata columns.")
    df = (
        df.withColumn(
            "batch_date",
            F.coalesce(
                F.col("batch_date") if "batch_date" in df.columns else F.lit(None).cast(T.DateType()),
                F.to_date(F.lit(BATCH_DATE), "yyyy-MM-dd"),
            ),
        )
        .withColumn(
            "source_system",
            F.coalesce(
                F.col("source_system") if "source_system" in df.columns else F.lit(None).cast(T.StringType()),
                F.lit("INT_STD_WORK_ORDER_CSV"),
            ),
        )
        # Carry forward source file path for lineage (from Bronze _metadata)
        .withColumn(
            "_silver_load_timestamp",
            F.current_timestamp(),
        )
        .withColumn(
            "_silver_batch_date",
            F.to_date(F.lit(BATCH_DATE), "yyyy-MM-dd"),
        )
    )

    # ------------------------------------------------------------------
    # Step 7 – Deduplication on business keys
    # ------------------------------------------------------------------
    logger.info("Step 7: Deduplicating on business keys: %s.", BUSINESS_KEYS)
    df = deduplicate_on_business_keys(df, BUSINESS_KEYS, tiebreak_col="last_modified_date")

    # ------------------------------------------------------------------
    # Step 8 – Schema alignment (project to canonical Silver schema)
    # ------------------------------------------------------------------
    logger.info("Step 8: Aligning final schema to COLUMN_SPEC.")
    df = align_schema(df, COLUMN_SPEC)

    logger.info(
        "Silver transformation complete. Final schema: %s",
        df.schema.simpleString(),
    )
    return df