# Databricks notebook source

# COMMAND ----------

import dlt
import logging
from datetime import datetime
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql import DataFrame

# COMMAND ----------

# ---------------------------------------------------------------------------
# Widget Definitions – configurable at pipeline / job runtime
# ---------------------------------------------------------------------------
try:
    dbutils.widgets.text("catalog", "manufacturing_catalog", "Target Catalog")
    dbutils.widgets.text("target_schema", "curated", "Target Schema")
    dbutils.widgets.text("target_table", "int_std_production", "Target Table")
    dbutils.widgets.text("source_volume_path", "/Volumes/manufacturing_catalog/default/landing", "Source Volume Path")
    dbutils.widgets.text("source_file", "curated.int_std_production.csv", "Source CSV File Name")
    dbutils.widgets.text("pipeline_id", "silver_int_std_production", "Pipeline / Stage ID")
except Exception:
    # Widgets are unavailable outside interactive sessions; fall back to defaults
    pass

# COMMAND ----------

# ---------------------------------------------------------------------------
# Logging setup
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger("silver_int_std_production")

# COMMAND ----------

# ---------------------------------------------------------------------------
# Helper: resolve widget values with explicit defaults
# ---------------------------------------------------------------------------
def get_widget(name: str, default: str) -> str:
    try:
        value = dbutils.widgets.get(name).strip()
        return value if value else default
    except Exception:
        return default


CATALOG = get_widget("catalog", "manufacturing_catalog")
TARGET_SCHEMA = get_widget("target_schema", "curated")
TARGET_TABLE = get_widget("target_table", "int_std_production")
SOURCE_VOLUME_PATH = get_widget("source_volume_path", "/Volumes/manufacturing_catalog/default/landing")
SOURCE_FILE = get_widget("source_file", "curated.int_std_production.csv")
PIPELINE_ID = get_widget("pipeline_id", "silver_int_std_production")

FULLY_QUALIFIED_TARGET = f"{CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"
SOURCE_FILE_PATH = f"{SOURCE_VOLUME_PATH}/{SOURCE_FILE}"

logger.info("Pipeline ID       : %s", PIPELINE_ID)
logger.info("Target table      : %s", FULLY_QUALIFIED_TARGET)
logger.info("Source file path  : %s", SOURCE_FILE_PATH)

# COMMAND ----------

# ---------------------------------------------------------------------------
# Schema definition for the raw CSV source
# ---------------------------------------------------------------------------
RAW_SCHEMA = T.StructType([
    T.StructField("production_id",          T.StringType(),    True),
    T.StructField("product_code",           T.StringType(),    True),
    T.StructField("product_name",           T.StringType(),    True),
    T.StructField("production_line",        T.StringType(),    True),
    T.StructField("plant_code",             T.StringType(),    True),
    T.StructField("standard_quantity",      T.StringType(),    True),  # cast to Decimal
    T.StructField("actual_quantity",        T.StringType(),    True),  # cast to Decimal
    T.StructField("unit_of_measure",        T.StringType(),    True),
    T.StructField("production_date",        T.StringType(),    True),  # cast to Date
    T.StructField("shift",                  T.StringType(),    True),
    T.StructField("status",                 T.StringType(),    True),
    T.StructField("created_by",             T.StringType(),    True),
    T.StructField("created_timestamp",      T.StringType(),    True),  # cast to Timestamp
    T.StructField("updated_by",             T.StringType(),    True),
    T.StructField("updated_timestamp",      T.StringType(),    True),  # cast to Timestamp
    T.StructField("batch_number",           T.StringType(),    True),
    T.StructField("work_order_id",          T.StringType(),    True),
    T.StructField("machine_id",             T.StringType(),    True),
    T.StructField("downtime_minutes",       T.StringType(),    True),  # cast to Integer
    T.StructField("quality_check_passed",   T.StringType(),    True),  # cast to Boolean
    T.StructField("rejection_quantity",     T.StringType(),    True),  # cast to Decimal
    T.StructField("scrap_quantity",         T.StringType(),    True),  # cast to Decimal
    T.StructField("efficiency_pct",         T.StringType(),    True),  # cast to Decimal
    T.StructField("remarks",                T.StringType(),    True),
])

# Business key columns that uniquely identify a production record
BUSINESS_KEY_COLS = [
    "production_id",
    "work_order_id",
    "production_date",
    "production_line",
    "plant_code",
]

# Columns that must never be NULL after cleansing
NOT_NULL_COLS = [
    "production_id",
    "product_code",
    "production_line",
    "plant_code",
    "production_date",
    "standard_quantity",
    "actual_quantity",
    "unit_of_measure",
]

# COMMAND ----------

# ---------------------------------------------------------------------------
# Helper functions
# ---------------------------------------------------------------------------

def validate_required_columns(df: DataFrame, required_cols: list) -> None:
    """Raise ValueError if any required column is absent from the DataFrame."""
    missing = [c for c in required_cols if c not in df.columns]
    if missing:
        raise ValueError(
            f"[silver_int_std_production] Missing required columns: {missing}. "
            f"Available columns: {df.columns}"
        )
    logger.info("Column validation passed. All required columns present.")


def cast_data_types(df: DataFrame) -> DataFrame:
    """
    Cast raw string columns to their correct data types.
    Invalid values that cannot be cast are coerced to NULL by Spark's safe
    CAST behaviour, which is then handled by null-filling / DQ rules.
    """
    df = (
        df
        .withColumn("standard_quantity",
                    F.col("standard_quantity").cast(T.DecimalType(18, 4)))
        .withColumn("actual_quantity",
                    F.col("actual_quantity").cast(T.DecimalType(18, 4)))
        .withColumn("rejection_quantity",
                    F.col("rejection_quantity").cast(T.DecimalType(18, 4)))
        .withColumn("scrap_quantity",
                    F.col("scrap_quantity").cast(T.DecimalType(18, 4)))
        .withColumn("efficiency_pct",
                    F.col("efficiency_pct").cast(T.DecimalType(7, 4)))
        .withColumn("downtime_minutes",
                    F.col("downtime_minutes").cast(T.IntegerType()))
        .withColumn("production_date",
                    F.to_date(F.col("production_date"), "yyyy-MM-dd"))
        .withColumn("created_timestamp",
                    F.to_timestamp(F.col("created_timestamp")))
        .withColumn("updated_timestamp",
                    F.to_timestamp(F.col("updated_timestamp")))
        .withColumn("quality_check_passed",
                    F.when(
                        F.upper(F.trim(F.col("quality_check_passed"))).isin("TRUE", "1", "YES", "Y"),
                        F.lit(True)
                    ).when(
                        F.upper(F.trim(F.col("quality_check_passed"))).isin("FALSE", "0", "NO", "N"),
                        F.lit(False)
                    ).otherwise(F.lit(None).cast(T.BooleanType())))
    )
    logger.info("Data-type casting complete.")
    return df


def cleanse_strings(df: DataFrame) -> DataFrame:
    """
    Trim whitespace and normalise empty strings to NULL for all StringType
    columns.  Upper-case status codes for consistency.
    """
    string_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, T.StringType)]
    for col_name in string_cols:
        df = df.withColumn(
            col_name,
            F.when(
                F.trim(F.col(col_name)) == "", F.lit(None).cast(T.StringType())
            ).otherwise(F.trim(F.col(col_name)))
        )

    # Normalise categorical / code columns to UPPER CASE
    for col_name in ("status", "unit_of_measure", "shift"):
        if col_name in df.columns:
            df = df.withColumn(
                col_name,
                F.upper(F.col(col_name))
            )

    logger.info("String cleansing complete.")
    return df


def handle_nulls(df: DataFrame) -> DataFrame:
    """
    Apply explicit NULL-handling rules for each domain column:
      - Numeric quantity/metric columns default to 0 when NULL
      - downtime_minutes defaults to 0
      - quality_check_passed defaults to False
      - efficiency_pct is capped to [0, 100]
    """
    df = (
        df
        .withColumn("rejection_quantity",
                    F.coalesce(F.col("rejection_quantity"), F.lit(0).cast(T.DecimalType(18, 4))))
        .withColumn("scrap_quantity",
                    F.coalesce(F.col("scrap_quantity"), F.lit(0).cast(T.DecimalType(18, 4))))
        .withColumn("downtime_minutes",
                    F.coalesce(F.col("downtime_minutes"), F.lit(0)))
        .withColumn("quality_check_passed",
                    F.coalesce(F.col("quality_check_passed"), F.lit(False)))
        .withColumn("efficiency_pct",
                    F.when(F.col("efficiency_pct").isNull(),
                           F.lit(None).cast(T.DecimalType(7, 4)))
                    .when(F.col("efficiency_pct") < 0,
                          F.lit(0).cast(T.DecimalType(7, 4)))
                    .when(F.col("efficiency_pct") > 100,
                          F.lit(100).cast(T.DecimalType(7, 4)))
                    .otherwise(F.col("efficiency_pct")))
        .withColumn("remarks",
                    F.coalesce(F.col("remarks"), F.lit("N/A")))
    )
    logger.info("NULL handling complete.")
    return df


def apply_business_keys(df: DataFrame) -> DataFrame:
    """
    Add a surrogate / composite business key column for downstream joins and
    deduplication traceability.
    """
    df = df.withColumn(
        "bk_production",
        F.concat_ws(
            "||",
            F.coalesce(F.col("production_id"),   F.lit("__NULL__")),
            F.coalesce(F.col("work_order_id"),    F.lit("__NULL__")),
            F.coalesce(F.col("production_date").cast(T.StringType()), F.lit("__NULL__")),
            F.coalesce(F.col("production_line"),  F.lit("__NULL__")),
            F.coalesce(F.col("plant_code"),       F.lit("__NULL__")),
        )
    )
    logger.info("Business key 'bk_production' applied.")
    return df


def deduplicate(df: DataFrame, bk_cols: list) -> DataFrame:
    """
    Deduplicate by business key columns, keeping the record with the latest
    updated_timestamp.  Where updated_timestamp is NULL, created_timestamp is
    used as a fallback.
    """
    from pyspark.sql.window import Window

    dedup_window = (
        Window
        .partitionBy(*bk_cols)
        .orderBy(
            F.coalesce(F.col("updated_timestamp"), F.col("created_timestamp")).desc(),
            F.col("_source_file_path").desc()
        )
    )

    df = (
        df
        .withColumn("_row_num", F.row_number().over(dedup_window))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
    )
    logger.info("Deduplication complete on keys: %s", bk_cols)
    return df


def add_audit_columns(df: DataFrame) -> DataFrame:
    """Append Silver-layer audit / lineage columns."""
    df = (
        df
        .withColumn("_silver_pipeline_id",   F.lit(PIPELINE_ID))
        .withColumn("_silver_load_timestamp", F.current_timestamp())
        .withColumn("_record_hash",
                    F.sha2(
                        F.concat_ws(
                            "||",
                            F.coalesce(F.col("production_id"),    F.lit("")),
                            F.coalesce(F.col("product_code"),     F.lit("")),
                            F.coalesce(F.col("work_order_id"),    F.lit("")),
                            F.coalesce(F.col("production_date").cast(T.StringType()), F.lit("")),
                            F.coalesce(F.col("actual_quantity").cast(T.StringType()), F.lit("")),
                            F.coalesce(F.col("standard_quantity").cast(T.StringType()), F.lit("")),
                        ),
                        256
                    ))
    )
    logger.info("Audit columns added.")
    return df

# COMMAND ----------

# ---------------------------------------------------------------------------
# DLT Table Definition
# ---------------------------------------------------------------------------

@dlt.table(
    name=TARGET_TABLE,
    comment=(
        "Silver layer: cleansed, deduplicated and type-cast production standards. "
        f"Source: {SOURCE_FILE_PATH}. Pipeline: {PIPELINE_ID}."
    ),
    table_properties={
        "quality":                       "silver",
        "pipeline_id":                   PIPELINE_ID,
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact":   "true",
    },
)
# ---------------------------------------------------------------------------
# Data Quality Expectations
# ---------------------------------------------------------------------------
@dlt.expect("production_id_not_null",    "production_id IS NOT NULL")
@dlt.expect("product_code_not_null",     "product_code IS NOT NULL")
@dlt.expect("production_line_not_null",  "production_line IS NOT NULL")
@dlt.expect("plant_code_not_null",       "plant_code IS NOT NULL")
@dlt.expect("unit_of_measure_not_null",  "unit_of_measure IS NOT NULL")
@dlt.expect_or_drop("production_date_not_null",    "production_date IS NOT NULL")
@dlt.expect_or_drop("standard_quantity_not_null",  "standard_quantity IS NOT NULL")
@dlt.expect_or_drop("actual_quantity_not_null",    "actual_quantity IS NOT NULL")
@dlt.expect("standard_quantity_positive",  "standard_quantity >= 0")
@dlt.expect("actual_quantity_positive",    "actual_quantity >= 0")
@dlt.expect("rejection_quantity_non_neg",  "rejection_quantity >= 0")
@dlt.expect("scrap_quantity_non_neg",      "scrap_quantity >= 0")
@dlt.expect("efficiency_pct_range",        "efficiency_pct IS NULL OR (efficiency_pct >= 0 AND efficiency_pct <= 100)")
@dlt.expect("bk_production_not_null",      "bk_production IS NOT NULL")
def silver_int_std_production() -> DataFrame:
    """
    Main DLT transformation function for the Silver Int Std Production table.

    Steps
    -----
    1. Read raw CSV from Unity Catalog Volume (with schema enforcement).
    2. Add source file tracking column.
    3. Validate required columns are present.
    4. Cleanse string columns (trim, empty→NULL, normalise case).
    5. Cast data types with safe coercion.
    6. Apply explicit NULL-handling and domain-level business rules.
    7. Apply composite business key.
    8. Deduplicate by business key, retaining the latest record.
    9. Append Silver audit columns.
    10. Return final DataFrame.
    """
    logger.info("--- silver_int_std_production: transformation starting ---")

    # ------------------------------------------------------------------
    # Step 1 – Read raw CSV from Unity Catalog Volume
    # ------------------------------------------------------------------
    try:
        raw_df: DataFrame = (
            spark.read
            .format("csv")
            .option("header", "true")
            .option("inferSchema", "false")
            .option("enforceSchema", "true")
            .option("nullValue", "")
            .option("emptyValue", "")
            .option("ignoreLeadingWhiteSpace", "true")
            .option("ignoreTrailingWhiteSpace", "true")
            .option("mode", "PERMISSIVE")
            .schema(RAW_SCHEMA)
            .load(SOURCE_FILE_PATH)
        )
        logger.info("Raw CSV loaded from: %s", SOURCE_FILE_PATH)
    except Exception as exc:
        logger.error("Failed to load source file '%s': %s", SOURCE_FILE_PATH, exc)
        raise

    # ------------------------------------------------------------------
    # Step 2 – Source file tracking (Unity Catalog safe; no input_file_name)
    # ------------------------------------------------------------------
    raw_df = raw_df.withColumn(
        "_source_file_path",
        F.col("_metadata.file_path")
    )

    # ------------------------------------------------------------------
    # Step 3 – Validate required columns
    # ------------------------------------------------------------------
    validate_required_columns(raw_df, NOT_NULL_COLS)

    # ------------------------------------------------------------------
    # Step 4 – Cleanse string columns
    # ------------------------------------------------------------------
    cleansed_df = cleanse_strings(raw_df)

    # ------------------------------------------------------------------
    # Step 5 – Cast data types
    # ------------------------------------------------------------------
    typed_df = cast_data_types(cleansed_df)

    # ------------------------------------------------------------------
    # Step 6 – Handle NULLs and apply domain business rules
    # ------------------------------------------------------------------
    nullsafe_df = handle_nulls(typed_df)

    # ------------------------------------------------------------------
    # Step 7 – Apply composite business key
    # ------------------------------------------------------------------
    keyed_df = apply_business_keys(nullsafe_df)

    # ------------------------------------------------------------------
    # Step 8 – Deduplicate by business key columns
    # ------------------------------------------------------------------
    deduped_df = deduplicate(keyed_df, BUSINESS_KEY_COLS)

    # ------------------------------------------------------------------
    # Step 9 – Append Silver audit columns
    # ------------------------------------------------------------------
    final_df = add_audit_columns(deduped_df)

    logger.info(
        "--- silver_int_std_production: transformation complete. "
        "Schema: %s ---",
        final_df.schema.simpleString(),
    )

    return final_df