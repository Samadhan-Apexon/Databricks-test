# Databricks notebook source

# COMMAND ----------

import logging
import dlt
import pyspark.sql.functions as F
import pyspark.sql.types as T
from pyspark.sql import DataFrame
from datetime import datetime

# COMMAND ----------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s"
)
logger = logging.getLogger("silver_int_std_downtime")

# COMMAND ----------

# ---------------------------------------------------------------------------
# Widgets – configurable parameters
# ---------------------------------------------------------------------------
dbutils.widgets.text("catalog", "manufacturing_catalog", "Target Catalog")
dbutils.widgets.text("schema", "curated", "Target Schema")
dbutils.widgets.text("target_table", "int_std_downtime", "Target Table Name")
dbutils.widgets.text(
    "uc_volume_path",
    "/Volumes/manufacturing_catalog/default/landing",
    "UC Volume Path (source root)"
)
dbutils.widgets.text("quarantine_table", "int_std_downtime_quarantine", "Quarantine Table Name")
dbutils.widgets.text("pipeline_name", "silver_int_std_downtime", "Pipeline / Stage ID")

# COMMAND ----------

# ---------------------------------------------------------------------------
# Read widget values
# ---------------------------------------------------------------------------
CATALOG          = dbutils.widgets.get("catalog")
SCHEMA           = dbutils.widgets.get("schema")
TARGET_TABLE     = dbutils.widgets.get("target_table")
UC_VOLUME_PATH   = dbutils.widgets.get("uc_volume_path")
QUARANTINE_TABLE = dbutils.widgets.get("quarantine_table")
PIPELINE_NAME    = dbutils.widgets.get("pipeline_name")

FULL_TARGET      = f"{CATALOG}.{SCHEMA}.{TARGET_TABLE}"
FULL_QUARANTINE  = f"{CATALOG}.{SCHEMA}.{QUARANTINE_TABLE}"
SOURCE_CSV_PATH  = f"{UC_VOLUME_PATH}/curated.int_std_downtime.csv"

logger.info("Pipeline        : %s", PIPELINE_NAME)
logger.info("Source CSV path : %s", SOURCE_CSV_PATH)
logger.info("Target table    : %s", FULL_TARGET)
logger.info("Quarantine table: %s", FULL_QUARANTINE)

# COMMAND ----------

# ---------------------------------------------------------------------------
# Input validation helpers
# ---------------------------------------------------------------------------

REQUIRED_RAW_COLUMNS = [
    "downtime_id",
    "equipment_id",
    "downtime_reason_code",
    "downtime_start_ts",
    "downtime_end_ts",
    "downtime_duration_min",
    "shift_id",
    "plant_id",
    "created_ts",
]

BUSINESS_KEY_COLUMNS = ["downtime_id", "equipment_id", "downtime_start_ts"]

CAST_MAP = {
    "downtime_id"           : T.StringType(),
    "equipment_id"          : T.StringType(),
    "downtime_reason_code"  : T.StringType(),
    "downtime_start_ts"     : T.TimestampType(),
    "downtime_end_ts"       : T.TimestampType(),
    "downtime_duration_min" : T.DoubleType(),
    "shift_id"              : T.StringType(),
    "plant_id"              : T.StringType(),
    "created_ts"            : T.TimestampType(),
    "updated_ts"            : T.TimestampType(),
    "is_planned_downtime"   : T.BooleanType(),
    "comments"              : T.StringType(),
}


def validate_required_columns(df: DataFrame, required: list[str], stage: str) -> None:
    """Raise ValueError if any required column is absent from df."""
    missing = [c for c in required if c not in df.columns]
    if missing:
        msg = f"[{stage}] Missing required columns: {missing}"
        logger.error(msg)
        raise ValueError(msg)
    logger.info("[%s] All required columns present ✓", stage)


# COMMAND ----------

# ---------------------------------------------------------------------------
# Helper: safe cast with null-on-failure semantics
# ---------------------------------------------------------------------------

def safe_cast_columns(df: DataFrame, cast_map: dict) -> DataFrame:
    """
    Cast each column that exists in the DataFrame according to cast_map.
    Non-castable values become NULL (try_cast pattern via cast in Spark).
    """
    for col_name, target_type in cast_map.items():
        if col_name in df.columns:
            df = df.withColumn(
                col_name,
                F.col(col_name).cast(target_type)
            )
        else:
            logger.warning("Column '%s' not found in source – will be added as NULL.", col_name)
            df = df.withColumn(col_name, F.lit(None).cast(target_type))
    return df


# COMMAND ----------

# ---------------------------------------------------------------------------
# Helper: standardise / cleanse string columns
# ---------------------------------------------------------------------------

def cleanse_string_columns(df: DataFrame) -> DataFrame:
    """
    Trim whitespace, upper-case coded fields, convert empty strings to NULL
    for all StringType columns.
    """
    string_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, T.StringType)]
    for col_name in string_cols:
        df = df.withColumn(
            col_name,
            F.when(
                F.trim(F.col(col_name)) == "", F.lit(None).cast(T.StringType())
            ).otherwise(F.trim(F.col(col_name)))
        )
    # Upper-case coded / categorical columns
    coded_cols = ["downtime_reason_code", "shift_id", "plant_id"]
    for col_name in coded_cols:
        if col_name in df.columns:
            df = df.withColumn(col_name, F.upper(F.col(col_name)))
    return df


# COMMAND ----------

# ---------------------------------------------------------------------------
# Helper: derive / enrich standard audit columns
# ---------------------------------------------------------------------------

def add_audit_columns(df: DataFrame, pipeline_name: str) -> DataFrame:
    """Add or overwrite standard silver-layer audit columns."""
    df = (
        df.withColumn("_silver_pipeline_name", F.lit(pipeline_name))
          .withColumn("_silver_load_ts",        F.current_timestamp())
          .withColumn(
              "_source_file_path",
              F.when(
                  F.col("_metadata_file_path").isNotNull(),
                  F.col("_metadata_file_path")
              ).otherwise(F.lit(None).cast(T.StringType()))
          )
    )
    # Drop internal carry-along column if present
    if "_metadata_file_path" in df.columns:
        df = df.drop("_metadata_file_path")
    return df


# COMMAND ----------

# ---------------------------------------------------------------------------
# Helper: derive computed business columns
# ---------------------------------------------------------------------------

def derive_business_columns(df: DataFrame) -> DataFrame:
    """
    Compute / validate derived business metrics.
      - actual_duration_min  : re-derive from timestamps when possible
      - duration_mismatch_flag: flag rows where stored duration differs > 1 min
      - downtime_date         : calendar date of downtime start
    """
    df = df.withColumn(
        "actual_duration_min",
        F.when(
            F.col("downtime_end_ts").isNotNull() & F.col("downtime_start_ts").isNotNull(),
            (
                F.unix_timestamp(F.col("downtime_end_ts"))
                - F.unix_timestamp(F.col("downtime_start_ts"))
            ).cast(T.DoubleType()) / F.lit(60.0)
        ).otherwise(F.lit(None).cast(T.DoubleType()))
    )

    df = df.withColumn(
        "duration_mismatch_flag",
        F.when(
            F.col("actual_duration_min").isNotNull()
            & F.col("downtime_duration_min").isNotNull()
            & (F.abs(F.col("actual_duration_min") - F.col("downtime_duration_min")) > 1.0),
            F.lit(True)
        ).otherwise(F.lit(False))
    )

    df = df.withColumn(
        "downtime_date",
        F.to_date(F.col("downtime_start_ts"))
    )

    return df


# COMMAND ----------

# ---------------------------------------------------------------------------
# Helper: deduplicate on business key (keep latest by created_ts)
# ---------------------------------------------------------------------------

def deduplicate(df: DataFrame, bk_cols: list[str]) -> DataFrame:
    """
    Remove duplicate rows based on the business key.
    Among duplicates, retain the row with the latest created_ts;
    tie-break on updated_ts, then _silver_load_ts.
    """
    from pyspark.sql.window import Window

    order_cols = []
    for c in ["created_ts", "updated_ts", "_silver_load_ts"]:
        if c in df.columns:
            order_cols.append(F.col(c).desc_nulls_last())

    if not order_cols:
        logger.warning("No ordering columns found for deduplication – using row number only.")
        order_cols = [F.monotonically_increasing_id().desc()]

    window_spec = Window.partitionBy(*bk_cols).orderBy(*order_cols)

    deduped = (
        df.withColumn("_row_num", F.row_number().over(window_spec))
          .filter(F.col("_row_num") == 1)
          .drop("_row_num")
    )

    input_count  = df.count()
    output_count = deduped.count()
    logger.info(
        "Deduplication: %d → %d rows (removed %d duplicates)",
        input_count, output_count, input_count - output_count
    )
    return deduped


# COMMAND ----------

# ---------------------------------------------------------------------------
# Helper: null handling on critical NOT-NULL columns
# ---------------------------------------------------------------------------

def handle_nulls(df: DataFrame) -> DataFrame:
    """
    Coalesce / default NULL values where a sensible default exists.
    Critical business-key columns are left as-is so DQ rules reject them.
    """
    df = df.withColumn(
        "is_planned_downtime",
        F.coalesce(F.col("is_planned_downtime"), F.lit(False))
    )
    df = df.withColumn(
        "downtime_duration_min",
        F.when(
            F.col("downtime_duration_min").isNull()
            & F.col("actual_duration_min").isNotNull(),
            F.col("actual_duration_min")
        ).otherwise(F.col("downtime_duration_min"))
    )
    df = df.withColumn(
        "comments",
        F.coalesce(F.col("comments"), F.lit("N/A"))
    )
    return df


# COMMAND ----------

# ---------------------------------------------------------------------------
# DLT – SOURCE: read raw CSV from UC Volume (streaming auto-loader)
# ---------------------------------------------------------------------------

@dlt.table(
    name=f"raw_int_std_downtime",
    comment="Raw ingestion of int_std_downtime CSV from UC Volume via Auto Loader",
    table_properties={
        "quality"             : "bronze",
        "pipelines.reset.allowed": "true",
    }
)
def raw_int_std_downtime():
    logger.info("Reading source CSV from: %s", SOURCE_CSV_PATH)
    return (
        spark.readStream
             .format("cloudFiles")
             .option("cloudFiles.format", "csv")
             .option("cloudFiles.inferColumnTypes", "false")
             .option("header", "true")
             .option("multiLine", "true")
             .option("escape", '"')
             .option("mode", "PERMISSIVE")
             .option("cloudFiles.schemaLocation",
                     f"{UC_VOLUME_PATH}/_schema_checkpoints/raw_int_std_downtime")
             .load(SOURCE_CSV_PATH)
             .withColumn("_metadata_file_path", F.col("_metadata.file_path"))
    )


# COMMAND ----------

# ---------------------------------------------------------------------------
# DLT – SILVER: cleansed, deduplicated, enriched table
# ---------------------------------------------------------------------------

@dlt.table(
    name=TARGET_TABLE,
    comment=(
        "Silver layer: cleansed and deduplicated standard downtime records. "
        "Business keys applied, data types cast, nulls handled."
    ),
    table_properties={
        "quality"                  : "silver",
        "delta.enableChangeDataFeed": "true",
        "pipelines.reset.allowed"  : "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact"  : "true",
    }
)
@dlt.expect("valid_downtime_id",          "downtime_id IS NOT NULL")
@dlt.expect("valid_equipment_id",         "equipment_id IS NOT NULL")
@dlt.expect("valid_downtime_start_ts",    "downtime_start_ts IS NOT NULL")
@dlt.expect("valid_plant_id",             "plant_id IS NOT NULL")
@dlt.expect("non_negative_duration",      "downtime_duration_min IS NULL OR downtime_duration_min >= 0")
@dlt.expect("start_before_end",
            "downtime_end_ts IS NULL OR downtime_start_ts <= downtime_end_ts")
@dlt.expect("valid_downtime_date",        "downtime_date IS NOT NULL")
def silver_int_std_downtime():
    logger.info("Starting Silver transformation for: %s", FULL_TARGET)

    # ------------------------------------------------------------------
    # STEP 1 – Read from upstream Bronze / raw DLT table
    # ------------------------------------------------------------------
    raw_df: DataFrame = dlt.read_stream("raw_int_std_downtime")
    logger.info("STEP 1: Loaded raw streaming source.")

    # ------------------------------------------------------------------
    # STEP 2 – Validate required columns are present
    # ------------------------------------------------------------------
    validate_required_columns(raw_df, REQUIRED_RAW_COLUMNS, "STEP 2")

    # ------------------------------------------------------------------
    # STEP 3 – Cast all columns to their canonical types
    # ------------------------------------------------------------------
    casted_df = safe_cast_columns(raw_df, CAST_MAP)
    logger.info("STEP 3: Column type casting complete.")

    # ------------------------------------------------------------------
    # STEP 4 – Cleanse string columns (trim, empty→NULL, upper-case codes)
    # ------------------------------------------------------------------
    cleansed_df = cleanse_string_columns(casted_df)
    logger.info("STEP 4: String cleansing complete.")

    # ------------------------------------------------------------------
    # STEP 5 – Null handling (defaults, coalescing from derived values)
    # ------------------------------------------------------------------
    # Derive business columns FIRST so actual_duration_min is available
    enriched_df = derive_business_columns(cleansed_df)
    null_handled_df = handle_nulls(enriched_df)
    logger.info("STEP 5: Null handling and business column derivation complete.")

    # ------------------------------------------------------------------
    # STEP 6 – Add audit / lineage columns
    # ------------------------------------------------------------------
    audited_df = add_audit_columns(null_handled_df, PIPELINE_NAME)
    logger.info("STEP 6: Audit columns added.")

    # ------------------------------------------------------------------
    # NOTE: Full deduplication via window functions is not supported in
    # DLT streaming mode. Deduplication is therefore applied using
    # dropDuplicates on business key columns (stateful micro-batch
    # deduplication). For complete cross-batch deduplication, use
    # dlt.apply_changes / APPLY CHANGES API instead.
    # ------------------------------------------------------------------
    deduped_df = audited_df.dropDuplicates(BUSINESS_KEY_COLUMNS)
    logger.info("STEP 7: Streaming deduplication (dropDuplicates on BK) applied.")

    # ------------------------------------------------------------------
    # STEP 8 – Select and order final column set
    # ------------------------------------------------------------------
    final_df = deduped_df.select(
        # Business key
        F.col("downtime_id"),
        F.col("equipment_id"),
        F.col("downtime_start_ts"),
        # Descriptive
        F.col("downtime_end_ts"),
        F.col("downtime_date"),
        F.col("downtime_reason_code"),
        F.col("downtime_duration_min"),
        F.col("actual_duration_min"),
        F.col("duration_mismatch_flag"),
        F.col("shift_id"),
        F.col("plant_id"),
        F.col("is_planned_downtime"),
        F.col("comments"),
        # Timestamps
        F.col("created_ts"),
        F.col("updated_ts"),
        # Audit
        F.col("_silver_pipeline_name"),
        F.col("_silver_load_ts"),
        F.col("_source_file_path"),
    )

    logger.info("STEP 8: Final column selection complete. Returning Silver DataFrame.")
    return final_df


# COMMAND ----------

# ---------------------------------------------------------------------------
# DLT – QUARANTINE: rows that violate hard DQ constraints
# Captured separately for downstream investigation.
# ---------------------------------------------------------------------------

@dlt.table(
    name=QUARANTINE_TABLE,
    comment="Quarantine table for int_std_downtime rows failing critical DQ checks.",
    table_properties={
        "quality"                  : "silver",
        "pipelines.reset.allowed"  : "true",
    }
)
def silver_int_std_downtime_quarantine():
    logger.info("Building quarantine table for: %s", FULL_QUARANTINE)

    raw_df: DataFrame = dlt.read_stream("raw_int_std_downtime")

    casted_df    = safe_cast_columns(raw_df, CAST_MAP)
    cleansed_df  = cleanse_string_columns(casted_df)
    enriched_df  = derive_business_columns(cleansed_df)
    null_handled = handle_nulls(enriched_df)
    audited_df   = add_audit_columns(null_handled, PIPELINE_NAME)

    # Identify rows that fail ANY critical constraint
    quarantine_df = (
        audited_df
        .filter(
            F.col("downtime_id").isNull()
            | F.col("equipment_id").isNull()
            | F.col("downtime_start_ts").isNull()
            | F.col("plant_id").isNull()
            | (
                F.col("downtime_duration_min").isNotNull()
                & (F.col("downtime_duration_min") < 0)
            )
            | (
                F.col("downtime_end_ts").isNotNull()
                & (F.col("downtime_start_ts") > F.col("downtime_end_ts"))
            )
        )
        .withColumn("_quarantine_reason",
            F.concat_ws(
                " | ",
                F.when(F.col("downtime_id").isNull(),          F.lit("NULL downtime_id")),
                F.when(F.col("equipment_id").isNull(),         F.lit("NULL equipment_id")),
                F.when(F.col("downtime_start_ts").isNull(),    F.lit("NULL downtime_start_ts")),
                F.when(F.col("plant_id").isNull(),             F.lit("NULL plant_id")),
                F.when(
                    F.col("downtime_duration_min").isNotNull()
                    & (F.col("downtime_duration_min") < 0),
                    F.lit("negative downtime_duration_min")
                ),
                F.when(
                    F.col("downtime_end_ts").isNotNull()
                    & (F.col("downtime_start_ts") > F.col("downtime_end_ts")),
                    F.lit("start_ts > end_ts")
                ),
            )
        )
        .withColumn("_quarantine_ts", F.current_timestamp())
    )

    logger.info("Quarantine filter applied.")
    return quarantine_df

# COMMAND ----------