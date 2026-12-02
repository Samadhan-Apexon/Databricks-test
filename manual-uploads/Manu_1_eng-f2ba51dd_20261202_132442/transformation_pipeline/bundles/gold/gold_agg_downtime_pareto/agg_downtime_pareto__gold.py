# Databricks notebook source
# *** WARNING: this auto-generated notebook has a SyntaxError and will NOT run as-is. ***
# unterminated string literal (detected at line 576) (<unknown>, line 576)
# Review and fix manually before deploying.

# *** WARNING: this auto-generated notebook has a SyntaxError and will NOT run as-is. ***
# '(' was never closed (<unknown>, line 575)
# Review and fix manually before deploying.


# COMMAND ----------

import logging
import sys
from functools import reduce
from typing import Optional

import dlt
import pyspark.sql.functions as F
import pyspark.sql.types as T
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.window import Window

# COMMAND ----------

# ---------------------------------------------------------------------------
# Logging configuration
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger("gold_agg_downtime_pareto")

# COMMAND ----------

# ---------------------------------------------------------------------------
# Widget / parameter definitions
# ---------------------------------------------------------------------------
dbutils.widgets.text("catalog", "manufacturing_catalog", "Unity Catalog")
dbutils.widgets.text("schema", "analytics", "Target Schema")
dbutils.widgets.text("target_table", "agg_downtime_pareto", "Target Table Name")
dbutils.widgets.text(
    "uc_volume_path",
    "/Volumes/manufacturing_catalog/default/landing",
    "UC Volume Landing Path",
)
dbutils.widgets.text(
    "source_csv_name",
    "agg_downtime_pareto.csv",
    "Source CSV File Name",
)
dbutils.widgets.text("pipeline_mode", "serverless", "Pipeline Compute Mode")
dbutils.widgets.text(
    "pareto_threshold_pct",
    "80.0",
    "Cumulative % threshold for Pareto classification (0–100)",
)

# COMMAND ----------

# ---------------------------------------------------------------------------
# Retrieve widget values and validate
# ---------------------------------------------------------------------------
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
TARGET_TABLE = dbutils.widgets.get("target_table").strip()
UC_VOLUME_PATH = dbutils.widgets.get("uc_volume_path").strip()
SOURCE_CSV_NAME = dbutils.widgets.get("source_csv_name").strip()
PIPELINE_MODE = dbutils.widgets.get("pipeline_mode").strip()

try:
    PARETO_THRESHOLD_PCT = float(dbutils.widgets.get("pareto_threshold_pct").strip())
    if not (0.0 < PARETO_THRESHOLD_PCT <= 100.0):
        raise ValueError(f"pareto_threshold_pct must be in (0, 100]. Got {PARETO_THRESHOLD_PCT}")
except ValueError as exc:
    logger.error("Invalid pareto_threshold_pct: %s", exc)
    raise

_required_params = {
    "catalog": CATALOG,
    "schema": SCHEMA,
    "target_table": TARGET_TABLE,
    "uc_volume_path": UC_VOLUME_PATH,
    "source_csv_name": SOURCE_CSV_NAME,
}
for _param_name, _param_val in _required_params.items():
    if not _param_val:
        raise ValueError(f"Required parameter '{_param_name}' is empty or missing.")

SOURCE_CSV_PATH = f"{UC_VOLUME_PATH}/analytics/{SOURCE_CSV_NAME}"
FULLY_QUALIFIED_TARGET = f"{CATALOG}.{SCHEMA}.{TARGET_TABLE}"

logger.info("catalog=%s  schema=%s  target=%s", CATALOG, SCHEMA, TARGET_TABLE)
logger.info("source_csv_path=%s", SOURCE_CSV_PATH)
logger.info("pareto_threshold_pct=%.1f", PARETO_THRESHOLD_PCT)

# COMMAND ----------

# ---------------------------------------------------------------------------
# Schema definition for the source CSV
# ---------------------------------------------------------------------------
SOURCE_SCHEMA = T.StructType(
    [
        T.StructField("plant_code", T.StringType(), True),
        T.StructField("line_code", T.StringType(), True),
        T.StructField("equipment_id", T.StringType(), True),
        T.StructField("failure_mode", T.StringType(), True),
        T.StructField("failure_category", T.StringType(), True),
        T.StructField("downtime_minutes", T.DoubleType(), True),
        T.StructField("occurrence_count", T.IntegerType(), True),
        T.StructField("shift_date", T.DateType(), True),
        T.StructField("shift_code", T.StringType(), True),
        T.StructField("reported_by", T.StringType(), True),
        T.StructField("work_order_id", T.StringType(), True),
        T.StructField("root_cause_code", T.StringType(), True),
        T.StructField("mttr_minutes", T.DoubleType(), True),
        T.StructField("mtbf_hours", T.DoubleType(), True),
    ]
)

# Required columns that must be present for downstream logic
REQUIRED_COLUMNS = {
    "plant_code",
    "line_code",
    "equipment_id",
    "failure_mode",
    "failure_category",
    "downtime_minutes",
    "occurrence_count",
    "shift_date",
}

# COMMAND ----------

# ---------------------------------------------------------------------------
# Helper: validate that expected columns exist
# ---------------------------------------------------------------------------
def validate_columns(df: DataFrame, required: set, context: str = "") -> None:
    """Raise ValueError if any required column is absent from *df*."""
    missing = required - set(df.columns)
    if missing:
        raise ValueError(
            f"[{context}] Missing required columns: {sorted(missing)}"
        )
    logger.info("[%s] Column validation passed — all required columns present.", context)


# COMMAND ----------

# ---------------------------------------------------------------------------
# Helper: clean and coerce raw source data
# ---------------------------------------------------------------------------
def clean_source(df: DataFrame) -> DataFrame:
    """
    Apply baseline cleaning to the raw CSV DataFrame:
      - Trim string columns
      - Replace empty strings with NULL
      - Coerce negative numeric values to NULL (guard against bad source data)
      - Drop rows where primary grouping keys are NULL
    """
    string_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, T.StringType)]
    for col_name in string_cols:
        df = df.withColumn(
            col_name,
            F.when(
                F.trim(F.col(col_name)) == "", F.lit(None).cast(T.StringType())
            ).otherwise(F.trim(F.col(col_name))),
        )

    # Coerce negative metrics to NULL
    for metric_col in ("downtime_minutes", "occurrence_count", "mttr_minutes", "mtbf_hours"):
        if metric_col in df.columns:
            df = df.withColumn(
                metric_col,
                F.when(F.col(metric_col) < 0, F.lit(None)).otherwise(F.col(metric_col)),
            )

    # Drop rows with NULL in grouping key columns
    key_cols = ["plant_code", "line_code", "equipment_id", "failure_mode", "failure_category"]
    df = df.dropna(subset=key_cols)

    # Drop rows where downtime_minutes is NULL — these cannot contribute to Pareto
    df = df.filter(F.col("downtime_minutes").isNotNull())

    return df


# COMMAND ----------

# ---------------------------------------------------------------------------
# Helper: aggregate downtime facts per Pareto grouping key
# ---------------------------------------------------------------------------
def aggregate_downtime(df: DataFrame) -> DataFrame:
    """
    Aggregate downtime and occurrence metrics per
    (plant_code, line_code, equipment_id, failure_mode, failure_category).

    KPIs computed:
      - total_downtime_minutes : sum of downtime_minutes
      - total_occurrences      : sum of occurrence_count
      - avg_downtime_per_event : avg downtime per occurrence
      - avg_mttr_minutes       : avg mean-time-to-repair
      - avg_mtbf_hours         : avg mean-time-between-failures
      - first_occurrence_date  : earliest shift_date observed
      - last_occurrence_date   : most recent shift_date observed
      - distinct_work_orders   : count of distinct work orders
      - distinct_shifts        : count of distinct shift_code values
    """
    group_keys = [
        "plant_code",
        "line_code",
        "equipment_id",
        "failure_mode",
        "failure_category",
    ]

    agg_exprs = [
        F.sum("downtime_minutes").alias("total_downtime_minutes"),
        F.sum("occurrence_count").alias("total_occurrences"),
        F.avg("downtime_minutes").alias("avg_downtime_per_event"),
        F.avg("mttr_minutes").alias("avg_mttr_minutes"),
        F.avg("mtbf_hours").alias("avg_mtbf_hours"),
        F.min("shift_date").alias("first_occurrence_date"),
        F.max("shift_date").alias("last_occurrence_date"),
        F.countDistinct("work_order_id").alias("distinct_work_orders"),
        F.countDistinct("shift_code").alias("distinct_shifts"),
        F.count("*").alias("raw_record_count"),
    ]

    return df.groupBy(*group_keys).agg(*agg_exprs)


# COMMAND ----------

# ---------------------------------------------------------------------------
# Helper: apply Pareto ranking and classification
# ---------------------------------------------------------------------------
def apply_pareto(df: DataFrame, threshold_pct: float) -> DataFrame:
    """
    Rank failure modes by total_downtime_minutes (descending) within each
    (plant_code, line_code) partition and derive Pareto KPIs:

      - downtime_rank           : rank within plant+line, highest downtime = 1
      - downtime_pct_of_total   : % of total downtime for the plant+line
      - cumulative_downtime_pct : running cumulative %
      - pareto_class            : 'A' if within threshold_pct, else 'B'
      - is_top_pareto           : boolean flag for class A items
    """
    plant_line_window = Window.partitionBy("plant_code", "line_code")
    rank_window = plant_line_window.orderBy(F.col("total_downtime_minutes").desc())
    cumsum_window = (
        Window.partitionBy("plant_code", "line_code")
        .orderBy(F.col("total_downtime_minutes").desc())
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )

    df = (
        df
        .withColumn(
            "plant_line_total_downtime",
            F.sum("total_downtime_minutes").over(plant_line_window),
        )
        .withColumn(
            "downtime_rank",
            F.rank().over(rank_window),
        )
        .withColumn(
            "downtime_pct_of_total",
            F.round(
                F.col("total_downtime_minutes")
                / F.nullif(F.col("plant_line_total_downtime"), F.lit(0))
                * F.lit(100.0),
                4,
            ),
        )
        .withColumn(
            "cumulative_downtime_pct",
            F.round(
                F.sum("total_downtime_minutes").over(cumsum_window)
                / F.nullif(F.col("plant_line_total_downtime"), F.lit(0))
                * F.lit(100.0),
                4,
            ),
        )
        .withColumn(
            "pareto_class",
            F.when(
                F.col("cumulative_downtime_pct") <= F.lit(threshold_pct), F.lit("A")
            ).otherwise(F.lit("B")),
        )
        .withColumn(
            "is_top_pareto",
            F.col("pareto_class") == F.lit("A"),
        )
        .drop("plant_line_total_downtime")
    )

    return df


# COMMAND ----------

# ---------------------------------------------------------------------------
# Helper: add business-rule KPI columns
# ---------------------------------------------------------------------------
def add_kpi_columns(df: DataFrame) -> DataFrame:
    """
    Enrich the aggregated Pareto DataFrame with derived business KPIs:

      - downtime_severity_band  : categorical banding on total_downtime_minutes
            'CRITICAL' >= 480 min (8 h), 'HIGH' >= 120 min, 'MEDIUM' >= 30 min, else 'LOW'
      - avg_occurrences_per_shift : total_occurrences / distinct_shifts (guard /0)
      - days_active               : calendar days between first and last occurrence + 1
      - recurrence_flag           : TRUE when total_occurrences > 1
      - pipeline_load_ts          : timestamp of pipeline execution
    """
    df = (
        df
        .withColumn(
            "downtime_severity_band",
            F.when(F.col("total_downtime_minutes") >= 480, F.lit("CRITICAL"))
            .when(F.col("total_downtime_minutes") >= 120, F.lit("HIGH"))
            .when(F.col("total_downtime_minutes") >= 30, F.lit("MEDIUM"))
            .otherwise(F.lit("LOW")),
        )
        .withColumn(
            "avg_occurrences_per_shift",
            F.round(
                F.col("total_occurrences").cast(T.DoubleType())
                / F.nullif(F.col("distinct_shifts").cast(T.DoubleType()), F.lit(0.0)),
                4,
            ),
        )
        .withColumn(
            "days_active",
            F.datediff(F.col("last_occurrence_date"), F.col("first_occurrence_date")) + 1,
        )
        .withColumn(
            "recurrence_flag",
            F.col("total_occurrences") > F.lit(1),
        )
        .withColumn(
            "pipeline_load_ts",
            F.current_timestamp(),
        )
    )
    return df


# COMMAND ----------

# ---------------------------------------------------------------------------
# Helper: round all DoubleType KPI columns for reporting readability
# ---------------------------------------------------------------------------
def round_double_cols(df: DataFrame, scale: int = 2) -> DataFrame:
    """Round every DoubleType column to *scale* decimal places."""
    for field in df.schema.fields:
        if isinstance(field.dataType, T.DoubleType):
            df = df.withColumn(field.name, F.round(F.col(field.name), scale))
    return df


# COMMAND ----------

# ---------------------------------------------------------------------------
# DLT pipeline: source layer — read raw CSV from UC Volume
# ---------------------------------------------------------------------------
@dlt.table(
    name="raw_agg_downtime_pareto",
    comment="Raw ingestion of agg_downtime_pareto.csv from UC Volume landing area.",
    table_properties={
        "quality": "bronze",
        "layer": "raw",
        "pipeline_stage": "gold_agg_downtime_pareto",
    },
)
def raw_agg_downtime_pareto():
    logger.info("Reading source CSV from: %s", SOURCE_CSV_PATH)
    try:
        df = (
            spark.read.format("csv")
            .option("header", "true")
            .option("inferSchema", "false")
            .option("nullValue", "")
            .option("emptyValue", "")
            .option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", "_corrupt_record")
            .schema(SOURCE_SCHEMA)
            .load(SOURCE_CSV_PATH)
        )
    except Exception as exc:
        logger.error("Failed to read source CSV at %s: %s", SOURCE_CSV_PATH, exc)
        raise

    # Attach source file metadata (Unity Catalog safe)
    df = df.withColumn("_source_file_path", F.col("_metadata.file_path"))
    df = df.withColumn("_ingestion_ts", F.current_timestamp())

    logger.info("Raw source loaded. Schema: %s", df.schema.simpleString())
    return df


# COMMAND ----------

# ---------------------------------------------------------------------------
# DLT pipeline: intermediate layer — cleaned / validated data
# ---------------------------------------------------------------------------
@dlt.table(
    name="cleaned_agg_downtime_pareto",
    comment="Cleaned and validated downtime Pareto records ready for aggregation.",
    table_properties={
        "quality": "silver",
        "layer": "cleaned",
        "pipeline_stage": "gold_agg_downtime_pareto",
    },
)
@dlt.expect("valid_downtime_minutes", "downtime_minutes IS NOT NULL AND downtime_minutes >= 0")
@dlt.expect("valid_occurrence_count", "occurrence_count IS NOT NULL AND occurrence_count >= 0")
@dlt.expect_or_drop("non_null_plant_code", "plant_code IS NOT NULL")
@dlt.expect_or_drop("non_null_equipment_id", "equipment_id IS NOT NULL")
@dlt.expect_or_drop("non_null_failure_mode", "failure_mode IS NOT NULL")
@dlt.expect_or_drop("non_null_shift_date", "shift_date IS NOT NULL")
def cleaned_agg_downtime_pareto():
    df = dlt.read("raw_agg_downtime_pareto")

    # Column presence validation
    validate_columns(df, REQUIRED_COLUMNS, context="cleaned_agg_downtime_pareto")

    df = clean_source(df)
    logger.info("Cleaned record count (approximate): cleaning complete.")
    return df


# COMMAND ----------

# ---------------------------------------------------------------------------
# DLT pipeline: GOLD target — aggregated Pareto reporting table
# ---------------------------------------------------------------------------
@dlt.table(
    name=TARGET_TABLE,
    comment=(
        "GOLD layer: Aggregated downtime Pareto analysis per plant/line/equipment/failure-mode. "
        "Includes Pareto ranking, cumulative %, severity banding and KPIs."
    ),
    table_properties={
        "quality": "gold",
        "layer": "gold",
        "pipeline_stage": "gold_agg_downtime_pareto",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    },
    partition_cols=["plant_code", "pareto_class"],
    spark_conf={
        "spark.sql.shuffle.partitions": "auto",
    },
)
@dlt.expect("valid_total_downtime", "total_downtime_minutes IS NOT NULL AND total_downtime_minutes >= 0")
@dlt.expect("valid_downtime_rank", "downtime_rank IS NOT NULL AND downtime_rank >= 1")
@dlt.expect("valid_pareto_class", "pareto_class IN ('A', 'B')")
@dlt.expect("valid_cumulative_pct", "cumulative_downtime_pct IS NOT NULL AND cumulative_downtime_pct >= 0 AND cumulative_downtime_pct <= 100.001")
@dlt.expect("valid_severity_band", "downtime_severity_band IN ('CRITICAL', 'HIGH', 'MEDIUM', 'LOW')")
@dlt.expect_or_drop("positive_total_occurrences", "total_occurrences IS NOT NULL AND total_occurrences >= 0")
def agg_downtime_pareto():
    logger.info(
        "Building GOLD table: %s with Pareto threshold %.1f%%",
        FULLY_QUALIFIED_TARGET,
        PARETO_THRESHOLD_PCT,
    )

    # ------------------------------------------------------------------ #
    # Step 1 — Read cleaned intermediate table
    # ------------------------------------------------------------------ #
    df_cleaned = dlt.read("cleaned_agg_downtime_pareto")
    validate_columns(df_cleaned, REQUIRED_COLUMNS, context="agg_downtime_pareto:step1")

    # ------------------------------------------------------------------ #
    # Step 2 — Aggregate silver facts into reporting-level grain
    # ------------------------------------------------------------------ #
    df_agg = aggregate_downtime(df_cleaned)
    logger.info("Aggregation complete.")

    # ------------------------------------------------------------------ #
    # Step 3 — Apply Pareto ranking and cumulative % within plant+line
    # ------------------------------------------------------------------ #
    df_pareto = apply_pareto(df_agg, threshold_pct=PARETO_THRESHOLD_PCT)
    logger.info("Pareto ranking applied with threshold=%.1f%%.", PARETO_THRESHOLD_PCT)

    # ------------------------------------------------------------------ #
    # Step 4 — Enrich with business-rule KPI columns
    # ------------------------------------------------------------------ #
    df_kpi = add_kpi_columns(df_pareto)
    logger.info("KPI columns added.")

    # ------------------------------------------------------------------ #
    # Step 5 — Round double columns for reporting readability
    # ------------------------------------------------------------------ #
    df_rounded = round_double_cols(df_kpi, scale=2)

    # ------------------------------------------------------------------ #
    # Step 6 — Handle any residual NULLs in critical numeric KPIs
    #           by substituting sensible defaults
    # ------------------------------------------------------------------ #
    df_final = (
        df_rounded
        .withColumn(
            "avg_mttr_minutes",
            F.coalesce(F.col("avg_mttr_minutes"), F.lit(0.0)),
        )
        .withColumn(
            "avg_mtbf_hours",
            F.coalesce(F.col("avg_mtbf_hours"), F.lit(0.0)),
        )
        .withColumn(
            "avg_occurrences_per_shift",
            F.coalesce(F.col("avg_occurrences_per_shift"), F.lit(0.0)),
        )
        .withColumn(
            "days_active",
            F.coalesce(F.col("days_active"), F.lit(1)),
        )
        .withColumn(
            "downtime_pct_of_total",
            F.coalesce(F.col("downtime_pct_of_total"), F.lit(0.0)),
        )
        .withColumn(
            "cumulative_downtime_pct",
            F.coalesce(F.col("cumulative_downtime_pct"), F.lit(0.0)),
        )
    )

    # ------------------------------------------------------------------ #
    # Step 7 — Final column ordering for the Gold table
    # ------------------------------------------------------------------ #
    final_columns = [
        # Partition / dimension keys
        "plant_code",
        "pareto_class",
        # Remaining dimension keys
        "line_code",
        "equipment_id",
        "failure_mode",
        "failure_category",
        # Pareto KPIs
        "downtime_rank",
        "downtime_pct_of_total",
        "cumulative_downtime_pct",
        "is_top_pareto",
        # Downtime metrics
        "total_downtime_minutes",
        "avg_downtime_per_event",
        "total_occurrences",
        "avg_occurrences_per_shift",
        # Reliability KPIs
        "avg_mttr_minutes",
        "avg_mtbf_hours",
        # Severity / classification
        "downtime_severity_band",
        "recurrence_flag",
        # Date range
        "first_occurrence_date",
        "last_occurrence_date",
        "days_active",
        # Reference counts
        "distinct_work_orders",
        "distinct_shifts",
        "raw_record_count",
        # Audit
        "pipeline_load_ts",
    ]

    # Keep only columns that actually exist (defensive select)
    available = set(df_final.columns)
    ordered = [c for c in final_columns if c in available]
    extra = [c for c in df_final.columns if c not in set(ordered)]
    df_final = df_final.select(*ordered, *extra)

    logger.info(
        "GOLD table %s ready.