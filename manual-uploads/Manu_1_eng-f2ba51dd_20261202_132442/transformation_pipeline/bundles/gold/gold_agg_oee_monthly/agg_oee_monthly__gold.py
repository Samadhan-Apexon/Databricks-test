# Databricks notebook source
# *** WARNING: this auto-generated notebook has a SyntaxError and will NOT run as-is. ***
# unterminated string literal (detected at line 583) (<unknown>, line 583)
# Review and fix manually before deploying.

# *** WARNING: this auto-generated notebook has a SyntaxError and will NOT run as-is. ***
# unterminated string literal (detected at line 586) (<unknown>, line 586)
# Review and fix manually before deploying.


# COMMAND ----------

import dlt
import logging
from datetime import datetime
from functools import reduce

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    TimestampType,
)
from pyspark.sql.window import Window

# COMMAND ----------

# ---------------------------------------------------------------------------
# Logging setup
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger("gold_agg_oee_monthly")

# COMMAND ----------

# ---------------------------------------------------------------------------
# Widget / parameter declarations
# ---------------------------------------------------------------------------
dbutils.widgets.text("catalog", "manufacturing_catalog", "Unity Catalog")
dbutils.widgets.text("schema", "analytics", "Target Schema")
dbutils.widgets.text("target_table", "agg_oee_monthly", "Target Table Name")
dbutils.widgets.text(
    "uc_volume_path",
    "/Volumes/manufacturing_catalog/default/landing",
    "UC Volume Source Path",
)
dbutils.widgets.text(
    "source_csv_name",
    "agg_oee_monthly.csv",
    "Source CSV filename inside volume",
)
dbutils.widgets.text(
    "oee_lower_bound",
    "0.0",
    "OEE lower bound for DQ check (0-1 scale)",
)
dbutils.widgets.text(
    "oee_upper_bound",
    "1.0",
    "OEE upper bound for DQ check (0-1 scale)",
)
dbutils.widgets.text(
    "partition_col",
    "reporting_year_month",
    "Partition column written to Delta table",
)

# COMMAND ----------

# ---------------------------------------------------------------------------
# Retrieve widget values
# ---------------------------------------------------------------------------
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
TARGET_TABLE = dbutils.widgets.get("target_table").strip()
UC_VOLUME_PATH = dbutils.widgets.get("uc_volume_path").strip().rstrip("/")
SOURCE_CSV_NAME = dbutils.widgets.get("source_csv_name").strip()
OEE_LOWER = float(dbutils.widgets.get("oee_lower_bound"))
OEE_UPPER = float(dbutils.widgets.get("oee_upper_bound"))
PARTITION_COL = dbutils.widgets.get("partition_col").strip()

FULL_SOURCE_PATH = f"{UC_VOLUME_PATH}/analytics/{SOURCE_CSV_NAME}"
FULL_TARGET = f"{CATALOG}.{SCHEMA}.{TARGET_TABLE}"

logger.info("Pipeline parameters resolved:")
logger.info("  CATALOG          : %s", CATALOG)
logger.info("  SCHEMA           : %s", SCHEMA)
logger.info("  TARGET_TABLE     : %s", TARGET_TABLE)
logger.info("  FULL_SOURCE_PATH : %s", FULL_SOURCE_PATH)
logger.info("  OEE bounds       : [%.4f, %.4f]", OEE_LOWER, OEE_UPPER)

# COMMAND ----------

# ---------------------------------------------------------------------------
# Input validation helpers
# ---------------------------------------------------------------------------

REQUIRED_SOURCE_COLUMNS = {
    "plant_id",
    "line_id",
    "equipment_id",
    "year",
    "month",
    "planned_production_time_min",
    "run_time_min",
    "ideal_cycle_time_min",
    "total_pieces",
    "good_pieces",
    "downtime_min",
}


def validate_required_columns(df: DataFrame, required: set, context: str) -> None:
    """Raise ValueError if any required column is absent from *df*."""
    present = set(df.columns)
    missing = required - present
    if missing:
        raise ValueError(
            f"[{context}] Missing required columns: {sorted(missing)}. "
            f"Present columns: {sorted(present)}"
        )
    logger.info("[%s] Column validation passed — all required columns present.", context)


def validate_non_empty(df: DataFrame, context: str) -> None:
    """Log a warning (non-fatal) when *df* is empty."""
    count = df.count()
    if count == 0:
        logger.warning("[%s] Source DataFrame is EMPTY — no rows to process.", context)
    else:
        logger.info("[%s] Source DataFrame contains %d rows.", context, count)

# COMMAND ----------

# ---------------------------------------------------------------------------
# Transformation helper functions
# ---------------------------------------------------------------------------

def cast_and_coerce_source(df: DataFrame) -> DataFrame:
    """
    Cast raw CSV columns to appropriate types and replace NULL / sentinel
    values with safe defaults so that downstream arithmetic never produces NaN.
    """
    df = (
        df
        .withColumn("plant_id",        F.col("plant_id").cast(StringType()))
        .withColumn("line_id",         F.col("line_id").cast(StringType()))
        .withColumn("equipment_id",    F.col("equipment_id").cast(StringType()))
        .withColumn("year",            F.col("year").cast(IntegerType()))
        .withColumn("month",           F.col("month").cast(IntegerType()))
        # time columns → double (minutes)
        .withColumn(
            "planned_production_time_min",
            F.coalesce(F.col("planned_production_time_min").cast(DoubleType()), F.lit(0.0)),
        )
        .withColumn(
            "run_time_min",
            F.coalesce(F.col("run_time_min").cast(DoubleType()), F.lit(0.0)),
        )
        .withColumn(
            "ideal_cycle_time_min",
            F.coalesce(F.col("ideal_cycle_time_min").cast(DoubleType()), F.lit(0.0)),
        )
        .withColumn(
            "downtime_min",
            F.coalesce(F.col("downtime_min").cast(DoubleType()), F.lit(0.0)),
        )
        # piece counts → long
        .withColumn(
            "total_pieces",
            F.coalesce(F.col("total_pieces").cast(LongType()), F.lit(0)),
        )
        .withColumn(
            "good_pieces",
            F.coalesce(F.col("good_pieces").cast(LongType()), F.lit(0)),
        )
    )
    return df


def compute_oee_components(df: DataFrame) -> DataFrame:
    """
    Derive the three OEE sub-components (Availability, Performance, Quality)
    and the composite OEE score at row level.

    Business rules
    --------------
    Availability  = run_time_min / planned_production_time_min
    Performance   = (ideal_cycle_time_min * total_pieces) / run_time_min
    Quality       = good_pieces / total_pieces
    OEE           = Availability * Performance * Quality

    Division-by-zero is handled explicitly: result is 0.0 when denominator = 0.
    All KPIs are clamped to [0.0, 1.0] to guard against data anomalies.
    """
    clamp = lambda col_expr: F.least(F.lit(1.0), F.greatest(F.lit(0.0), col_expr))

    df = (
        df
        # --- Availability ---
        .withColumn(
            "availability",
            clamp(
                F.when(
                    F.col("planned_production_time_min") > 0,
                    F.col("run_time_min") / F.col("planned_production_time_min"),
                ).otherwise(F.lit(0.0))
            ),
        )
        # --- Performance ---
        .withColumn(
            "performance",
            clamp(
                F.when(
                    F.col("run_time_min") > 0,
                    (F.col("ideal_cycle_time_min") * F.col("total_pieces"))
                    / F.col("run_time_min"),
                ).otherwise(F.lit(0.0))
            ),
        )
        # --- Quality ---
        .withColumn(
            "quality",
            clamp(
                F.when(
                    F.col("total_pieces") > 0,
                    F.col("good_pieces").cast(DoubleType()) / F.col("total_pieces").cast(DoubleType()),
                ).otherwise(F.lit(0.0))
            ),
        )
        # --- OEE ---
        .withColumn(
            "oee_score",
            clamp(F.col("availability") * F.col("performance") * F.col("quality")),
        )
    )
    return df


def compute_downtime_ratio(df: DataFrame) -> DataFrame:
    """
    Downtime Ratio = downtime_min / planned_production_time_min
    Clamped to [0.0, 1.0]; 0 when planned time = 0.
    """
    return df.withColumn(
        "downtime_ratio",
        F.least(
            F.lit(1.0),
            F.greatest(
                F.lit(0.0),
                F.when(
                    F.col("planned_production_time_min") > 0,
                    F.col("downtime_min") / F.col("planned_production_time_min"),
                ).otherwise(F.lit(0.0)),
            ),
        ),
    )


def build_reporting_period(df: DataFrame) -> DataFrame:
    """
    Create a human-readable reporting_year_month string (YYYY-MM) used both as
    a partition column and display key in BI tools.
    """
    return df.withColumn(
        "reporting_year_month",
        F.concat_ws(
            "-",
            F.col("year").cast(StringType()),
            F.lpad(F.col("month").cast(StringType()), 2, "0"),
        ),
    )


def aggregate_to_monthly_kpis(df: DataFrame) -> DataFrame:
    """
    Aggregate row-level OEE components to the monthly grain.

    Group by: plant_id, line_id, equipment_id, year, month, reporting_year_month

    KPI aggregations
    ----------------
    - avg_oee_score              : mean composite OEE
    - avg_availability           : mean Availability sub-component
    - avg_performance            : mean Performance sub-component
    - avg_quality                : mean Quality sub-component
    - avg_downtime_ratio         : mean Downtime Ratio
    - total_planned_time_min     : sum of planned production time
    - total_run_time_min         : sum of run time
    - total_downtime_min         : sum of downtime
    - total_pieces_produced      : sum of total pieces
    - total_good_pieces          : sum of good pieces
    - record_count               : number of source records aggregated
    - min_oee_score              : minimum OEE in the period (worst shift)
    - max_oee_score              : maximum OEE in the period (best shift)
    """
    group_keys = [
        "plant_id",
        "line_id",
        "equipment_id",
        "year",
        "month",
        "reporting_year_month",
    ]

    agg_df = df.groupBy(*group_keys).agg(
        F.round(F.avg("oee_score"),        4).alias("avg_oee_score"),
        F.round(F.avg("availability"),     4).alias("avg_availability"),
        F.round(F.avg("performance"),      4).alias("avg_performance"),
        F.round(F.avg("quality"),          4).alias("avg_quality"),
        F.round(F.avg("downtime_ratio"),   4).alias("avg_downtime_ratio"),
        F.round(F.sum("planned_production_time_min"), 2).alias("total_planned_time_min"),
        F.round(F.sum("run_time_min"),     2).alias("total_run_time_min"),
        F.round(F.sum("downtime_min"),     2).alias("total_downtime_min"),
        F.sum("total_pieces").alias("total_pieces_produced"),
        F.sum("good_pieces").alias("total_good_pieces"),
        F.count("*").alias("record_count"),
        F.round(F.min("oee_score"), 4).alias("min_oee_score"),
        F.round(F.max("oee_score"), 4).alias("max_oee_score"),
    )
    return agg_df


def apply_business_rules(df: DataFrame) -> DataFrame:
    """
    Apply additional business-rule columns required by the reporting layer.

    oee_band        : Categorical label (World-Class / Acceptable / Poor / Critical)
    mttr_proxy_min  : Mean Time To Repair proxy = total_downtime_min / record_count
    overall_yield   : total_good_pieces / total_pieces_produced (monthly)
    dq_flag         : Boolean flag — True when aggregated OEE is outside [0, 1]
    pipeline_ts     : Audit timestamp for when this record was written
    """
    df = (
        df
        # OEE band classification (industry standard thresholds)
        .withColumn(
            "oee_band",
            F.when(F.col("avg_oee_score") >= 0.85, F.lit("World-Class"))
             .when(F.col("avg_oee_score") >= 0.65, F.lit("Acceptable"))
             .when(F.col("avg_oee_score") >= 0.40, F.lit("Poor"))
             .otherwise(F.lit("Critical")),
        )
        # MTTR proxy
        .withColumn(
            "mttr_proxy_min",
            F.round(
                F.when(
                    F.col("record_count") > 0,
                    F.col("total_downtime_min") / F.col("record_count").cast(DoubleType()),
                ).otherwise(F.lit(0.0)),
                2,
            ),
        )
        # Monthly yield
        .withColumn(
            "overall_yield",
            F.round(
                F.when(
                    F.col("total_pieces_produced") > 0,
                    F.col("total_good_pieces").cast(DoubleType())
                    / F.col("total_pieces_produced").cast(DoubleType()),
                ).otherwise(F.lit(0.0)),
                4,
            ),
        )
        # DQ flag for downstream alerting
        .withColumn(
            "dq_flag",
            (F.col("avg_oee_score") < 0.0) | (F.col("avg_oee_score") > 1.0),
        )
        # Audit timestamp
        .withColumn("pipeline_ts", F.current_timestamp())
    )
    return df


def add_rank_within_plant(df: DataFrame) -> DataFrame:
    """
    Add a monthly OEE rank per plant (1 = best line in the plant that month).
    Uses a Window function partitioned by plant_id + reporting_year_month.
    """
    w = Window.partitionBy("plant_id", "reporting_year_month").orderBy(
        F.col("avg_oee_score").desc()
    )
    return df.withColumn("oee_rank_in_plant", F.rank().over(w))

# COMMAND ----------

# ---------------------------------------------------------------------------
# DLT source table — raw ingestion from UC Volume CSV
# ---------------------------------------------------------------------------

@dlt.table(
    name="bronze_agg_oee_monthly_raw",
    comment="Raw CSV ingestion of agg_oee_monthly from UC Volume landing zone.",
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.managed": "true",
    },
)
def bronze_agg_oee_monthly_raw():
    logger.info("Reading source CSV from: %s", FULL_SOURCE_PATH)
    try:
        raw_df = (
            spark.read.format("csv")
            .option("header", "true")
            .option("inferSchema", "false")   # keep everything as string at bronze
            .option("multiLine", "false")
            .option("escape", '"')
            .option("nullValue", "")
            .option("nanValue", "NaN")
            .load(FULL_SOURCE_PATH)
            .withColumn("_source_file", F.col("_metadata.file_path"))
            .withColumn("_ingestion_ts", F.current_timestamp())
        )
        logger.info("Bronze raw load succeeded.")
        return raw_df
    except Exception as exc:
        logger.error("Failed to load bronze source CSV: %s", str(exc))
        raise

# COMMAND ----------

# ---------------------------------------------------------------------------
# DLT silver table — typed, validated, row-level OEE computed
# ---------------------------------------------------------------------------

@dlt.table(
    name="silver_agg_oee_monthly_typed",
    comment=(
        "Typed and enriched OEE records with row-level Availability, "
        "Performance, Quality and composite OEE score."
    ),
    table_properties={
        "quality": "silver",
        "pipelines.autoOptimize.managed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
    },
)
@dlt.expect("valid_year",  "year IS NOT NULL AND year >= 2000 AND year <= 2100")
@dlt.expect("valid_month", "month IS NOT NULL AND month >= 1 AND month <= 12")
@dlt.expect_or_drop("plant_id_not_null",     "plant_id IS NOT NULL")
@dlt.expect_or_drop("equipment_id_not_null", "equipment_id IS NOT NULL")
@dlt.expect(
    "planned_time_non_negative",
    "planned_production_time_min >= 0",
)
@dlt.expect(
    "good_pieces_lte_total",
    "good_pieces <= total_pieces OR total_pieces = 0",
)
def silver_agg_oee_monthly_typed():
    logger.info("Building silver typed layer.")
    raw_df = dlt.read("bronze_agg_oee_monthly_raw")

    try:
        validate_required_columns(raw_df, REQUIRED_SOURCE_COLUMNS, "silver_typed")
    except ValueError as ve:
        logger.error("Column validation failed: %s", str(ve))
        raise

    df = cast_and_coerce_source(raw_df)
    df = compute_oee_components(df)
    df = compute_downtime_ratio(df)
    df = build_reporting_period(df)

    # Carry forward audit columns from bronze
    df = df.withColumn(
        "_source_file",
        F.col("_source_file") if "_source_file" in df.columns else F.lit(None).cast(StringType()),
    ).withColumn("_ingestion_ts", F.col("_ingestion_ts"))

    logger.info("Silver typed layer built successfully.")
    return df

# COMMAND ----------

# ---------------------------------------------------------------------------
# DLT GOLD table — monthly aggregated OEE reporting dataset
# ---------------------------------------------------------------------------

@dlt.table(
    name=TARGET_TABLE,
    comment=(
        "GOLD monthly OEE aggregation: "
        "Availability, Performance, Quality KPIs with business-rule enrichment "
        "and plant-level ranking. Partitioned by reporting_year_month."
    ),
    partition_cols=[PARTITION_COL],
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact":   "true",
        "pipelines.reset.allowed":           "true",
        "delta.enableChangeDataFeed":        "true",
    },
)
@dlt.expect_or_drop(
    "oee_score_in_range",
    f"avg_oee_score >= {OEE_LOWER} AND avg_oee_score <= {OEE_UPPER}",
)
@dlt.expect_or_drop(
    "availability_in_range",
    "avg_availability >= 0.0 AND avg_availability <= 1.0",
)
@dlt.expect_or_drop(
    "performance_in_range",
    "avg_performance >= 0.0 AND avg_performance <= 1.0",
)
@dlt.expect_or_drop(
    "quality_in_range",
    "avg_quality >= 0.0 AND avg_quality <= 1.0",
)
@dlt.expect("record_count_positive", "record_count > 0")
@dlt.expect("reporting_period_not_null", "reporting_year_month IS NOT NULL")
@dlt.expect("plant_id_not_null_gold", "plant_id IS NOT NULL")
@dlt.expect("equipment_id_not_null_gold", "equipment_id IS NOT NULL")
@dlt.expect(
    "total_planned_time_non_negative",
    "total_planned_time_min >= 0",
)
@dlt.expect(
    "good_lte_total_gold",
    "total_good_pieces <= total_pieces_produced OR total_pieces_produced = 0",
)
def gold_agg_oee_monthly():
    logger.info("Building GOLD aggregated OEE monthly layer: %s", FULL_TARGET)

    silver_df = dlt.read("silver_agg_oee_monthly_typed")

    # -----------------------------------------------------------------
    # Step 1 — Monthly KPI aggregation
    # -----------------------------------------------------------------
    logger.info("Step 1: Aggregating to monthly KPIs.")
    agg_df = aggregate_to_monthly_kpis(silver_df)

    # -----------------------------------------------------------------
    # Step 2 — Business rules, additional KPIs, OEE band classification
    # -----------------------------------------------------------------
    logger.info("Step 2: Applying business rules and KPI enrichment.")
    enriched_df = apply_business_rules(agg_df)

    # -----------------------------------------------------------------
    # Step 3 — Plant-level OEE ranking window function
    # -----------------------------------------------------------------
    logger.info("Step 3: Computing plant-level OEE rank.")
    ranked_df = add_rank_within_plant(enriched_df)

    # -----------------------------------------------------------------
    # Step 4 — Final column selection & ordering for BI consumption
    # -----------------------------------------------------------------
    logger.info("Step 4: Selecting and ordering output columns.")
    final_df = ranked_df.select(
        # --- dimensions ---
        F.col("plant_id"),
        F.col("line_id"),
        F.col("equipment_id"),
        F.col("year"),
        F.col("month"),
        F.col("reporting_year_month"),
        # --- core OEE KPIs ---
        F.col("avg_oee_score"),
        F.col("avg_availability"),
        F.col("avg_performance"),
        F.col("avg_quality"),
        F.col("avg_downtime_ratio"),
        # --- OEE spread ---
        F.col("min_oee_score"),
        F.col("max_oee_score"),
        # --- volume metrics ---
        F.col("total_planned_time_min"),
        F.col("total_run_time_min"),
        F.col("total_downtime_min"),
        F.col("total_pieces_produced"),
        F.col("total_good_pieces"),
        # --- derived business metrics ---
        F.col("oee_band"),
        F.col("mttr_proxy_min"),
        F.col("overall_yield"),
        F.col("oee_