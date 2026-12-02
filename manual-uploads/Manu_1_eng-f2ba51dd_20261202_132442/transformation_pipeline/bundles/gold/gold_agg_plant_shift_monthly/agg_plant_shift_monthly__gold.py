# Databricks notebook source

# COMMAND ----------

import logging
import dlt
import pyspark.sql.functions as F
import pyspark.sql.types as T
from pyspark.sql import DataFrame
from pyspark.sql.window import Window
from datetime import datetime

# COMMAND ----------

# ---------------------------------------------------------------------------
# Widget definitions – all configurable parameters exposed as job parameters
# ---------------------------------------------------------------------------
dbutils.widgets.text("catalog", "manufacturing_catalog", "Unity Catalog name")
dbutils.widgets.text("schema", "analytics", "Target schema")
dbutils.widgets.text("target_table", "agg_plant_shift_monthly", "Target table name")
dbutils.widgets.text("source_volume_path", "/Volumes/manufacturing_catalog/default/landing", "UC Volume path for source CSVs")
dbutils.widgets.text("source_file", "analytics/agg_plant_shift_monthly.csv", "Relative path of source CSV within volume")
dbutils.widgets.text("pipeline_env", "production", "Pipeline environment tag")

# COMMAND ----------

# ---------------------------------------------------------------------------
# Logging setup
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s – %(message)s",
)
logger = logging.getLogger("gold_agg_plant_shift_monthly")

# COMMAND ----------

# ---------------------------------------------------------------------------
# Read widget values
# ---------------------------------------------------------------------------
CATALOG            = dbutils.widgets.get("catalog")
SCHEMA             = dbutils.widgets.get("schema")
TARGET_TABLE       = dbutils.widgets.get("target_table")
SOURCE_VOLUME_PATH = dbutils.widgets.get("source_volume_path").rstrip("/")
SOURCE_FILE        = dbutils.widgets.get("source_file").lstrip("/")
PIPELINE_ENV       = dbutils.widgets.get("pipeline_env")

FULL_SOURCE_PATH   = f"{SOURCE_VOLUME_PATH}/{SOURCE_FILE}"
FULL_TARGET_NAME   = f"{CATALOG}.{SCHEMA}.{TARGET_TABLE}"

logger.info("Resolved configuration:")
logger.info("  catalog           : %s", CATALOG)
logger.info("  schema            : %s", SCHEMA)
logger.info("  target_table      : %s", TARGET_TABLE)
logger.info("  full_source_path  : %s", FULL_SOURCE_PATH)
logger.info("  full_target_name  : %s", FULL_TARGET_NAME)
logger.info("  pipeline_env      : %s", PIPELINE_ENV)

# COMMAND ----------

# ---------------------------------------------------------------------------
# Input-validation helpers
# ---------------------------------------------------------------------------

REQUIRED_RAW_COLUMNS = {
    "plant_id",
    "plant_name",
    "shift_id",
    "shift_name",
    "production_date",
    "units_produced",
    "units_defective",
    "downtime_minutes",
    "operator_count",
    "line_id",
}

REQUIRED_KPI_COLUMNS = {
    "units_produced",
    "units_defective",
    "downtime_minutes",
    "operator_count",
}


def validate_required_columns(df: DataFrame, required: set, context: str) -> None:
    """Raise ValueError if any required columns are missing from *df*."""
    missing = required - set(df.columns)
    if missing:
        msg = f"[{context}] Missing required columns: {sorted(missing)}"
        logger.error(msg)
        raise ValueError(msg)
    logger.info("[%s] Column validation passed – all required columns present.", context)


def coerce_numeric_columns(df: DataFrame, cols: list) -> DataFrame:
    """Cast columns to DoubleType, replacing non-numeric values with NULL."""
    for c in cols:
        if c in df.columns:
            df = df.withColumn(c, F.col(c).cast(T.DoubleType()))
    return df


def coerce_date_column(df: DataFrame, col_name: str, fmt: str = "yyyy-MM-dd") -> DataFrame:
    """Parse a string date column to DateType; falls back to to_date heuristics."""
    if col_name in df.columns:
        df = df.withColumn(col_name, F.to_date(F.col(col_name), fmt))
    return df

# COMMAND ----------

# ---------------------------------------------------------------------------
# Section 1 – Raw CSV ingestion from UC Volume
# ---------------------------------------------------------------------------

@dlt.table(
    name=f"raw_{TARGET_TABLE}",
    comment="Raw CSV ingestion from Unity Catalog landing volume – agg_plant_shift_monthly",
    table_properties={
        "quality":        "bronze",
        "pipeline_env":   PIPELINE_ENV,
        "source_path":    FULL_SOURCE_PATH,
        "ingested_by":    "gold_agg_plant_shift_monthly",
    },
    partition_cols=["plant_id"],
)
@dlt.expect("non_null_plant_id",      "plant_id IS NOT NULL")
@dlt.expect("non_null_shift_id",      "shift_id IS NOT NULL")
@dlt.expect("non_null_production_date","production_date IS NOT NULL")
def raw_agg_plant_shift_monthly() -> DataFrame:
    """
    Read the source CSV from the Unity Catalog volume landing area.
    Attach source-file metadata for auditability (no input_file_name()).
    """
    logger.info("Reading raw CSV from: %s", FULL_SOURCE_PATH)

    raw_df = (
        spark.read
             .format("csv")
             .option("header", "true")
             .option("inferSchema", "false")   # keep everything as string; cast later
             .option("multiLine", "true")
             .option("escape", '"')
             .option("nullValue", "")
             .option("nanValue", "NaN")
             .load(FULL_SOURCE_PATH)
    )

    logger.info("Raw CSV row count (pre-validation): %d", raw_df.count())

    # Attach ingestion metadata
    raw_df = (
        raw_df
        .withColumn("_source_file_path", F.col("_metadata.file_path"))
        .withColumn("_ingested_at",       F.current_timestamp())
        .withColumn("_pipeline_env",      F.lit(PIPELINE_ENV))
    )

    return raw_df

# COMMAND ----------

# ---------------------------------------------------------------------------
# Section 2 – Cleansed & typed intermediate view
# ---------------------------------------------------------------------------

@dlt.view(
    name=f"cleansed_{TARGET_TABLE}",
    comment="Type-cast and NULL-handled view of the raw plant-shift-monthly data",
)
def cleansed_agg_plant_shift_monthly() -> DataFrame:
    """
    1. Read from the raw DLT table.
    2. Validate required columns exist.
    3. Coerce types; handle NULLs and negative values.
    4. Derive year_month partition key.
    """
    df = dlt.read(f"raw_{TARGET_TABLE}")

    validate_required_columns(df, REQUIRED_RAW_COLUMNS, "cleansed")

    # --- Type coercion -------------------------------------------------
    numeric_cols = [
        "units_produced",
        "units_defective",
        "downtime_minutes",
        "operator_count",
    ]
    df = coerce_numeric_columns(df, numeric_cols)
    df = coerce_date_column(df, "production_date")

    # --- NULL / edge-case handling -------------------------------------
    df = (
        df
        # Replace NULL or negative units with 0 to avoid skewing KPIs
        .withColumn("units_produced",
                    F.when(
                        F.col("units_produced").isNull() | (F.col("units_produced") < 0),
                        F.lit(0.0)
                    ).otherwise(F.col("units_produced")))
        .withColumn("units_defective",
                    F.when(
                        F.col("units_defective").isNull() | (F.col("units_defective") < 0),
                        F.lit(0.0)
                    ).otherwise(F.col("units_defective")))
        .withColumn("downtime_minutes",
                    F.when(
                        F.col("downtime_minutes").isNull() | (F.col("downtime_minutes") < 0),
                        F.lit(0.0)
                    ).otherwise(F.col("downtime_minutes")))
        .withColumn("operator_count",
                    F.when(
                        F.col("operator_count").isNull() | (F.col("operator_count") <= 0),
                        F.lit(1.0)   # guard divide-by-zero in KPI calcs
                    ).otherwise(F.col("operator_count")))
        # Cap defective at produced (business rule: defective ≤ produced)
        .withColumn("units_defective",
                    F.least(F.col("units_defective"), F.col("units_produced")))
    )

    # --- Derived temporal columns -------------------------------------
    df = (
        df
        .withColumn("year",       F.year("production_date").cast(T.IntegerType()))
        .withColumn("month",      F.month("production_date").cast(T.IntegerType()))
        .withColumn("year_month", F.date_format(F.col("production_date"), "yyyy-MM"))
    )

    # Drop rows where production_date could not be parsed (NULL after cast)
    df = df.filter(F.col("production_date").isNotNull())

    logger.info("Cleansed view built successfully.")
    return df

# COMMAND ----------

# ---------------------------------------------------------------------------
# KPI calculation helpers
# ---------------------------------------------------------------------------

def add_quality_rate(df: DataFrame) -> DataFrame:
    """quality_rate = (units_produced - units_defective) / units_produced * 100."""
    return df.withColumn(
        "quality_rate_pct",
        F.round(
            F.when(
                F.col("total_units_produced") > 0,
                (F.col("total_units_produced") - F.col("total_units_defective"))
                / F.col("total_units_produced") * 100.0
            ).otherwise(F.lit(None).cast(T.DoubleType())),
            4,
        )
    )


def add_defect_rate(df: DataFrame) -> DataFrame:
    """defect_rate = units_defective / units_produced * 100."""
    return df.withColumn(
        "defect_rate_pct",
        F.round(
            F.when(
                F.col("total_units_produced") > 0,
                F.col("total_units_defective") / F.col("total_units_produced") * 100.0
            ).otherwise(F.lit(None).cast(T.DoubleType())),
            4,
        )
    )


def add_productivity(df: DataFrame) -> DataFrame:
    """productivity = units_produced / operator_count (per operator per shift per month)."""
    return df.withColumn(
        "productivity_units_per_operator",
        F.round(
            F.when(
                F.col("total_operator_count") > 0,
                F.col("total_units_produced") / F.col("total_operator_count")
            ).otherwise(F.lit(None).cast(T.DoubleType())),
            4,
        )
    )


def add_downtime_per_unit(df: DataFrame) -> DataFrame:
    """downtime_per_unit = downtime_minutes / units_produced."""
    return df.withColumn(
        "downtime_minutes_per_unit",
        F.round(
            F.when(
                F.col("total_units_produced") > 0,
                F.col("total_downtime_minutes") / F.col("total_units_produced")
            ).otherwise(F.lit(None).cast(T.DoubleType())),
            4,
        )
    )


def add_shift_contribution_pct(df: DataFrame) -> DataFrame:
    """
    shift_contribution_pct = shift's units_produced / plant's total units_produced
    for the same plant+year_month window.
    """
    plant_month_window = Window.partitionBy("plant_id", "year_month")
    df = df.withColumn(
        "shift_contribution_pct",
        F.round(
            F.when(
                F.sum("total_units_produced").over(plant_month_window) > 0,
                F.col("total_units_produced")
                / F.sum("total_units_produced").over(plant_month_window) * 100.0
            ).otherwise(F.lit(None).cast(T.DoubleType())),
            4,
        )
    )
    return df


def add_rolling_3m_avg_quality(df: DataFrame) -> DataFrame:
    """
    3-month rolling average of quality_rate_pct per plant+shift ordered by year_month.
    Uses rowsBetween window on dense-ranked month offset.
    """
    rank_window = (
        Window
        .partitionBy("plant_id", "shift_id")
        .orderBy("year_month")
        .rowsBetween(-2, 0)
    )
    df = df.withColumn(
        "rolling_3m_avg_quality_rate_pct",
        F.round(F.avg("quality_rate_pct").over(rank_window), 4),
    )
    return df

# COMMAND ----------

# ---------------------------------------------------------------------------
# Section 3 – Monthly aggregation (core business logic)
# ---------------------------------------------------------------------------

@dlt.view(
    name=f"agg_{TARGET_TABLE}_monthly_base",
    comment="Monthly aggregation of plant-shift metrics before KPI enrichment",
)
def agg_plant_shift_monthly_base() -> DataFrame:
    """
    Aggregate daily/shift-level records to plant + shift + year_month granularity.
    Business rules applied:
      - SUM numeric measures
      - COUNT distinct production days
      - FIRST plant_name / shift_name (assumed stable per ID)
    """
    df = dlt.read(f"cleansed_{TARGET_TABLE}")

    agg_df = (
        df
        .groupBy("plant_id", "plant_name", "shift_id", "shift_name", "year_month", "year", "month")
        .agg(
            F.sum("units_produced").alias("total_units_produced"),
            F.sum("units_defective").alias("total_units_defective"),
            F.sum("downtime_minutes").alias("total_downtime_minutes"),
            F.sum("operator_count").alias("total_operator_count"),
            F.countDistinct("production_date").alias("active_production_days"),
            F.min("production_date").alias("period_start_date"),
            F.max("production_date").alias("period_end_date"),
            F.count("*").alias("source_record_count"),
        )
    )

    logger.info("Monthly aggregation base view built.")
    return agg_df

# COMMAND ----------

# ---------------------------------------------------------------------------
# Section 4 – KPI enrichment view
# ---------------------------------------------------------------------------

@dlt.view(
    name=f"kpi_{TARGET_TABLE}",
    comment="KPI-enriched plant-shift-monthly view prior to final Gold write",
)
def kpi_agg_plant_shift_monthly() -> DataFrame:
    """
    Apply all KPI calculations and business rules to the aggregated base view.
    Each helper function adds one KPI column to maintain separation of concerns.
    """
    df = dlt.read(f"agg_{TARGET_TABLE}_monthly_base")

    # --- Core KPIs (order matters: quality_rate before rolling avg) ----
    df = add_quality_rate(df)
    df = add_defect_rate(df)
    df = add_productivity(df)
    df = add_downtime_per_unit(df)

    # --- Window-based KPIs -------------------------------------------
    df = add_shift_contribution_pct(df)
    df = add_rolling_3m_avg_quality(df)

    # --- Business rule: flag underperforming shifts -------------------
    # A shift is flagged if defect_rate_pct > 5 % OR downtime_per_unit > 2 min
    df = df.withColumn(
        "is_underperforming",
        (
            (F.col("defect_rate_pct") > 5.0) |
            (F.col("downtime_minutes_per_unit") > 2.0)
        ).cast(T.BooleanType())
    )

    # --- Audit columns ------------------------------------------------
    df = (
        df
        .withColumn("dlt_processed_at", F.current_timestamp())
        .withColumn("pipeline_env",      F.lit(PIPELINE_ENV))
    )

    logger.info("KPI enrichment view built.")
    return df

# COMMAND ----------

# ---------------------------------------------------------------------------
# Section 5 – Final Gold table
# ---------------------------------------------------------------------------

@dlt.table(
    name=TARGET_TABLE,
    comment=(
        "GOLD – Monthly aggregated plant-shift KPI reporting table. "
        "Partitioned by plant_id and year_month. "
        f"Target: {FULL_TARGET_NAME}"
    ),
    table_properties={
        "quality":                       "gold",
        "pipeline_env":                  PIPELINE_ENV,
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact":   "true",
        "delta.enableChangeDataFeed":       "true",
    },
    partition_cols=["plant_id", "year_month"],
    comment_on_columns={
        "plant_id":                        "Unique plant identifier",
        "plant_name":                      "Human-readable plant name",
        "shift_id":                        "Unique shift identifier",
        "shift_name":                      "Human-readable shift name",
        "year_month":                      "Aggregation period in yyyy-MM format",
        "year":                            "Calendar year",
        "month":                           "Calendar month number",
        "total_units_produced":            "Sum of units produced in the period",
        "total_units_defective":           "Sum of defective units in the period",
        "total_downtime_minutes":          "Sum of downtime minutes in the period",
        "total_operator_count":            "Sum of operator-shift-day headcount",
        "active_production_days":          "Count of distinct production dates",
        "period_start_date":               "Earliest production date in the month",
        "period_end_date":                 "Latest production date in the month",
        "source_record_count":             "Number of source rows aggregated",
        "quality_rate_pct":                "% of non-defective units produced",
        "defect_rate_pct":                 "% of defective units produced",
        "productivity_units_per_operator": "Units produced per operator",
        "downtime_minutes_per_unit":       "Downtime minutes per unit produced",
        "shift_contribution_pct":          "Shift share of plant monthly production",
        "rolling_3m_avg_quality_rate_pct": "3-month rolling average quality rate",
        "is_underperforming":              "Flag: defect > 5% or downtime/unit > 2 min",
        "dlt_processed_at":                "Timestamp when DLT pipeline wrote this row",
        "pipeline_env":                    "Environment tag (production / staging / dev)",
    },
)
@dlt.expect_or_drop("valid_plant_id",           "plant_id IS NOT NULL")
@dlt.expect_or_drop("valid_shift_id",           "shift_id IS NOT NULL")
@dlt.expect_or_drop("valid_year_month",         "year_month IS NOT NULL")
@dlt.expect_or_drop("positive_units_produced",  "total_units_produced >= 0")
@dlt.expect_or_drop("positive_downtime",        "total_downtime_minutes >= 0")
@dlt.expect("quality_rate_in_range",            "quality_rate_pct BETWEEN 0 AND 100")
@dlt.expect("defect_rate_in_range",             "defect_rate_pct BETWEEN 0 AND 100")
@dlt.expect("defective_le_produced",
            "total_units_defective <= total_units_produced")
def gold_agg_plant_shift_monthly() -> DataFrame:
    """
    Final Gold table: plant × shift × month reporting dataset.

    Transformation steps (preserved from ETL spec):
      1. Ingest raw CSV from UC landing volume         (raw_ table)
      2. Type-cast, NULL-handle, derive year_month     (cleansed_ view)
      3. Aggregate to plant+shift+month grain           (agg_*_base view)
      4. Compute quality, defect, productivity KPIs    (kpi_ view)
      5. Write partitioned Gold Delta table             (this function)
    """
    df = dlt.read(f"kpi_{TARGET_TABLE}")

    # Final column ordering for readability in downstream BI tools
    ordered_cols = [
        # Dimensions
        "plant_id", "plant_name", "shift_id", "shift_name",
        "year_month", "year", "month",
        # Additive measures
        "total_units_produced", "total_units_defective",
        "total_downtime_minutes", "total_operator_count",
        "active_production_days", "period_start_date", "period_end_date",
        "source_record_count",
        # KPIs
        "quality_rate_pct", "defect_rate_pct",
        "productivity_units_per_operator", "downtime_minutes_per_unit",
        "shift_contribution_pct", "rolling_3m_avg_quality_rate_pct",
        # Flags
        "is_underperforming",
        # Audit
        "dlt_processed_at", "pipeline_env",
    ]

    # Only select columns that are actually present (defensive guard)
    present_cols = [c for c in ordered_cols if c in df.columns]
    extra_cols   = [c for c in df.columns if c not in ordered_cols]
    if extra_cols:
        logger.warning("Unexpected columns found and appended: %s", extra_cols)

    final_df = df.select(present_cols + extra_cols)

    logger.info(
        "Gold table '%s' ready. Schema: %s",
        FULL_TARGET_NAME,
        final_df.schema.simpleString(),
    )
    return final_df