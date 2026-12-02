# Databricks notebook source
# *** WARNING: this auto-generated notebook has a SyntaxError and will NOT run as-is. ***
# unterminated string literal (detected at line 500) (<unknown>, line 500)
# Review and fix manually before deploying.

# *** WARNING: this auto-generated notebook has a SyntaxError and will NOT run as-is. ***
# unterminated string literal (detected at line 503) (<unknown>, line 503)
# Review and fix manually before deploying.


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
# Logging configuration
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger("gold_agg_scrap_summary")

# COMMAND ----------

# ---------------------------------------------------------------------------
# Widget / parameter definitions
# ---------------------------------------------------------------------------
dbutils.widgets.text("catalog",         "manufacturing_catalog", "Unity Catalog")
dbutils.widgets.text("schema",          "analytics",             "Target Schema")
dbutils.widgets.text("target_table",    "agg_scrap_summary",     "Target Table Name")
dbutils.widgets.text("uc_volume_path",  "/Volumes/manufacturing_catalog/default/landing", "UC Volume Path")
dbutils.widgets.text("pipeline_env",    "production",            "Pipeline Environment")
dbutils.widgets.text("partition_col",   "scrap_date",            "Partition Column")

CATALOG        = dbutils.widgets.get("catalog")
SCHEMA         = dbutils.widgets.get("schema")
TARGET_TABLE   = dbutils.widgets.get("target_table")
UC_VOLUME_PATH = dbutils.widgets.get("uc_volume_path")
PIPELINE_ENV   = dbutils.widgets.get("pipeline_env")
PARTITION_COL  = dbutils.widgets.get("partition_col")

FULLY_QUALIFIED_TARGET = f"{CATALOG}.{SCHEMA}.{TARGET_TABLE}"
SOURCE_CSV_PATH        = f"{UC_VOLUME_PATH}/{SCHEMA}/agg_scrap_summary.csv"

logger.info("Pipeline env        : %s", PIPELINE_ENV)
logger.info("Catalog             : %s", CATALOG)
logger.info("Schema              : %s", SCHEMA)
logger.info("Target table        : %s", FULLY_QUALIFIED_TARGET)
logger.info("Source CSV path     : %s", SOURCE_CSV_PATH)
logger.info("Partition column    : %s", PARTITION_COL)

# COMMAND ----------

# ---------------------------------------------------------------------------
# Schema definition — explicit schema prevents schema-on-read surprises
# ---------------------------------------------------------------------------
SOURCE_SCHEMA = T.StructType([
    T.StructField("work_order_id",        T.StringType(),    True),
    T.StructField("production_line",      T.StringType(),    True),
    T.StructField("product_code",         T.StringType(),    True),
    T.StructField("product_category",     T.StringType(),    True),
    T.StructField("scrap_date",           T.StringType(),    True),   # cast later
    T.StructField("shift",                T.StringType(),    True),
    T.StructField("scrap_reason_code",    T.StringType(),    True),
    T.StructField("scrap_reason_desc",    T.StringType(),    True),
    T.StructField("scrap_quantity",       T.DoubleType(),    True),
    T.StructField("total_quantity",       T.DoubleType(),    True),
    T.StructField("scrap_cost_usd",       T.DoubleType(),    True),
    T.StructField("machine_id",           T.StringType(),    True),
    T.StructField("operator_id",          T.StringType(),    True),
    T.StructField("plant_code",           T.StringType(),    True),
    T.StructField("region",               T.StringType(),    True),
])

# COMMAND ----------

# ---------------------------------------------------------------------------
# Helper: validate that required columns are present in a DataFrame
# ---------------------------------------------------------------------------
REQUIRED_COLUMNS = {
    "work_order_id",
    "production_line",
    "product_code",
    "scrap_date",
    "scrap_quantity",
    "total_quantity",
    "scrap_cost_usd",
    "plant_code",
}


def validate_required_columns(df: DataFrame, required: set) -> None:
    """Raise ValueError if any required column is absent from *df*."""
    missing = required - set(df.columns)
    if missing:
        raise ValueError(
            f"Source DataFrame is missing required columns: {sorted(missing)}"
        )
    logger.info("Column validation passed — all %d required columns present.", len(required))


# COMMAND ----------

# ---------------------------------------------------------------------------
# Helper: cast and clean raw source data
# ---------------------------------------------------------------------------
def cast_and_clean(df: DataFrame) -> DataFrame:
    """
    - Parse scrap_date string → DateType
    - Coerce numeric columns; replace negatives with NULL (business rule)
    - Upper-case key dimension columns for consistency
    - Drop rows where the primary business key is NULL
    """
    df = (
        df
        .withColumn("scrap_date",        F.to_date(F.col("scrap_date"), "yyyy-MM-dd"))
        .withColumn("scrap_quantity",     F.when(F.col("scrap_quantity")  < 0, F.lit(None)).otherwise(F.col("scrap_quantity")))
        .withColumn("total_quantity",     F.when(F.col("total_quantity")  < 0, F.lit(None)).otherwise(F.col("total_quantity")))
        .withColumn("scrap_cost_usd",     F.when(F.col("scrap_cost_usd") < 0, F.lit(None)).otherwise(F.col("scrap_cost_usd")))
        .withColumn("production_line",    F.upper(F.trim(F.col("production_line"))))
        .withColumn("product_code",       F.upper(F.trim(F.col("product_code"))))
        .withColumn("plant_code",         F.upper(F.trim(F.col("plant_code"))))
        .withColumn("region",             F.upper(F.trim(F.col("region"))))
        .withColumn("shift",              F.upper(F.trim(F.col("shift"))))
        .withColumn("scrap_reason_code",  F.upper(F.trim(F.col("scrap_reason_code"))))
        # Drop rows where primary business key columns are null
        .filter(
            F.col("work_order_id").isNotNull()
            & F.col("scrap_date").isNotNull()
            & F.col("plant_code").isNotNull()
        )
    )
    logger.info("cast_and_clean: schema and cleansing transformations applied.")
    return df


# COMMAND ----------

# ---------------------------------------------------------------------------
# Helper: derive KPI columns
# ---------------------------------------------------------------------------
def apply_kpis(df: DataFrame) -> DataFrame:
    """
    Business KPIs computed at the row level before aggregation:

    1. scrap_rate        — scrap_quantity / total_quantity  (NULL-safe)
    2. cost_per_unit     — scrap_cost_usd / scrap_quantity  (NULL-safe, guard /0)
    3. scrap_severity    — categorical flag (HIGH / MEDIUM / LOW) based on scrap_rate
    4. fiscal_year       — derived from scrap_date (Apr–Mar fiscal year convention)
    5. fiscal_quarter    — Q1–Q4 within the fiscal year
    6. week_of_year      — ISO week number for trending
    """
    df = (
        df
        # --- KPI 1: scrap rate ---
        .withColumn(
            "scrap_rate",
            F.when(
                (F.col("total_quantity").isNotNull()) & (F.col("total_quantity") > 0),
                F.round(F.col("scrap_quantity") / F.col("total_quantity"), 6),
            ).otherwise(F.lit(None).cast(T.DoubleType())),
        )
        # --- KPI 2: cost per scrapped unit ---
        .withColumn(
            "cost_per_unit_usd",
            F.when(
                (F.col("scrap_quantity").isNotNull()) & (F.col("scrap_quantity") > 0),
                F.round(F.col("scrap_cost_usd") / F.col("scrap_quantity"), 4),
            ).otherwise(F.lit(None).cast(T.DoubleType())),
        )
        # --- KPI 3: scrap severity band ---
        .withColumn(
            "scrap_severity",
            F.when(F.col("scrap_rate") >= 0.10, F.lit("HIGH"))
             .when(F.col("scrap_rate") >= 0.05, F.lit("MEDIUM"))
             .when(F.col("scrap_rate").isNotNull(),  F.lit("LOW"))
             .otherwise(F.lit("UNKNOWN")),
        )
        # --- KPI 4: fiscal year (Apr start) ---
        .withColumn(
            "fiscal_year",
            F.when(
                F.month(F.col("scrap_date")) >= 4,
                F.year(F.col("scrap_date")),
            ).otherwise(F.year(F.col("scrap_date")) - 1),
        )
        # --- KPI 5: fiscal quarter ---
        .withColumn(
            "fiscal_quarter",
            F.when(F.month(F.col("scrap_date")).isin(4,  5,  6),  F.lit("Q1"))
             .when(F.month(F.col("scrap_date")).isin(7,  8,  9),  F.lit("Q2"))
             .when(F.month(F.col("scrap_date")).isin(10, 11, 12), F.lit("Q3"))
             .otherwise(F.lit("Q4")),
        )
        # --- KPI 6: ISO week ---
        .withColumn("week_of_year", F.weekofyear(F.col("scrap_date")))
    )
    logger.info("apply_kpis: KPI columns derived successfully.")
    return df


# COMMAND ----------

# ---------------------------------------------------------------------------
# Helper: aggregate to reporting grain
# ---------------------------------------------------------------------------
def aggregate_to_reporting_grain(df: DataFrame) -> DataFrame:
    """
    Aggregate to grain:
        plant_code | production_line | product_code | product_category |
        scrap_date | shift | scrap_reason_code | scrap_severity |
        fiscal_year | fiscal_quarter | week_of_year | region

    Metrics:
      - total_scrap_qty      SUM
      - total_production_qty SUM
      - total_scrap_cost_usd SUM
      - avg_scrap_rate        AVG
      - max_scrap_rate        MAX
      - work_order_count     COUNT DISTINCT
      - machine_count        COUNT DISTINCT
      - operator_count       COUNT DISTINCT
    """
    GROUP_KEYS = [
        "plant_code",
        "production_line",
        "product_code",
        "product_category",
        "scrap_date",
        "shift",
        "scrap_reason_code",
        "scrap_reason_desc",
        "scrap_severity",
        "fiscal_year",
        "fiscal_quarter",
        "week_of_year",
        "region",
    ]

    agg_df = (
        df.groupBy(GROUP_KEYS)
        .agg(
            F.sum("scrap_quantity")          .alias("total_scrap_qty"),
            F.sum("total_quantity")          .alias("total_production_qty"),
            F.sum("scrap_cost_usd")          .alias("total_scrap_cost_usd"),
            F.round(F.avg("scrap_rate"), 6)  .alias("avg_scrap_rate"),
            F.round(F.max("scrap_rate"), 6)  .alias("max_scrap_rate"),
            F.round(F.avg("cost_per_unit_usd"), 4).alias("avg_cost_per_unit_usd"),
            F.countDistinct("work_order_id") .alias("work_order_count"),
            F.countDistinct("machine_id")    .alias("machine_count"),
            F.countDistinct("operator_id")   .alias("operator_count"),
        )
    )

    # Re-compute rolled-up scrap_rate from aggregated totals (more accurate than avg of avgs)
    agg_df = agg_df.withColumn(
        "rolled_up_scrap_rate",
        F.when(
            (F.col("total_production_qty").isNotNull()) & (F.col("total_production_qty") > 0),
            F.round(F.col("total_scrap_qty") / F.col("total_production_qty"), 6),
        ).otherwise(F.lit(None).cast(T.DoubleType())),
    )

    logger.info("aggregate_to_reporting_grain: aggregation complete.")
    return agg_df


# COMMAND ----------

# ---------------------------------------------------------------------------
# Helper: add audit / lineage columns
# ---------------------------------------------------------------------------
def add_audit_columns(df: DataFrame, source_path: str) -> DataFrame:
    """Append pipeline audit metadata to every row."""
    return (
        df
        .withColumn("dlt_pipeline_env",   F.lit(PIPELINE_ENV))
        .withColumn("dlt_load_timestamp", F.current_timestamp())
        .withColumn("dlt_source_path",    F.lit(source_path))
    )


# COMMAND ----------

# ---------------------------------------------------------------------------
# DLT source: raw CSV ingestion from UC Volume
# ---------------------------------------------------------------------------
@dlt.table(
    name=f"bronze_agg_scrap_summary_raw",
    comment="Raw CSV ingestion of agg_scrap_summary from UC Volume landing area.",
    table_properties={
        "quality":                  "bronze",
        "pipelines.autoOptimize.managed": "true",
    },
)
def bronze_agg_scrap_summary_raw() -> DataFrame:
    logger.info("Reading source CSV from: %s", SOURCE_CSV_PATH)
    try:
        raw_df = (
            spark.read.format("csv")
            .option("header",          "true")
            .option("inferSchema",     "false")
            .option("enforceSchema",   "true")
            .option("nullValue",       "")
            .option("emptyValue",      "")
            .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
            .schema(SOURCE_SCHEMA)
            .load(SOURCE_CSV_PATH)
            .withColumn("_source_file_path", F.col("_metadata.file_path"))
        )
        logger.info("Source CSV loaded successfully.")
        return raw_df
    except Exception as exc:
        logger.error("Failed to read source CSV at '%s': %s", SOURCE_CSV_PATH, exc)
        raise


# COMMAND ----------

# ---------------------------------------------------------------------------
# DLT table: cleaned / cast Silver-equivalent staging layer
# ---------------------------------------------------------------------------
@dlt.table(
    name="silver_agg_scrap_summary_cleaned",
    comment="Cleaned and type-cast scrap summary records with KPIs derived.",
    table_properties={
        "quality":                        "silver",
        "pipelines.autoOptimize.managed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
    },
)
@dlt.expect("valid_scrap_date",        "scrap_date IS NOT NULL")
@dlt.expect("valid_plant_code",        "plant_code IS NOT NULL")
@dlt.expect("non_negative_scrap_qty",  "scrap_quantity >= 0 OR scrap_quantity IS NULL")
@dlt.expect("non_negative_total_qty",  "total_quantity >= 0 OR total_quantity IS NULL")
@dlt.expect("non_negative_scrap_cost", "scrap_cost_usd >= 0 OR scrap_cost_usd IS NULL")
@dlt.expect_or_drop("valid_work_order", "work_order_id IS NOT NULL")
def silver_agg_scrap_summary_cleaned() -> DataFrame:
    raw_df = dlt.read("bronze_agg_scrap_summary_raw")

    try:
        validate_required_columns(raw_df, REQUIRED_COLUMNS)
    except ValueError as ve:
        logger.error("Column validation failed: %s", ve)
        raise

    cleaned_df = cast_and_clean(raw_df)
    kpi_df     = apply_kpis(cleaned_df)

    logger.info(
        "silver_agg_scrap_summary_cleaned: transformation pipeline applied successfully."
    )
    return kpi_df


# COMMAND ----------

# ---------------------------------------------------------------------------
# DLT GOLD table: final aggregated reporting dataset
# ---------------------------------------------------------------------------
@dlt.table(
    name=TARGET_TABLE,
    comment=(
        "GOLD aggregated scrap summary reporting table. "
        "Contains KPIs and business metrics partitioned by scrap_date. "
        f"Target: {FULLY_QUALIFIED_TARGET}"
    ),
    partition_cols=[PARTITION_COL],
    table_properties={
        "quality":                            "gold",
        "pipelines.autoOptimize.managed":     "true",
        "delta.autoOptimize.optimizeWrite":   "true",
        "delta.autoOptimize.autoCompact":     "true",
        "delta.enableChangeDataFeed":         "true",
        "classification":                     "reporting",
        "owner":                              "data_engineering",
        "layer":                              "gold",
    },
    path=None,   # managed Unity Catalog table; path resolved by catalog/schema
)
@dlt.expect("valid_scrap_date_gold",         "scrap_date IS NOT NULL")
@dlt.expect("valid_plant_code_gold",         "plant_code IS NOT NULL")
@dlt.expect("non_negative_total_scrap_qty",  "total_scrap_qty >= 0 OR total_scrap_qty IS NULL")
@dlt.expect("non_negative_total_cost",       "total_scrap_cost_usd >= 0 OR total_scrap_cost_usd IS NULL")
@dlt.expect("valid_scrap_rate_range",        "avg_scrap_rate BETWEEN 0 AND 1 OR avg_scrap_rate IS NULL")
@dlt.expect("valid_rolled_up_scrap_rate",    "rolled_up_scrap_rate BETWEEN 0 AND 1 OR rolled_up_scrap_rate IS NULL")
@dlt.expect_or_drop("valid_work_order_count","work_order_count > 0")
def gold_agg_scrap_summary() -> DataFrame:
    cleaned_df = dlt.read("silver_agg_scrap_summary_cleaned")

    # --- Section 1: Aggregate to reporting grain ---
    agg_df = aggregate_to_reporting_grain(cleaned_df)

    # --- Section 2: Business rule — flag plants with high scrap cost ---
    # Plants where total scrap cost in a day exceeds threshold are flagged
    SCRAP_COST_ALERT_THRESHOLD_USD = 50_000.0

    agg_df = agg_df.withColumn(
        "high_cost_alert_flag",
        F.when(
            F.col("total_scrap_cost_usd") >= SCRAP_COST_ALERT_THRESHOLD_USD,
            F.lit(True),
        ).otherwise(F.lit(False)),
    )

    # --- Section 3: Business rule — quality performance band per plant/line/day ---
    # Based on rolled_up_scrap_rate across the entire plant-line-day
    plant_line_day_window = Window.partitionBy(
        "plant_code", "production_line", "scrap_date"
    )

    agg_df = (
        agg_df
        .withColumn(
            "plant_line_day_total_scrap",
            F.sum("total_scrap_qty").over(plant_line_day_window),
        )
        .withColumn(
            "plant_line_day_total_production",
            F.sum("total_production_qty").over(plant_line_day_window),
        )
        .withColumn(
            "plant_line_day_scrap_rate",
            F.when(
                (F.col("plant_line_day_total_production").isNotNull())
                & (F.col("plant_line_day_total_production") > 0),
                F.round(
                    F.col("plant_line_day_total_scrap")
                    / F.col("plant_line_day_total_production"),
                    6,
                ),
            ).otherwise(F.lit(None).cast(T.DoubleType())),
        )
        .withColumn(
            "quality_performance_band",
            F.when(F.col("plant_line_day_scrap_rate") <  0.02, F.lit("EXCELLENT"))
             .when(F.col("plant_line_day_scrap_rate") <  0.05, F.lit("GOOD"))
             .when(F.col("plant_line_day_scrap_rate") <  0.10, F.lit("ACCEPTABLE"))
             .when(F.col("plant_line_day_scrap_rate").isNotNull(), F.lit("POOR"))
             .otherwise(F.lit("UNKNOWN")),
        )
    )

    # --- Section 4: Business rule — running cost rank within plant per fiscal year ---
    plant_fiscal_window = (
        Window
        .partitionBy("plant_code", "fiscal_year")
        .orderBy(F.col("total_scrap_cost_usd").desc())
    )

    agg_df = agg_df.withColumn(
        "cost_rank_in_plant_fiscal_year",
        F.rank().over(plant_fiscal_window),
    )

    # --- Section 5: Null-safe coalescing for display-safe reporting columns ---
    agg_df = (
        agg_df
        .withColumn("scrap_reason_code", F.coalesce(F.col("scrap_reason_code"), F.lit("UNKNOWN")))
        .withColumn("scrap_reason_desc", F.coalesce(F.col("scrap_reason_desc"), F.lit("Not Specified")))
        .withColumn("product_category",  F.coalesce(F.col("product_category"),  F.lit("UNCATEGORISED")))
        .withColumn("region",            F.coalesce(F.col("region"),             F.lit("UNKNOWN")))
        .withColumn("shift",             F.coalesce(F.col("shift"),              F.lit("UNKNOWN")))
    )

    # --- Section 6: Add audit / lineage columns ---
    final_df = add_audit_columns(agg_df, SOURCE_CSV_PATH)

    # --- Section 7: Select and order final column set for reporting consumers ---
    final_df = final_df.select(
        # Dimensions
        "plant_code",
        "region",
        "production_line",
        "product_code",
        "product_category",
        "scrap_date",
        "fiscal_year",
        "fiscal_quarter",
        "week_of_year",
        "shift",
        "scrap_reason_code",
        "scrap_reason_desc",
        "scrap_severity",
        "quality_performance_band",
        # Measures
        "total_scrap_qty",
        "total_production_qty",
        "total_scrap_cost_usd",
        "avg_scrap_rate",
        "max_scrap_rate",
        "rolled_up_scrap_rate",
        "avg_cost_per_unit_usd",
        "plant_line_day_scrap_rate",
        "plant_line_day_total_