# Pipeline Forge — Output README

**Generated:** 2026-12-02 13:32 UTC
**Engagement ID:** eng-f2ba51dd

---

## Summary

| Metric | Value |
|--------|-------|
| Total pipeline stages | 17 |
| Bundles generated | 17 |
| Bronze stages | 7 |
| Silver stages | 6 |
| Gold stages | 4 |
| Total catalog objects | 0 |
| Exact matches | 0 |
| Normalized matches | 0 |
| Manual resolutions | 0 |
| Unresolved objects | 0 (0.0%) |

---

## Output Structure

```
/home/bedrock_agentcore/.dma/outputs/pipeline_forge/Manu_1_eng-f2ba51dd_20261202_132442/
├── deploy_all.sh / .cmd        — Validates + deploys every bundle below in one command
├── setup_catalog.sql           — Unity Catalog setup SQL (catalog + schemas + volume)
├── setup_catalog.sh            — Shell script to run SQL via Databricks CLI
├── pipeline_forge_lineage.html — Lineage diagram
├── pipeline_manifest.xlsx      — Full manifest workbook (4 sheets)
├── catalog_mapping.json        — Raw catalog mapping data
├── rerun_audit.log             — Agent re-run audit entries
├── history/                       — one-time historical backfill — Bronze raw copy + Silver/Gold full-load bootstrap
│   ├── databricks.yml           — This bundle's own DAB configuration
│   ├── bundles/{bronze,silver,gold}/<stage_id>/  — notebook + YAML
│   ├── parameter_sets/
│   └── cluster_configs/
├── transformation_pipeline/                       — ongoing scheduled Bronze → Silver → Gold pipeline
│   ├── databricks.yml           — This bundle's own DAB configuration
│   ├── bundles/{bronze,silver,gold}/<stage_id>/  — notebook + YAML
│   ├── parameter_sets/
│   └── cluster_configs/
```

**Note:** there is no root-level `databricks.yml` — each directory above is its own
independent Databricks Asset Bundle. Run `./deploy_all.sh` (or `deploy_all.cmd`) from
here to validate+deploy all of them at once, or see Step 1 below to do it manually.

---

## File Guide — What Each File Does

**Per-stage files** (inside every `bundles/<layer>/<stage_id>/` folder — up to 3 files):

| File | Runs | What it does |
|------|------|--------------|
| `land_<table>.py` | 1st (Bronze stages only) | Copies the raw source (an S3/file path, or a JDBC table) into a Unity Catalog Volume, so the next notebook has a stable path to read from. Not present for Silver/Gold stages — they read from Delta tables, not raw source files. |
| `<table>__<layer>.py` | 2nd | The actual transformation notebook. **Bronze**: reads the UC Volume via Auto Loader, writes the first Delta table. **Silver**: reads the Bronze Delta table, applies the cleansing/casting/hashing logic from the architecture mapping, writes the Silver Delta table. **Gold**: reads one or more Silver tables, aggregates, writes the Gold Delta table. |
| `<table>__<layer>.yml` | Orchestrates both | The Databricks Asset Bundle resource definition — this is the file `databricks bundle deploy` actually reads. Wires the two notebooks above into one deployable unit: a **Job** with two chained tasks (`land_data` → `run_dlt`, via `depends_on`) for Delta Live Tables stages, or a single-task **Job** for plain PySpark stages (no DLT). |

**You never run the `.py` files directly** — `databricks bundle run --target dev <resource>` (from Step 1/2 below) triggers the whole `land → transform` chain via the `.yml`.

**Root-level files** (one bundle directory's worth, or the top level for a flat/greenfield layout):

| File | Purpose |
|------|---------|
| `databricks.yml` | This bundle's root config — `include:`s every stage's `.yml` above, defines `dev`/`staging`/`prod` targets. What `databricks bundle validate` actually validates. |
| `deploy_all.sh` / `.cmd` | Run from the output root (one level above any bundle directory) — `cd`s into each bundle, runs `validate` + `deploy` for it, so you never have to remember which directory to be in. Doesn't run any pipelines, only validates and deploys. |
| `setup_catalog.sql` / `.sh` / `.cmd` | Run **once, before anything else** — creates the Unity Catalog, its schemas, and the two Volumes (`default/landing`, `default/schemas`) every stage's notebooks depend on. `.sh`/`.cmd` auto-run the SQL via the Databricks CLI; the `.sql` is the same statements to paste into a SQL Editor manually. |
| `cluster_configs/recommended_clusters.yml` | Reference only — the compute sizing Pipeline Forge chose per layer; already baked into each stage's own `.yml`, nothing to run here. |
| `parameter_sets/<stage_id>.json` | Only present for stages flagged as reusable "generic candidates" — a parameter template if you want to run one notebook against multiple similar source tables. |
| `catalog_mapping.json` | Machine-readable source→target Unity Catalog path resolution data. |
| `pipeline_manifest.xlsx` | **Start here.** Human-readable 4-sheet workbook — full manifest, unresolved objects, lineage, summary — review before deploying anything. |
| `pipeline_forge_lineage.html` | Open in a browser — visual Bronze→Silver→Gold lineage diagram. |
| `rerun_audit.log` | Audit trail of prior re-runs for this engagement, if any. |

---

## Step 0 — Create Unity Catalog (run BEFORE deploying)

A Unity Catalog must exist in your Databricks workspace before the pipelines can deploy.
Files are provided to do this from your terminal:

| File | Purpose |
|------|---------|
| `setup_catalog.sql` | Parameterised SQL — creates catalog, schemas, and the AutoLoader volume |
| `setup_catalog.sh` | Shell script — runs the SQL via Databricks CLI (auto-detects S3 location) |

### S3 Managed Location (required for CREATE CATALOG)

Unity Catalog requires a managed storage location (S3 path) inside a registered
**External Location**. The shell script auto-detects this from your workspace, but
you can override it at the top of `setup_catalog.sh`:

```bash
# Leave empty "" to auto-detect, or set explicitly:
S3_LOCATION="s3://<your-bucket>/unity-catalog/<metastore-id>/manufacturing_catalog"
```

To find registered External Locations in your workspace:
```bash
databricks external-locations list
```
or in SQL:
```sql
SELECT * FROM system.information_schema.external_locations;
```

**Run the setup script:**
```bash
chmod +x setup_catalog.sh
./setup_catalog.sh
```

Or paste `setup_catalog.sql` directly into a Databricks SQL Editor (replace `<S3_LOCATION>` with your path).

---

## Step 1 & 2 — Validate, Deploy, and Run

**Fastest path:** run `./deploy_all.sh` (or `deploy_all.cmd` on Windows) from this
directory — it `cd`s into each bundle below, validates, and deploys it automatically,
so there's nothing to remember. The manual per-bundle steps are below if you want to
run them individually or understand what the script does.

### `history/`  —  one-time historical backfill — Bronze raw copy + Silver/Gold full-load bootstrap

Each bundle directory below has its **own** `databricks.yml` and is an independent
Databricks Asset Bundle — `cd` into it before running `bundle` commands; running
them from this README's directory will fail with "databricks.yml not found".

```bash
cd history
databricks bundle validate
databricks bundle deploy --target dev
# Bronze layer
databricks bundle run --target dev bronze_raw_machine_downtime_pipeline
databricks bundle run --target dev bronze_raw_machines_pipeline
databricks bundle run --target dev bronze_raw_operators_pipeline
databricks bundle run --target dev bronze_raw_plants_pipeline
databricks bundle run --target dev bronze_raw_production_runs_pipeline
databricks bundle run --target dev bronze_raw_quality_inspections_pipeline
databricks bundle run --target dev bronze_raw_work_orders_pipeline
cd ..
```

### `transformation_pipeline/`  —  ongoing scheduled Bronze → Silver → Gold pipeline

Each bundle directory below has its **own** `databricks.yml` and is an independent
Databricks Asset Bundle — `cd` into it before running `bundle` commands; running
them from this README's directory will fail with "databricks.yml not found".

```bash
cd transformation_pipeline
databricks bundle validate
databricks bundle deploy --target dev
# Silver layer
databricks bundle run --target dev silver_int_std_downtime_pipeline
databricks bundle run --target dev silver_int_std_machine_pipeline
databricks bundle run --target dev silver_int_std_operator_pipeline
databricks bundle run --target dev silver_int_std_production_pipeline
databricks bundle run --target dev silver_int_std_quality_pipeline
databricks bundle run --target dev silver_int_std_work_order_pipeline

# Gold layer
databricks bundle run --target dev gold_agg_downtime_pareto_pipeline
databricks bundle run --target dev gold_agg_oee_monthly_pipeline
databricks bundle run --target dev gold_agg_plant_shift_monthly_pipeline
databricks bundle run --target dev gold_agg_scrap_summary_pipeline
cd ..
```

## Step 3 — Verify

After all pipelines complete, run the verification queries in `setup_catalog.sql`
(uncomment the Step 4 block at the bottom of that file).

---

## Other Next Steps

- **Review UNRESOLVED objects** in the Unresolved Objects sheet of `pipeline_manifest.xlsx`
- **Validate notebooks** in each `<bundle-dir>/bundles/<layer>/<folder>/{table}__{layer}.py` (folder name = stage_id with extensions stripped)

---

*Generated by Apexon DMA Pipeline Forge (Phase 5)*
