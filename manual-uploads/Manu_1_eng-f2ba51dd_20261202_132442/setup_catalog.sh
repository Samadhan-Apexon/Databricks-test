#!/usr/bin/env bash
# ============================================================
# Apexon DMA — Catalog Setup Shell Script
# Engagement: eng-f2ba51dd
#
# PREREQUISITES:
#   - Databricks CLI v0.200+ installed and authenticated
#   - At least one SQL Warehouse running in your workspace
#   - Run:  databricks configure   (if not yet authenticated)
#
# TO CUSTOMISE:
#   1. Replace <metastore-id> in S3_LOCATION with your Unity Catalog metastore ID.
#      Find it: SELECT current_metastore() in a Databricks SQL query, or in the Account Console.
#   2. Ensure the S3 bucket is inside a registered Unity Catalog External Location.
#      To check: databricks external-locations list
#   3. Edit CATALOG_NAME or PROFILE if needed.
#
# USAGE:
#   chmod +x setup_catalog.sh
#   ./setup_catalog.sh
# ============================================================

set -euo pipefail

# ── PARAMETERS — edit these if needed ───────────────────────
CATALOG_NAME="manufacturing_catalog"
PROFILE="DEFAULT"
WORKSPACE_HOST="https://dbc-6ac57fee-070b.cloud.databricks.com"  # Databricks workspace URL

# S3 managed-storage path for the Unity Catalog.
# Must be inside a registered External Location.
S3_LOCATION=""  # Auto-detected from External Locations; or set manually, e.g. s3://your-bucket/unity-catalog/<metastore-id>/manufacturing_catalog

echo "▶  Setting up Unity Catalog: $CATALOG_NAME"
echo "   Profile: $PROFILE"
echo ""

# ── Step 1: Auto-detect S3 External Location (if not set) ────
if [ -z "$S3_LOCATION" ]; then
  echo "   S3_LOCATION not set — auto-detecting from External Locations..."
  _EL_TMPFILE=$(mktemp)
  databricks external-locations list --profile "$PROFILE" --output json > "$_EL_TMPFILE" 2>/dev/null || true
  S3_LOCATION=$(python3 -c "
import json
with open('$_EL_TMPFILE') as _f:
    data = json.load(_f)
locs = data if isinstance(data, list) else data.get('external_locations', [])
uc_locs = [l for l in locs if 'unity-catalog' in l.get('url', '')]
chosen = uc_locs[0] if uc_locs else (locs[0] if locs else None)
if chosen:
    base = chosen['url'].rstrip('/')
    print(base + '/manufacturing_catalog')
else:
    print('')
" 2>/dev/null || true)
  rm -f "$_EL_TMPFILE"

  if [ -z "$S3_LOCATION" ]; then
    echo ""
    echo "⚠️  Could not auto-detect an External Location."
    echo "   Please set S3_LOCATION manually at the top of this script."
    echo "   To find registered External Locations:"
    echo "     databricks external-locations list"
    echo "   Or in SQL:"
    echo "     SELECT * FROM system.information_schema.external_locations;"
    exit 1
  fi

  echo "   Auto-detected S3_LOCATION: $S3_LOCATION"
else
  echo "   Using configured S3_LOCATION: $S3_LOCATION"
fi
echo ""

# ── Step 2: Find first available SQL Warehouse ───────────────
echo "   Looking for a SQL Warehouse..."
_WH_TMPFILE=$(mktemp)
databricks warehouses list --profile "$PROFILE" --output json > "$_WH_TMPFILE" 2>/dev/null || true
WAREHOUSE_ID=$(python3 -c "
import json
with open('$_WH_TMPFILE') as _f:
    data = json.load(_f)
whs = data if isinstance(data, list) else data.get('warehouses', [])
running = [w for w in whs if w.get('state') in ('RUNNING', 'STOPPED')]
print(running[0]['id'] if running else '')
" 2>/dev/null || true)
rm -f "$_WH_TMPFILE"

if [ -z "$WAREHOUSE_ID" ]; then
  echo ""
  echo "⚠️  No SQL Warehouse found or accessible."
  echo "   Please run setup_catalog.sql manually:"
  echo "   1. Open Databricks workspace → SQL Editor"
  echo "   2. Replace <S3_LOCATION> with: $S3_LOCATION"
  echo "   3. Paste and run setup_catalog.sql"
  exit 1
fi

echo "   Using warehouse: $WAREHOUSE_ID"
echo ""

# ── Helper: run a single SQL statement ───────────────────────
run_sql() {
  local STMT="$1"
  local LABEL="$2"
  echo "   $LABEL"
  RESULT=$(databricks api post /api/2.0/sql/statements \
    --profile "$PROFILE" \
    --json "{
      \"statement\": \"$STMT\",
      \"warehouse_id\": \"$WAREHOUSE_ID\",
      \"wait_timeout\": \"50s\"
    }" 2>&1)
  STATE=$(echo "$RESULT" | python3 -c \
    "import sys,json; d=json.load(sys.stdin); print(d.get('status',{}).get('state',''))" 2>/dev/null || true)
  if [[ "$STATE" == "SUCCEEDED" || "$STATE" == "PENDING" || "$STATE" == "RUNNING" ]]; then
    echo "      ✓ OK"
  else
    echo "      ⚠️  Failed (state: ${STATE:-unknown}) — run manually in SQL Editor"
  fi
}

# ── Step 3: Create catalog with managed storage location ─────
run_sql "CREATE CATALOG IF NOT EXISTS $CATALOG_NAME MANAGED LOCATION '$S3_LOCATION'" \
        "CREATE CATALOG IF NOT EXISTS $CATALOG_NAME MANAGED LOCATION '$S3_LOCATION'"

run_sql "CREATE SCHEMA IF NOT EXISTS $CATALOG_NAME.bronze" \
        "CREATE SCHEMA IF NOT EXISTS $CATALOG_NAME.bronze"

run_sql "CREATE SCHEMA IF NOT EXISTS $CATALOG_NAME.silver" \
        "CREATE SCHEMA IF NOT EXISTS $CATALOG_NAME.silver"

run_sql "CREATE SCHEMA IF NOT EXISTS $CATALOG_NAME.gold" \
        "CREATE SCHEMA IF NOT EXISTS $CATALOG_NAME.gold"

run_sql "CREATE SCHEMA IF NOT EXISTS $CATALOG_NAME.default" \
        "CREATE SCHEMA IF NOT EXISTS $CATALOG_NAME.default"

run_sql "CREATE VOLUME IF NOT EXISTS $CATALOG_NAME.default.landing" \
        "CREATE VOLUME IF NOT EXISTS $CATALOG_NAME.default.landing"

run_sql "CREATE VOLUME IF NOT EXISTS $CATALOG_NAME.default.schemas" \
        "CREATE VOLUME IF NOT EXISTS $CATALOG_NAME.default.schemas"

echo ""
echo "✅  Catalog setup complete!"
echo "   Catalog  : $CATALOG_NAME"
echo "   Location : $S3_LOCATION"
echo "   Schemas  : bronze | silver | gold | default"
echo "   Volumes  : default.landing  (source data landing zone)"
echo "              default.schemas  (AutoLoader schemaLocation)"
echo ""
echo "Next steps:"
echo "  ./deploy_all.sh   — validates + deploys every generated bundle automatically"
echo "  See README.md Step 2 for the exact 'databricks bundle run' command per stage"
