@echo off
REM ============================================================
REM Apexon DMA - Catalog Setup Script (Windows)
REM Engagement: eng-f2ba51dd
REM
REM PREREQUISITES:
REM   - Databricks CLI v0.200+ installed and authenticated
REM   - At least one SQL Warehouse running in your workspace
REM   - Run:  databricks configure   (if not yet authenticated)
REM
REM USAGE:
REM   setup_catalog.cmd
REM ============================================================

setlocal enabledelayedexpansion

REM -- PARAMETERS - edit these if needed --
set "CATALOG_NAME=manufacturing_catalog"
set "PROFILE=DEFAULT"
set "S3_LOCATION="

echo.
echo ==  Setting up Unity Catalog: %CATALOG_NAME%
echo     Profile: %PROFILE%
echo.

if "%S3_LOCATION%"=="" (
    echo     S3_LOCATION not set.
    echo     Please edit setup_catalog.cmd and set S3_LOCATION at the top.
    echo     Example: s3://your-bucket/unity-catalog/metastore-id/manufacturing_catalog
    exit /b 1
)
echo     Using S3_LOCATION: %S3_LOCATION%
echo.

REM -- Find SQL Warehouse --
echo     Looking for a SQL Warehouse...
set "WAREHOUSE_ID="
for /f "delims=" %%i in ('databricks warehouses list --profile "%PROFILE%" --output json 2^>nul ^| python -c "import json,sys;d=json.load(sys.stdin);whs=d if isinstance(d,list) else d.get('warehouses',[]);r=[w for w in whs if w.get('state') in ('RUNNING','STOPPED')];print(r[0]['id'] if r else '')" 2^>nul') do set "WAREHOUSE_ID=%%i"

if "%WAREHOUSE_ID%"=="" (
    echo.
    echo     WARNING: No SQL Warehouse found.
    echo     Please run setup_catalog.sql manually in Databricks SQL Editor.
    exit /b 1
)
echo     Using warehouse: %WAREHOUSE_ID%
echo.

REM -- Create catalog and schemas --
call :run_sql "CREATE CATALOG IF NOT EXISTS %CATALOG_NAME% MANAGED LOCATION '%S3_LOCATION%'"
call :run_sql "CREATE SCHEMA IF NOT EXISTS %CATALOG_NAME%.bronze"
call :run_sql "CREATE SCHEMA IF NOT EXISTS %CATALOG_NAME%.silver"
call :run_sql "CREATE SCHEMA IF NOT EXISTS %CATALOG_NAME%.gold"
call :run_sql "CREATE SCHEMA IF NOT EXISTS %CATALOG_NAME%.default"
call :run_sql "CREATE VOLUME IF NOT EXISTS %CATALOG_NAME%.default.landing"
call :run_sql "CREATE VOLUME IF NOT EXISTS %CATALOG_NAME%.default.schemas"

echo.
echo ==  Catalog setup complete!
echo     Catalog  : %CATALOG_NAME%
echo     Location : %S3_LOCATION%
echo     Schemas  : bronze, silver, gold, default
echo     Volumes  : default.landing  (source data landing zone)
echo               default.schemas  (AutoLoader schemaLocation)
echo.
echo Next steps:
echo   deploy_all.cmd   -- validates + deploys every generated bundle automatically
echo   See README.md Step 2 for the exact "databricks bundle run" command per stage
exit /b 0

:run_sql
echo     %~1
databricks api post /api/2.0/sql/statements --profile "%PROFILE%" --json "{\"statement\": \"%~1\", \"warehouse_id\": \"%WAREHOUSE_ID%\", \"wait_timeout\": \"50s\"}" >nul 2>&1
if %errorlevel% equ 0 (
    echo       OK
) else (
    echo       WARNING: Failed - run manually in SQL Editor
)
exit /b 0
