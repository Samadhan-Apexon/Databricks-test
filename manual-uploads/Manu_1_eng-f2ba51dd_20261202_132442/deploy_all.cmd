@echo off
echo ==^> history/ -- validating and deploying...
cd history
databricks bundle validate
if errorlevel 1 exit /b 1
databricks bundle deploy --target dev
if errorlevel 1 exit /b 1
cd ..
echo.
echo ==^> transformation_pipeline/ -- validating and deploying...
cd transformation_pipeline
databricks bundle validate
if errorlevel 1 exit /b 1
databricks bundle deploy --target dev
if errorlevel 1 exit /b 1
cd ..
echo.
echo All bundles validated and deployed.
echo.
echo To run a stage, copy one of these commands (each is self-contained -- run from this directory, no need to cd first):
echo   cd history && databricks bundle run --target dev bronze_raw_machine_downtime_pipeline && cd ..
echo   cd history && databricks bundle run --target dev bronze_raw_machines_pipeline && cd ..
echo   cd history && databricks bundle run --target dev bronze_raw_operators_pipeline && cd ..
echo   cd history && databricks bundle run --target dev bronze_raw_plants_pipeline && cd ..
echo   cd history && databricks bundle run --target dev bronze_raw_production_runs_pipeline && cd ..
echo   cd history && databricks bundle run --target dev bronze_raw_quality_inspections_pipeline && cd ..
echo   cd history && databricks bundle run --target dev bronze_raw_work_orders_pipeline && cd ..
echo   cd transformation_pipeline && databricks bundle run --target dev silver_int_std_downtime_pipeline && cd ..
echo   cd transformation_pipeline && databricks bundle run --target dev silver_int_std_machine_pipeline && cd ..
echo   cd transformation_pipeline && databricks bundle run --target dev silver_int_std_operator_pipeline && cd ..
echo   cd transformation_pipeline && databricks bundle run --target dev silver_int_std_production_pipeline && cd ..
echo   cd transformation_pipeline && databricks bundle run --target dev silver_int_std_quality_pipeline && cd ..
echo   cd transformation_pipeline && databricks bundle run --target dev silver_int_std_work_order_pipeline && cd ..
echo   cd transformation_pipeline && databricks bundle run --target dev gold_agg_downtime_pareto_pipeline && cd ..
echo   cd transformation_pipeline && databricks bundle run --target dev gold_agg_oee_monthly_pipeline && cd ..
echo   cd transformation_pipeline && databricks bundle run --target dev gold_agg_plant_shift_monthly_pipeline && cd ..
echo   cd transformation_pipeline && databricks bundle run --target dev gold_agg_scrap_summary_pipeline && cd ..
