# Databricks notebook source
# Landing notebook — copy source file(s) into UC Volume before DLT pipeline
# Table: raw_quality_inspections

# COMMAND ----------
dbutils.widgets.text("source_s3_path", "s3://maf-artefacts-dev/uploads/296c2d09-70b2-4253-8b95-b323228b19b6/raw_quality_inspections.csv", "Source S3 path")
dbutils.widgets.text("landing_path", "/Volumes/manufacturing_catalog/default/landing/raw_quality_inspections/", "UC Volume landing path (auto-populated from catalog)")

# COMMAND ----------
source   = dbutils.widgets.get("source_s3_path")
dest_dir = dbutils.widgets.get("landing_path")

if not source:
    raise ValueError("source_s3_path widget is required")

# Create the landing directory explicitly, then copy the file INTO it by
# name. Copying a single file straight to a trailing-slash path that doesn't
# already exist as a real directory can create the destination AS A FILE
# instead of a directory containing the file -- Auto Loader's .load() on
# that same path then fails with "... is not a directory". This only shows
# up the FIRST time a given table's landing path is used (once the directory
# exists, later copies into it work fine), which is why it can pass for
# some tables and fail for others in the same run.
try:
    dbutils.fs.mkdirs(dest_dir)
except Exception as e:
    # A run from before this fix existed can have already left a plain FILE
    # sitting at this exact path (see above) -- mkdirs correctly refuses to
    # create a directory where a file already exists. Self-heal by removing
    # that leftover file and retrying, instead of requiring a one-off manual
    # dbutils.fs.rm before every re-run. Anything else is a real error.
    if "FileAlreadyExistsException" in str(e) or "is a file" in str(e):
        print(f"{dest_dir} already exists as a file (leftover from an older run) — removing it.")
        dbutils.fs.rm(dest_dir, recurse=True)
        dbutils.fs.mkdirs(dest_dir)
    else:
        raise

source_filename = source.rstrip("/").split("/")[-1]
dest = dest_dir.rstrip("/") + "/" + source_filename

print(f"Copying {source} → {dest}")
dbutils.fs.cp(source, dest, recurse=True)
print("Landing complete.")
