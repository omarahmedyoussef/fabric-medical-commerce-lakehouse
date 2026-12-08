# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "d42233e1-afde-44fb-aafc-33c0024c2ec5",
# META       "default_lakehouse_name": "LH_Bronze",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# MARKDOWN ********************

# # NB_01 Bronze: incremental ingest
# Reads only the landing folders newer than the Bronze watermark for one source, keeps every value as raw text, stamps lineage columns and appends to `brz_<source>`.

# CELL ********************

%run NB_Framework

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# PARAMETERS CELL ********************

source_name = "orders"
landing_root = "Files/landing"
bronze_db = "LH_Bronze"
run_id = ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

run_id = new_run_id(run_id)
started = datetime.now(timezone.utc).replace(tzinfo=None)
cfg = load_source_config(bronze_db, source_name)
wm = get_watermark(bronze_db, "bronze", source_name, "")

folders = [f for f in list_dirs(f"{landing_root}/{source_name}")
           if f.startswith("ingest_date=") and f.split("=", 1)[1] > wm]
if not folders:
    log_run(bronze_db, run_id, "bronze", source_name, "no_new_data", started_at=started)
    notebookutils.notebook.exit(json.dumps({"source": source_name, "rows": 0}))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

paths = [f"{landing_root}/{source_name}/{f}" for f in folders]
if cfg["format"] == "json":
    raw = spark.read.option("primitivesAsString", "true").json(paths)
else:
    raw = spark.read.option("header", "true").option("inferSchema", "false").csv(paths)

bronze = (raw.select("*", F.col("_metadata.file_path").alias("_source_file"))
          .withColumn("_ingest_date", F.to_date(F.regexp_extract("_source_file", r"ingest_date=(\d{4}-\d{2}-\d{2})", 1)))
          .withColumn("_ingest_ts", F.current_timestamp())
          .withColumn("_batch_id", F.lit(run_id)))
rows = bronze.count()
(bronze.write.format("delta").mode("append").option("mergeSchema", "true")
 .saveAsTable(f"{bronze_db}.brz_{source_name}"))

set_watermark(bronze_db, "bronze", source_name, max(f.split("=", 1)[1] for f in folders))
log_run(bronze_db, run_id, "bronze", source_name, "succeeded", rows_in=rows, rows_ok=rows, started_at=started,
        message=f"folders={len(folders)}")
notebookutils.notebook.exit(json.dumps({"source": source_name, "rows": rows, "folders": len(folders)}))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
