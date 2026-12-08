# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "dd45bcde-46f5-4e35-82af-e8fdaf413c39",
# META       "default_lakehouse_name": "LH_Silver",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# MARKDOWN ********************

# # NB_02 Silver: conform, validate, historise
# For one source: enforce the schema contract, run the data-quality and referential rules, quarantine what fails (retrying late-arriving parents), de-duplicate to the latest version per key and MERGE into Silver as SCD1 or SCD2, as the metadata says.

# CELL ********************

%run NB_Framework

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# PARAMETERS CELL ********************

source_name = "orders"
bronze_db = "LH_Bronze"
silver_db = "LH_Silver"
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
wm = get_watermark(bronze_db, "silver", source_name, "1900-01-01 00:00:00")

brz = spark.table(f"{bronze_db}.brz_{source_name}")
raw_cols = [c for c in brz.columns if not c.startswith("_")]
new_rows = (brz.filter(F.col("_ingest_ts") > F.to_timestamp(F.lit(wm)))
            .select(*raw_cols, "_source_file", "_ingest_ts")
            .withColumn("_raw_json", F.to_json(F.struct(*raw_cols)))
            .withColumn("quarantine_id", F.lit(None).cast("string")))
batch_max = new_rows.agg(F.date_format(F.max("_ingest_ts"), "yyyy-MM-dd HH:mm:ss.SSSSSS")).first()[0]
retries = retry_candidates(silver_db, source_name, raw_cols)
batch = new_rows.unionByName(retries, allowMissingColumns=True)
if batch_max is None and retries.limit(1).count() == 0:
    log_run(bronze_db, run_id, "silver", source_name, "no_new_data", started_at=started)
    notebookutils.notebook.exit(json.dumps({"source": source_name, "rows": 0}))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

checked = apply_references(apply_rules(enforce_schema(batch, cfg["schema"]), cfg["rules"]),
                           cfg["references"], silver_db)
checked = checked.localCheckpoint(eager=True)  # freeze the batch before quarantine and Silver change
rows_in = checked.count()
q = write_quarantine(checked, silver_db, source_name, run_id)

keep = list(cfg["schema"].keys()) + ["_source_file", "_ingest_ts"]
valid = checked.filter(F.size("_dq_errors") == 0).select(*keep)
latest = deduplicate_latest(valid, cfg["keys"], cfg["watermark_column"])
target = f"{silver_db}.slv_{source_name}"
if cfg["history"] == "scd2":
    scd2_merge(latest, target, cfg["keys"], cfg["scd2_tracked"], cfg["watermark_column"])
else:
    merge_upsert(latest, target, cfg["keys"], cfg["watermark_column"])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

if batch_max is not None:
    set_watermark(bronze_db, "silver", source_name, batch_max)
rows_ok = checked.filter(F.size("_dq_errors") == 0).count()
log_run(bronze_db, run_id, "silver", source_name, "succeeded", rows_in=rows_in, rows_ok=rows_ok,
        rows_quarantined=q["quarantined"], started_at=started, message=f"resolved_from_quarantine={q['resolved']}")
notebookutils.notebook.exit(json.dumps({"source": source_name, "rows_in": rows_in, **q}))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
