# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# CELL ********************

# Medallion framework: shared, tested functions used by every layer notebook via %run.
import json
import uuid
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

TYPE_MAP = {
    "string": "string", "int": "int", "bigint": "bigint", "double": "double",
    "decimal": "decimal(18,2)", "timestamp": "timestamp", "date": "date", "boolean": "boolean",
}
UNKNOWN_SK = -1

try:  # Fabric-only optimisations; harmless elsewhere
    spark.conf.set("spark.sql.parquet.vorder.default", "true")
    spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")
except Exception:
    pass

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------- catalog & control tables ----------
def table_exists(name: str) -> bool:
    return spark.catalog.tableExists(name)


def list_dirs(path: str) -> list:
    """Folder names under a OneLake (or local) path, using notebookutils."""
    try:
        return sorted(f.name.rstrip("/") for f in notebookutils.fs.ls(path) if f.isDir)
    except Exception as e:  # path not created yet
        if "not found" in str(e).lower() or "does not exist" in str(e).lower() or isinstance(e, FileNotFoundError):
            return []
        raise


def get_watermark(ctl_db: str, layer: str, source: str, default: str = "") -> str:
    t = f"{ctl_db}.ctl_watermark"
    if not table_exists(t):
        return default
    rows = spark.table(t).filter((F.col("layer") == layer) & (F.col("source_name") == source)).collect()
    return rows[0]["watermark"] if rows else default


def set_watermark(ctl_db: str, layer: str, source: str, value: str) -> None:
    t = f"{ctl_db}.ctl_watermark"
    df = spark.createDataFrame([(layer, source, value)], "layer string, source_name string, watermark string") \
        .withColumn("updated_at", F.current_timestamp())
    if not table_exists(t):
        df.write.format("delta").saveAsTable(t)
        return
    (DeltaTable.forName(spark, t).alias("t")
     .merge(df.alias("s"), "t.layer = s.layer AND t.source_name = s.source_name")
     .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())


def log_run(ctl_db: str, run_id: str, layer: str, source: str, status: str, rows_in: int = 0,
            rows_ok: int = 0, rows_quarantined: int = 0, started_at=None, message: str = "") -> None:
    started_at = started_at or datetime.now(timezone.utc).replace(tzinfo=None)
    row = [(run_id, layer, source, status, int(rows_in), int(rows_ok), int(rows_quarantined),
            started_at, datetime.now(timezone.utc).replace(tzinfo=None), message[:2000])]
    schema = ("run_id string, layer string, source_name string, status string, rows_in long, rows_ok long, "
              "rows_quarantined long, started_at timestamp, ended_at timestamp, message string")
    spark.createDataFrame(row, schema).write.format("delta").mode("append").saveAsTable(f"{ctl_db}.ctl_run_log")


def load_source_config(ctl_db: str, source: str) -> dict:
    row = spark.table(f"{ctl_db}.ctl_sources").filter(F.col("source_name") == source).collect()
    if not row:
        raise ValueError(f"source '{source}' is not registered in {ctl_db}.ctl_sources")
    return json.loads(row[0]["config_json"])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------- Silver building blocks ----------
def enforce_schema(df: DataFrame, schema: dict) -> DataFrame:
    """Cast every contract column; a value that fails to cast becomes a DQ error, not a silent null."""
    errors = []
    for col, typ in schema.items():
        if col not in df.columns:
            df = df.withColumn(col, F.lit(None).cast("string"))
        raw = f"__raw_{col}"
        df = df.withColumn(raw, F.col(col).cast("string")).withColumn(col, F.col(col).cast(TYPE_MAP[typ]))
        errors.append(F.when(F.col(raw).isNotNull() & (F.trim(F.col(raw)) != "") & F.col(col).isNull(),
                             F.lit(f"cast_{col}_to_{typ}")))
    df = df.withColumn("_dq_errors", F.filter(F.array(*errors), lambda x: x.isNotNull()))
    return df.drop(*[f"__raw_{c}" for c in schema])


def apply_rules(df: DataFrame, rules: list) -> DataFrame:
    """Each rule is a Spark SQL boolean; NULL counts as a failure."""
    if "_dq_errors" not in df.columns:
        df = df.withColumn("_dq_errors", F.array().cast("array<string>"))
    checks = [F.when(~F.coalesce(F.expr(r["expr"]), F.lit(False)), F.lit(r["name"])) for r in rules]
    if checks:
        df = df.withColumn("_dq_errors", F.concat(F.col("_dq_errors"),
                                                  F.filter(F.array(*checks), lambda x: x.isNotNull())))
    return df


def apply_references(df: DataFrame, references: list, silver_db: str) -> DataFrame:
    """Referential integrity against Silver: unknown keys are quarantined, never loaded."""
    for i, ref in enumerate(references):
        target = f"{silver_db}.slv_{ref['source']}"
        flag = f"__ref_ok_{i}"
        if table_exists(target):
            keys = spark.table(target).select(F.col(ref["key"]).alias(f"__ref_key_{i}")).distinct() \
                .withColumn(flag, F.lit(True))
            df = df.join(keys, df[ref["column"]] == F.col(f"__ref_key_{i}"), "left").drop(f"__ref_key_{i}")
        else:
            df = df.withColumn(flag, F.lit(None).cast("boolean"))
        df = df.withColumn("_dq_errors", F.when(
            F.col(ref["column"]).isNotNull() & F.col(flag).isNull(),
            F.array_union(F.col("_dq_errors"), F.array(F.lit(f"fk_{ref['column']}_in_{ref['source']}")))
        ).otherwise(F.col("_dq_errors"))).drop(flag)
    return df



def deduplicate_latest(df: DataFrame, keys: list, order_col: str) -> DataFrame:
    w = Window.partitionBy(*keys).orderBy(F.col(order_col).desc_nulls_last(), F.col("_ingest_ts").desc())
    return df.withColumn("__rn", F.row_number().over(w)).filter("__rn = 1").drop("__rn")


MAX_RETRIES = 3
QUARANTINE_SCHEMA = ("quarantine_id string, source_name string, run_id string, record_json string, "
                     "failed_rules array<string>, retryable boolean, status string, retries int, "
                     "_source_file string, _ingest_ts timestamp, quarantined_at timestamp, resolved_at timestamp")


def ensure_quarantine(silver_db: str) -> str:
    t = f"{silver_db}.dq_quarantine"
    if not table_exists(t):
        spark.createDataFrame([], QUARANTINE_SCHEMA).write.format("delta").saveAsTable(t)
    return t


def retry_candidates(silver_db: str, source: str, raw_cols: list) -> DataFrame:
    """Rows that failed ONLY on foreign keys (late-arriving parents) are retried on later runs."""
    q = spark.table(ensure_quarantine(silver_db)).filter(
        (F.col("source_name") == source) & (F.col("status") == "open") & F.col("retryable"))
    schema = ", ".join(f"`{c}` string" for c in raw_cols)
    return q.select(F.from_json("record_json", schema).alias("r"), "record_json", "_source_file", "_ingest_ts",
                    "quarantine_id").select("r.*", F.col("record_json").alias("_raw_json"), "_source_file",
                                            "_ingest_ts", "quarantine_id")


def write_quarantine(checked: DataFrame, silver_db: str, source: str, run_id: str) -> dict:
    """New failures are appended; retried rows are resolved, or counted and expired after MAX_RETRIES."""
    t = ensure_quarantine(silver_db)
    retryable = F.forall("_dq_errors", lambda e: e.startswith("fk_"))
    new_bad = checked.filter(F.col("quarantine_id").isNull() & (F.size("_dq_errors") > 0)).select(
        F.expr("uuid()").alias("quarantine_id"), F.lit(source).alias("source_name"), F.lit(run_id).alias("run_id"),
        F.col("_raw_json").alias("record_json"), F.col("_dq_errors").alias("failed_rules"),
        retryable.alias("retryable"), F.lit("open").alias("status"), F.lit(0).alias("retries"),
        "_source_file", "_ingest_ts", F.current_timestamp().alias("quarantined_at"),
        F.lit(None).cast("timestamp").alias("resolved_at"))
    n_new = new_bad.count()
    if n_new:
        new_bad.write.format("delta").mode("append").saveAsTable(t)
    retried = checked.filter(F.col("quarantine_id").isNotNull()).select(
        "quarantine_id", (F.size("_dq_errors") == 0).alias("ok"))
    n_resolved = 0
    if retried.limit(1).count():
        n_resolved = retried.filter("ok").count()
        (DeltaTable.forName(spark, t).alias("t").merge(retried.alias("s"), "t.quarantine_id = s.quarantine_id")
         .whenMatchedUpdate(condition="s.ok", set={"status": "'resolved'", "resolved_at": "current_timestamp()"})
         .whenMatchedUpdate(set={"retries": "t.retries + 1",
                                 "status": f"CASE WHEN t.retries + 1 >= {MAX_RETRIES} THEN 'expired' ELSE 'open' END"})
         .execute())
    return {"quarantined": n_new, "resolved": n_resolved}


def merge_upsert(df: DataFrame, target: str, keys: list, order_col: str) -> None:
    """SCD1 upsert: insert new keys, update only when the incoming row is newer (late data cannot win)."""
    df = df.withColumn("_silver_ts", F.current_timestamp())
    if not table_exists(target):
        df.write.format("delta").saveAsTable(target)
        return
    cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    (DeltaTable.forName(spark, target).alias("t").merge(df.alias("s"), cond)
     .whenMatchedUpdateAll(condition=f"s.{order_col} > t.{order_col}")
     .whenNotMatchedInsertAll().execute())


def scd2_merge(df: DataFrame, target: str, keys: list, tracked: list, effective_col: str) -> None:
    """SCD Type 2: close the current version and insert a new one when a tracked attribute changes."""
    row_hash = F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("<null>")) for c in tracked]), 256)
    src = df.withColumn("_row_hash", row_hash).withColumn("_silver_ts", F.current_timestamp())
    if not table_exists(target):
        (src.withColumn("valid_from", F.col(effective_col)).withColumn("valid_to", F.lit(None).cast("timestamp"))
         .withColumn("is_current", F.lit(True)).write.format("delta").saveAsTable(target))
        return
    current = spark.table(target).filter("is_current")
    key_eq = " AND ".join(f"s.{k} = t.{k}" for k in keys)
    changed = (src.alias("s").join(current.alias("t"), F.expr(key_eq), "inner")
               .filter(F.expr(f"s._row_hash <> t._row_hash AND s.{effective_col} > t.valid_from"))
               .select("s.*"))
    merge_key = F.concat_ws("||", *[F.col(k).cast("string") for k in keys])
    staged = (changed.withColumn("_merge_key", F.lit(None).cast("string"))
              .unionByName(src.withColumn("_merge_key", merge_key)))
    t_key = "concat_ws('||', " + ", ".join(f"cast(t.{k} as string)" for k in keys) + ")"
    insert_values = {c: f"s.{c}" for c in src.columns}
    insert_values.update({"valid_from": f"s.{effective_col}", "valid_to": "CAST(NULL AS TIMESTAMP)", "is_current": "true"})
    (DeltaTable.forName(spark, target).alias("t")
     .merge(staged.alias("s"), f"{t_key} = s._merge_key AND t.is_current = true")
     .whenMatchedUpdate(condition=f"t._row_hash <> s._row_hash AND s.{effective_col} > t.valid_from",
                        set={"is_current": "false", "valid_to": f"s.{effective_col}"})
     .whenNotMatchedInsert(values=insert_values)
     .execute())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------- Gold helpers ----------
def build_dim_date(start: str = "2024-01-01", end: str = "2028-12-31") -> DataFrame:
    d = spark.sql(f"SELECT explode(sequence(to_date('{start}'), to_date('{end}'), interval 1 day)) AS date")
    return d.select(
        (F.year("date") * 10000 + F.month("date") * 100 + F.dayofmonth("date")).alias("date_key"),
        "date", F.year("date").alias("year"), F.quarter("date").alias("quarter"),
        F.month("date").alias("month"), F.date_format("date", "MMM").alias("month_name"),
        F.date_format("date", "yyyy-MM").alias("year_month"), F.dayofmonth("date").alias("day"),
        F.date_format("date", "EEEE").alias("weekday_name"),
        F.dayofweek("date").isin(6, 7).alias("is_weekend_ksa"))  # Fri/Sat weekend in KSA


def date_key(col) -> "Column":
    return (F.year(col) * 10000 + F.month(col) * 100 + F.dayofmonth(col)).cast("int")


def point_in_time_join(fact: DataFrame, dim: DataFrame, fact_key: str, dim_key: str, ts_col: str, sk_col: str) -> DataFrame:
    """Attach the SCD2 surrogate key valid at the event time; unmatched rows get the unknown member (-1)."""
    d = dim.select(F.col(dim_key).alias("__dk"), F.col("valid_from").alias("__vf"),
                   F.col("valid_to").alias("__vt"), F.col(sk_col).alias("__sk"))
    cond = ((fact[fact_key] == F.col("__dk")) & (fact[ts_col] >= F.col("__vf")) &
            (F.col("__vt").isNull() | (fact[ts_col] < F.col("__vt"))))
    # first version also covers events before its valid_from (early-arriving facts)
    first = (dim.groupBy(dim_key).agg(F.min_by(sk_col, "valid_from").alias("__first_sk"))
             .withColumnRenamed(dim_key, "__fk"))
    out = fact.join(d, cond, "left").join(first, fact[fact_key] == F.col("__fk"), "left")
    return (out.withColumn(sk_col, F.coalesce("__sk", "__first_sk", F.lit(UNKNOWN_SK)).cast("bigint"))
            .drop("__dk", "__vf", "__vt", "__sk", "__fk", "__first_sk"))


def merge_by_keys(df: DataFrame, target: str, keys: list) -> None:
    if not table_exists(target):
        df.write.format("delta").saveAsTable(target)
        return
    cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    (DeltaTable.forName(spark, target).alias("t").merge(df.alias("s"), cond)
     .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())


def new_run_id(run_id: str = "") -> str:
    return run_id or f"manual-{uuid.uuid4().hex[:12]}"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
