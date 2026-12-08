"""Unit tests for the shared medallion functions in NB_Framework."""
from datetime import datetime

from pyspark.sql import functions as F

T = lambda s: datetime.strptime(s, "%Y-%m-%d %H:%M")


def test_enforce_schema_flags_values_that_do_not_cast(fw, spark):
    df = spark.createDataFrame([("1", "2026-09-01T10:00:00"), ("x", "2026-13-45T99:99:00"), (None, None)], "qty string, ts string")
    out = fw["enforce_schema"](df, {"qty": "int", "ts": "timestamp"}).orderBy(F.col("qty").asc_nulls_last()).collect()
    errors = sorted(tuple(r["_dq_errors"]) for r in out)
    assert ("cast_qty_to_int", "cast_ts_to_timestamp") in errors
    assert errors.count(()) == 2  # a NULL is not a cast failure; rules decide on NULLs


def test_rules_treat_null_as_failure(fw, spark):
    df = spark.createDataFrame([(1,), (-1,), (None,)], "quantity int")
    out = fw["apply_rules"](df, [{"name": "positive_quantity", "expr": "quantity > 0"}]).collect()
    failed = {r["quantity"]: list(r["_dq_errors"]) for r in out}
    assert failed[1] == [] and failed[-1] == ["positive_quantity"] and failed[None] == ["positive_quantity"]


def test_deduplicate_keeps_latest_version(fw, spark):
    df = spark.createDataFrame([("O1", "placed", T("2026-09-01 10:00"), T("2026-09-02 00:00")),
                                ("O1", "delivered", T("2026-09-01 13:00"), T("2026-09-02 00:00")),
                                ("O2", "placed", T("2026-09-01 11:00"), T("2026-09-02 00:00"))],
                               "order_id string, status string, updated_at timestamp, _ingest_ts timestamp")
    out = {r["order_id"]: r["status"] for r in fw["deduplicate_latest"](df, ["order_id"], "updated_at").collect()}
    assert out == {"O1": "delivered", "O2": "placed"}


def test_scd1_merge_ignores_late_older_rows(fw, spark):
    t = f"{fw['DB']}.slv_orders"
    mk = lambda rows: spark.createDataFrame(rows, "order_id string, status string, updated_at timestamp")
    fw["merge_upsert"](mk([("O1", "dispatched", T("2026-09-01 12:00"))]), t, ["order_id"], "updated_at")
    fw["merge_upsert"](mk([("O1", "placed", T("2026-09-01 10:00")), ("O2", "placed", T("2026-09-01 11:00"))]),
                       t, ["order_id"], "updated_at")
    fw["merge_upsert"](mk([("O1", "delivered", T("2026-09-01 14:00"))]), t, ["order_id"], "updated_at")
    out = {r["order_id"]: r["status"] for r in spark.table(t).collect()}
    assert out == {"O1": "delivered", "O2": "placed"}


def test_scd2_keeps_history_and_is_idempotent(fw, spark):
    t = f"{fw['DB']}.slv_products"
    mk = lambda rows: spark.createDataFrame(rows, "product_id string, unit_price_sar double, brand string, updated_at timestamp")
    scd2 = lambda df: fw["scd2_merge"](df, t, ["product_id"], ["unit_price_sar"], "updated_at")
    scd2(mk([("P1", 10.0, "A", T("2026-08-01 00:00")), ("P2", 20.0, "B", T("2026-08-01 00:00"))]))
    scd2(mk([("P1", 12.0, "A", T("2026-09-05 00:05")), ("P2", 20.0, "B2", T("2026-09-05 00:05"))]))  # P2: untracked change
    scd2(mk([("P1", 12.0, "A", T("2026-09-05 00:05"))]))                                            # replay: no-op
    scd2(mk([("P1", 9.0, "A", T("2026-08-15 00:00"))]))                                             # older than current: ignored
    rows = spark.table(t).orderBy("product_id", "valid_from").collect()
    p1 = [(r["unit_price_sar"], r["is_current"], r["valid_to"]) for r in rows if r["product_id"] == "P1"]
    assert p1 == [(10.0, False, T("2026-09-05 00:05")), (12.0, True, None)]
    assert [r["is_current"] for r in rows if r["product_id"] == "P2"] == [True]
    assert spark.table(t).filter("is_current").groupBy("product_id").count().filter("count > 1").count() == 0


def test_point_in_time_join_picks_version_valid_at_event(fw, spark):
    dim = spark.createDataFrame([("P1", 101, T("2026-08-01 00:00"), T("2026-09-05 00:05")),
                                 ("P1", 102, T("2026-09-05 00:05"), None)],
                                "product_id string, product_sk bigint, valid_from timestamp, valid_to timestamp")
    fact = spark.createDataFrame([("L1", "P1", T("2026-09-04 18:00")), ("L2", "P1", T("2026-09-05 09:00")),
                                  ("L3", "P1", T("2026-07-01 09:00")), ("L4", "P404", T("2026-09-05 09:00"))],
                                 "line string, product_id string, order_ts timestamp")
    out = {r["line"]: r["product_sk"] for r in
           fw["point_in_time_join"](fact, dim, "product_id", "product_id", "order_ts", "product_sk").collect()}
    assert out == {"L1": 101, "L2": 102, "L3": 101, "L4": -1}


def test_watermarks_round_trip(fw):
    db = fw["DB"]
    assert fw["get_watermark"](db, "bronze", "orders", "none") == "none"
    fw["set_watermark"](db, "bronze", "orders", "2026-09-01")
    fw["set_watermark"](db, "bronze", "orders", "2026-09-02")
    assert fw["get_watermark"](db, "bronze", "orders") == "2026-09-02"
