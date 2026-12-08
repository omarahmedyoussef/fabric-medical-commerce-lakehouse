"""End-to-end: run the real notebooks day by day, exactly in pipeline order.

The generator injects known defects and records them in _manifest.json; the
test proves each one was quarantined, that Silver is clean and de-duplicated,
that SCD2 history exists, that facts carry the product version valid at order
time, and that a re-run without new data changes nothing.
"""
import json
import os
import shutil
import sys
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from nbrunner import run_notebook

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "generator"))
import generate_data  # noqa: E402

DAYS = 4
DBS = ["LH_Bronze", "LH_Silver", "LH_Gold"]


def run_day(spark, landing, run_id):
    sources = [s["source_name"] for s in json.loads(run_notebook("NB_00_Control", spark, ctl_db="LH_Bronze"))]
    for s in sources:  # pipeline: ForEach (parallel) bronze
        run_notebook("NB_01_Bronze_Ingest", spark, source_name=s, landing_root=landing, run_id=run_id)
    for s in sources:  # pipeline: ForEach (sequential, FK order) silver
        run_notebook("NB_02_Silver_Conform", spark, source_name=s, run_id=run_id)
    return json.loads(run_notebook("NB_03_Gold_Star", spark, run_id=run_id))


@pytest.fixture(scope="module")
def lake(spark, tmp_path_factory):
    tmp = tmp_path_factory.mktemp("lake")
    feed, landing = tmp / "feed", tmp / "landing"
    generate_data.main(["--out", str(feed), "--days", str(DAYS), "--scale", "0.15", "--defect-rate", "0.03", "--seed", "11"])
    for db in DBS:
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")
        spark.sql(f"CREATE DATABASE {db}")
    sources = [d for d in os.listdir(feed) if not d.startswith("_")]
    days = sorted({d for s in sources for d in os.listdir(feed / s)})
    gold = []
    for i, day in enumerate(days):  # files arrive one day at a time, like a daily schedule
        for s in sources:
            if (feed / s / day).exists():
                shutil.copytree(feed / s / day, landing / s / day)
        gold.append(run_day(spark, str(landing), f"run-{i}"))
    run_day(spark, str(landing), "catch-up")  # one more run: late parents get retried
    return {"manifest": json.loads((feed / "_manifest.json").read_text()), "gold": gold, "landing": str(landing)}


def quarantined_keys(spark, source):
    q = spark.table("LH_Silver.dq_quarantine").filter(F.col("source_name") == source).collect()
    out = {}
    for r in q:
        rec = json.loads(r["record_json"])
        key = rec["order_id"] if source != "order_items" else f"{rec['order_id']}#{rec['line_no']}"
        out.setdefault(key, set()).update(r["failed_rules"])
    return out


def test_every_injected_defect_is_quarantined_with_the_right_rule(spark, lake):
    expected_rule = {
        ("orders", "null_customer_id"): "customer_id_not_null",
        ("orders", "bad_order_ts"): "cast_order_ts_to_timestamp",
        ("orders", "invalid_status"): "valid_status",
        ("order_items", "negative_quantity"): "positive_quantity",
        ("order_items", "unknown_product_id"): "fk_product_id_in_products",
        ("deliveries", "delivered_before_dispatch"): "delivered_after_dispatch",
    }
    checked = 0
    for (source, kind), rule in expected_rule.items():
        ids = lake["manifest"]["defects"].get(source, {}).get(kind, [])
        q = quarantined_keys(spark, source)
        for k in ids:
            key = k if isinstance(k, str) else f"{k[0]}#{k[1]}"
            assert rule in q.get(key, set()), f"{source}/{kind}: {key} not quarantined by {rule}"
            checked += 1
    assert checked >= 8, "the feed should contain enough injected defects to be meaningful"


def test_silver_is_clean_and_unique(spark, lake):
    keys = {"orders": ["order_id"], "order_items": ["order_id", "line_no"], "deliveries": ["order_id"], "vendors": ["vendor_id"]}
    for t, k in keys.items():
        df = spark.table(f"LH_Silver.slv_{t}")
        assert df.count() > 0
        assert df.groupBy(*k).count().filter("count > 1").count() == 0, f"duplicate keys in slv_{t}"
    o = spark.table("LH_Silver.slv_orders")
    assert o.filter("status NOT IN ('placed','dispatched','delivered','cancelled','returned') OR customer_id IS NULL").count() == 0
    assert spark.table("LH_Silver.slv_order_items").filter("quantity <= 0").count() == 0
    # no orphan lines in Silver
    assert spark.table("LH_Silver.slv_order_items").join(o, "order_id", "left_anti").count() == 0


def test_scd2_history_has_exactly_one_current_version(spark, lake):
    for t, k in [("products", "product_id"), ("customers", "customer_id")]:
        df = spark.table(f"LH_Silver.slv_{t}")
        assert df.filter("is_current").groupBy(k).count().filter("count > 1").count() == 0
    assert spark.table("LH_Silver.slv_products").filter("NOT is_current").count() > 0, "price changes should create history"


def test_fact_uses_product_version_valid_at_order_time(spark, lake):
    f = spark.table("LH_Gold.fact_sales")
    p = spark.table("LH_Gold.dim_product")
    assert f.count() == spark.table("LH_Silver.slv_order_items").count()
    assert f.filter("customer_sk = -1 OR product_sk = -1").count() == 0
    mism = f.join(p.select("product_sk", F.col("unit_price_sar").alias("dim_price")), "product_sk") \
        .filter(F.col("unit_price_sar") != F.col("dim_price")).count()
    assert mism == 0, f"{mism} fact lines priced with the wrong product version"
    assert f.filter("net_amount_sar <> gross_amount_sar - discount_sar").count() == 0


def test_delivery_fact_and_on_time_flag(spark, lake):
    d = spark.table("LH_Gold.fact_delivery")
    assert d.count() == spark.table("LH_Silver.slv_deliveries").count() > 0
    assert d.filter("is_on_time <> (delivered_ts <= promised_ts)").count() == 0
    assert d.filter("delivery_minutes < 0").count() == 0


def test_rerun_without_new_files_changes_nothing(spark, lake):
    before = {t: spark.table(t).count() for t in ["LH_Silver.slv_orders", "LH_Silver.slv_products",
                                                  "LH_Gold.fact_sales", "LH_Gold.fact_delivery"]}
    out = run_day(spark, lake["landing"], "rerun")
    after = {t: spark.table(t).count() for t in before}
    assert before == after
    assert out == {"fact_sales_rows": 0, "fact_delivery_rows": 0}


def test_run_log_records_every_layer(spark, lake):
    log = spark.table("LH_Bronze.ctl_run_log")
    assert {r["layer"] for r in log.select("layer").distinct().collect()} == {"bronze", "silver", "gold"}
    assert log.filter("status NOT IN ('succeeded', 'no_new_data')").count() == 0
    assert log.filter("layer = 'silver'").agg(F.sum("rows_quarantined")).first()[0] > 0
