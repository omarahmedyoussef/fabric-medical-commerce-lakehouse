import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "generator"))
import generate_data  # noqa: E402


def test_generator_is_deterministic_and_lands_daily_folders(tmp_path):
    a, b = tmp_path / "a", tmp_path / "b"
    for out in (a, b):
        generate_data.main(["--out", str(out), "--days", "3", "--scale", "0.1", "--seed", "5"])
    for src in ["vendors", "products", "customers", "orders", "order_items", "deliveries"]:
        assert (a / src).exists(), src
    days = sorted(p.name for p in (a / "orders").iterdir())
    assert days == ["ingest_date=2026-09-01", "ingest_date=2026-09-02", "ingest_date=2026-09-03"]
    fa = (a / "orders" / days[0] / "part-0001.json").read_text()
    assert fa == (b / "orders" / days[0] / "part-0001.json").read_text()
    m = json.loads((a / "_manifest.json").read_text())
    assert m["orders"] > 0 and "defects" in m
