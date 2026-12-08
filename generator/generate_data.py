"""Synthetic source-system feed for a KSA medical eCommerce platform.

Writes one folder per source per day, the way an upstream CDC export or a
Data Factory Copy activity would land files in OneLake:

    <out>/<source>/ingest_date=YYYY-MM-DD/part-0001.(json|csv)

Sources: vendors, products, customers (CSV, change rows) and orders,
order_items, deliveries (JSON lines, event rows). The feed is deliberately
"dirty" so the Silver layer has real work to do: exact duplicates, late status
updates for the same order, product price changes (SCD2), customers moving
city (SCD2), and a small rate of invalid records. Every injected defect is
listed in <out>/_manifest.json so tests can prove each one was quarantined.

Usage:
    python generator/generate_data.py --out ./landing --days 30 --scale 1.0
"""
from __future__ import annotations

import argparse
import csv
import json
import os
from datetime import datetime, timedelta

import numpy as np

CITIES = {
    "Riyadh": ("Central", 0.30), "Buraidah": ("Central", 0.04),
    "Jeddah": ("Western", 0.20), "Mecca": ("Western", 0.07),
    "Medina": ("Western", 0.06), "Taif": ("Western", 0.03),
    "Dammam": ("Eastern", 0.10), "Khobar": ("Eastern", 0.06),
    "Abha": ("Southern", 0.04), "Jazan": ("Southern", 0.03),
    "Tabuk": ("Northern", 0.04), "Hail": ("Northern", 0.03),
}
EXPRESS_CITIES = {"Riyadh", "Jeddah", "Dammam", "Khobar"}

# category, is_rx, is_cold_chain, price range (SAR), weight
CATEGORIES = [
    ("Prescription Medicines", True, False, (25, 450), 0.20),
    ("Chronic Care", True, False, (40, 600), 0.12),
    ("Cold-Chain Biologics", True, True, (120, 1800), 0.05),
    ("Diabetes Care", False, False, (35, 400), 0.08),
    ("OTC Pain & Cold", False, False, (8, 60), 0.18),
    ("Vitamins & Supplements", False, False, (20, 220), 0.14),
    ("Mother & Baby", False, False, (15, 300), 0.10),
    ("Medical Devices", False, False, (60, 1500), 0.05),
    ("Personal Care", False, False, (10, 180), 0.08),
]
BRANDS = ["Medora", "Salvia", "Nordal", "Hayat Pharma", "Zamil Health", "Curatek",
          "Biovance", "Rafeeq", "Tabeeb", "Wellora", "Najm Labs", "Shefa Care"]
GENERICS = ["Paracetamol", "Ibuprofen", "Metformin", "Amlodipine", "Atorvastatin",
            "Insulin Glargine", "Omeprazole", "Vitamin D3", "Omega-3", "Zinc",
            "Cetirizine", "Salbutamol", "Levothyroxine", "Losartan", "Folic Acid",
            "Glucose Strips", "BP Monitor", "Baby Formula", "Sunscreen", "Probiotic"]
FIRST = ["Mohammed", "Abdullah", "Fahad", "Khalid", "Saud", "Faisal", "Omar", "Yousef",
         "Sara", "Noura", "Reem", "Lama", "Haya", "Maha", "Aljawhara", "Dana", "Ahmed", "Ali"]
LAST = ["Al-Qahtani", "Al-Harbi", "Al-Otaibi", "Al-Ghamdi", "Al-Zahrani", "Al-Shehri",
        "Al-Dosari", "Al-Mutairi", "Al-Anazi", "Al-Shammari", "Al-Malki", "Al-Subaie"]
SEGMENTS = ["New", "Regular", "Chronic-Care Subscriber", "Corporate"]
CHANNELS = (["App", "Web", "WhatsApp"], [0.70, 0.25, 0.05])
PAYMENTS = (["Card", "Apple Pay", "Cash on Delivery", "BNPL"], [0.40, 0.30, 0.20, 0.10])


def ts(d: datetime) -> str:
    return d.strftime("%Y-%m-%dT%H:%M:%S")


class Feed:
    def __init__(self, out: str, start: datetime, days: int, scale: float, seed: int, defect_rate: float):
        self.out, self.start, self.days, self.scale = out, start, days, scale
        self.rng = np.random.default_rng(seed)
        self.defect_rate = defect_rate
        self.manifest: dict[str, dict[str, list]] = {}
        self.seq = {"order": 0, "customer": 0}

    # ---------- helpers ----------
    def defect(self, source: str, kind: str, key) -> None:
        self.manifest.setdefault(source, {}).setdefault(kind, []).append(key)

    def hit(self, mult: float = 1.0) -> bool:
        return self.rng.random() < self.defect_rate * mult

    def write(self, source: str, day: datetime, rows: list[dict], fmt: str) -> None:
        if not rows:
            return
        folder = os.path.join(self.out, source, f"ingest_date={day:%Y-%m-%d}")
        os.makedirs(folder, exist_ok=True)
        if fmt == "json":
            with open(os.path.join(folder, "part-0001.json"), "w", encoding="utf-8") as f:
                for r in rows:
                    f.write(json.dumps(r, ensure_ascii=False) + "\n")
        else:
            cols = list(rows[0].keys())
            with open(os.path.join(folder, "part-0001.csv"), "w", newline="", encoding="utf-8") as f:
                w = csv.DictWriter(f, fieldnames=cols)
                w.writeheader()
                w.writerows(rows)

    def with_duplicates(self, source: str, rows: list[dict], key_fn) -> list[dict]:
        out = list(rows)
        for r in rows:
            if self.hit(3):
                out.append(dict(r))
                self.defect(source, "exact_duplicate", key_fn(r))
        return out

    # ---------- master data ----------
    def build_master(self) -> None:
        rng = self.rng
        city_names = list(CITIES)
        city_w = np.array([CITIES[c][1] for c in city_names])
        self.city_names, self.city_w = city_names, city_w / city_w.sum()

        self.vendors = []
        n_vendors = max(12, int(45 * min(self.scale, 1.0)))
        for i in range(n_vendors):
            city = city_names[i % len(city_names)] if i < len(city_names) else rng.choice(city_names, p=self.city_w)
            self.vendors.append({
                "vendor_id": f"V{i + 1:03d}", "vendor_name": f"Shifa Pharmacy - {city} {i + 1:02d}",
                "city": city, "region": CITIES[city][0],
                "is_24h": str(bool(rng.random() < 0.3)).lower(),
                "updated_at": ts(self.start - timedelta(days=60)),
            })

        cat_w = np.array([c[4] for c in CATEGORIES])
        cat_w = cat_w / cat_w.sum()
        self.products = []
        n_products = max(60, int(600 * min(self.scale, 1.0)))
        for i in range(n_products):
            cat = CATEGORIES[rng.choice(len(CATEGORIES), p=cat_w)]
            lo, hi = cat[3]
            self.products.append({
                "product_id": f"P{i + 1:05d}",
                "product_name": f"{rng.choice(BRANDS)} {rng.choice(GENERICS)} {rng.choice([5, 10, 20, 50, 100, 500])}",
                "category": cat[0], "brand": str(rng.choice(BRANDS)),
                "is_rx": str(cat[1]).lower(), "is_cold_chain": str(cat[2]).lower(),
                "unit_price_sar": round(float(rng.uniform(lo, hi)), 2),
                "updated_at": ts(self.start - timedelta(days=30)),
            })
        self.prod_w = rng.pareto(1.2, len(self.products)) + 0.05
        self.prod_w = self.prod_w / self.prod_w.sum()
        self.customers: list[dict] = []

    def new_customer(self, when: datetime) -> dict:
        rng = self.rng
        self.seq["customer"] += 1
        city = str(rng.choice(self.city_names, p=self.city_w))
        first, last = str(rng.choice(FIRST)), str(rng.choice(LAST))
        c = {
            "customer_id": f"C{self.seq['customer']:07d}",
            "full_name": f"{first} {last}",
            "gender": "F" if first in {"Sara", "Noura", "Reem", "Lama", "Haya", "Maha", "Aljawhara", "Dana"} else "M",
            "email": f"{first.lower()}.{self.seq['customer']}@example.sa",
            "city": city, "region": CITIES[city][0],
            "segment": str(rng.choice(SEGMENTS, p=[0.35, 0.45, 0.15, 0.05])),
            "signup_date": f"{when:%Y-%m-%d}",
            "updated_at": ts(when),
        }
        self.customers.append(c)
        return c

    # ---------- simulation ----------
    def run(self) -> None:
        rng = self.rng
        self.build_master()
        open_orders: list[dict] = []
        for d in range(self.days):
            day = self.start + timedelta(days=d)
            vend_rows, prod_rows, cust_rows = [], [], []
            ord_rows, item_rows, deliv_rows = [], [], []

            if d == 0:
                vend_rows = [dict(v) for v in self.vendors]
                prod_rows = [dict(p) for p in self.products]
                for _ in range(int(400 * self.scale)):
                    cust_rows.append(dict(self.new_customer(day - timedelta(days=int(rng.integers(1, 200))))))
            else:
                # price changes -> SCD2 in products
                for p in self.products:
                    if rng.random() < 0.01:
                        p["unit_price_sar"] = round(p["unit_price_sar"] * float(rng.choice([0.9, 0.95, 1.05, 1.1, 1.15])), 2)
                        p["updated_at"] = ts(day + timedelta(minutes=5))
                        prod_rows.append(dict(p))
                # customers moving city / changing segment -> SCD2 in customers
                for c in self.customers:
                    if rng.random() < 0.004:
                        city = str(rng.choice(self.city_names, p=self.city_w))
                        c["city"], c["region"] = city, CITIES[city][0]
                        c["updated_at"] = ts(day + timedelta(minutes=10))
                        cust_rows.append(dict(c))
                    elif rng.random() < 0.003:
                        c["segment"] = "Chronic-Care Subscriber"
                        c["updated_at"] = ts(day + timedelta(minutes=12))
                        cust_rows.append(dict(c))

            # new customers today
            for _ in range(int(rng.poisson(25 * self.scale))):
                cust_rows.append(dict(self.new_customer(day + timedelta(minutes=int(rng.integers(0, 600))))))

            # ---- today's orders ----
            weekday_factor = 1.25 if day.weekday() in (3, 4) else 1.0  # Thu/Fri peaks
            n_orders = int(rng.poisson(120 * self.scale * weekday_factor * (1 + d * 0.004)))
            for _ in range(n_orders):
                self.seq["order"] += 1
                oid = f"O{self.seq['order']:08d}"
                cust = self.customers[int(rng.integers(0, len(self.customers)))]
                order_ts = day + timedelta(minutes=int(rng.integers(8 * 60, 23 * 60 + 50)))
                region_vendors = [v for v in self.vendors if v["region"] == cust["region"]] or self.vendors
                vendor = region_vendors[int(rng.integers(0, len(region_vendors)))]
                order = {
                    "order_id": oid, "customer_id": cust["customer_id"], "vendor_id": vendor["vendor_id"],
                    "order_ts": ts(order_ts), "status": "placed",
                    "channel": str(rng.choice(CHANNELS[0], p=CHANNELS[1])),
                    "payment_method": str(rng.choice(PAYMENTS[0], p=PAYMENTS[1])),
                    "city": cust["city"],
                    "coupon_code": str(rng.choice(["", "", "", "WELCOME10", "CHRONIC15", "WEEKEND"])),
                    "updated_at": ts(order_ts),
                }
                # defects on the order header
                if self.hit():
                    order["customer_id"] = None
                    self.defect("orders", "null_customer_id", oid)
                elif self.hit(0.7):
                    order["order_ts"] = "2026-13-45T99:99:00"
                    self.defect("orders", "bad_order_ts", oid)
                first_row = dict(order)
                if self.hit(0.7):
                    first_row["status"] = "UNKNOWN"
                    self.defect("orders", "invalid_status", oid)
                ord_rows.append(first_row)

                n_lines = int(rng.choice([1, 1, 2, 2, 3, 4, 5]))
                has_cold = False
                for ln in range(1, n_lines + 1):
                    p = self.products[int(rng.choice(len(self.products), p=self.prod_w))]
                    has_cold = has_cold or p["is_cold_chain"] == "true"
                    qty = int(rng.choice([1, 1, 1, 2, 2, 3, 6]))
                    disc = round(p["unit_price_sar"] * qty * 0.10, 2) if order["coupon_code"] else 0.0
                    item = {"order_id": oid, "line_no": ln, "product_id": p["product_id"], "quantity": qty,
                            "unit_price_sar": p["unit_price_sar"], "discount_sar": disc, "updated_at": ts(order_ts)}
                    if self.hit():
                        item["quantity"] = -qty
                        self.defect("order_items", "negative_quantity", [oid, ln])
                    elif self.hit(0.7):
                        item["product_id"] = "P99999"
                        self.defect("order_items", "unknown_product_id", [oid, ln])
                    item_rows.append(item)

                # lifecycle: cancel, or dispatch + deliver (maybe next day)
                fate = rng.random()
                if fate < 0.04:
                    upd = dict(order, status="cancelled", updated_at=ts(order_ts + timedelta(minutes=int(rng.integers(5, 90)))))
                    ord_rows.append(upd)
                    continue
                express = order["city"] in EXPRESS_CITIES
                promised = order_ts + (timedelta(hours=4) if has_cold else timedelta(hours=3) if express else timedelta(hours=26))
                dispatched = order_ts + timedelta(minutes=int(rng.integers(15, 75)))
                late = rng.random() < (0.12 if not express else 0.07)
                delta = timedelta(minutes=int(rng.integers(5, 240))) if late else -timedelta(minutes=int(rng.integers(0, 90)))
                delivered = max(promised + delta, dispatched + timedelta(minutes=20))
                open_orders.append({"order": order, "vendor": vendor, "promised": promised, "dispatched": dispatched,
                                    "delivered": delivered, "cold": has_cold,
                                    "returned": rng.random() < 0.02})

            # ---- status events whose time falls on this day ----
            day_end = day + timedelta(days=1)
            still_open = []
            for o in open_orders:
                if o["delivered"] < day_end:
                    oid = o["order"]["order_id"]
                    ord_rows.append(dict(o["order"], status="dispatched", updated_at=ts(o["dispatched"])))
                    ord_rows.append(dict(o["order"], status="delivered", updated_at=ts(o["delivered"])))
                    deliv = {"order_id": oid, "vendor_id": o["vendor"]["vendor_id"],
                             "courier_id": f"K{int(rng.integers(1, 300)):04d}",
                             "dispatched_ts": ts(o["dispatched"]), "promised_ts": ts(o["promised"]),
                             "delivered_ts": ts(o["delivered"]), "status": "delivered",
                             "temp_controlled": str(o["cold"]).lower(), "updated_at": ts(o["delivered"])}
                    if self.hit(0.7):
                        deliv["delivered_ts"] = ts(o["dispatched"] - timedelta(minutes=30))
                        self.defect("deliveries", "delivered_before_dispatch", oid)
                    deliv_rows.append(deliv)
                    if o["returned"]:
                        ord_rows.append(dict(o["order"], status="returned", updated_at=ts(o["delivered"] + timedelta(hours=20))))
                else:
                    still_open.append(o)
            open_orders = still_open

            self.write("vendors", day, vend_rows, "csv")
            self.write("products", day, prod_rows, "csv")
            self.write("customers", day, self.with_duplicates("customers", cust_rows, lambda r: r["customer_id"]), "csv")
            self.write("orders", day, self.with_duplicates("orders", ord_rows, lambda r: r["order_id"]), "json")
            self.write("order_items", day, self.with_duplicates("order_items", item_rows, lambda r: [r["order_id"], r["line_no"]]), "json")
            self.write("deliveries", day, deliv_rows, "json")

        with open(os.path.join(self.out, "_manifest.json"), "w") as f:
            json.dump({"start": f"{self.start:%Y-%m-%d}", "days": self.days, "orders": self.seq["order"],
                       "customers": self.seq["customer"], "defects": self.manifest}, f, indent=1)


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", default="landing")
    ap.add_argument("--start", default="2026-09-01")
    ap.add_argument("--days", type=int, default=30)
    ap.add_argument("--scale", type=float, default=1.0, help="1.0 = ~120 orders/day")
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--defect-rate", type=float, default=0.004)
    a = ap.parse_args(argv)
    Feed(a.out, datetime.strptime(a.start, "%Y-%m-%d"), a.days, a.scale, a.seed, a.defect_rate).run()
    print(f"landing written to {a.out}")


if __name__ == "__main__":
    main()
