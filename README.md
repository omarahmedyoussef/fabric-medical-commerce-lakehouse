# Medical eCommerce Lakehouse on Microsoft Fabric

[![CI](https://github.com/omarahmedyoussef/fabric-medical-commerce-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/omarahmedyoussef/fabric-medical-commerce-lakehouse/actions/workflows/ci.yml)

This is an end-to-end **Microsoft Fabric** data platform for an online pharmacy and medical-supplies marketplace in Saudi Arabia. It covers orders, prescription (Rx) and cold-chain products, partner pharmacies and same-day delivery.

It is built the way a production Fabric workspace should be:
- metadata-driven pipelines
- a Bronze → Silver → Gold medallion design on OneLake
- data-quality rules with a self-healing quarantine
- SCD Type 2 history
- a star schema served to Power BI through **Direct Lake**
- every item in Git
- deployment by CI/CD

> **Portfolio project.** All data is synthetic, produced by `generator/`. The repository is the Fabric workspace itself in Git-integration format. Connect a workspace to it, or deploy it with `fabric-cicd`, and the items appear in Fabric.

## Architecture

```mermaid
flowchart LR
    subgraph SRC[Source systems]
        A1[Orders & order lines<br/>JSON events]
        A2[Customers, products, pharmacies<br/>CSV change feeds]
        A3[Deliveries<br/>JSON events]
    end
    subgraph LHB[LH_Bronze]
        L[Files/landing/&lt;source&gt;/ingest_date=...]
        B[(brz_* Delta<br/>raw text + lineage)]
        C[(ctl_sources · ctl_watermark · ctl_run_log)]
    end
    subgraph LHS[LH_Silver]
        S[(slv_* Delta<br/>typed · de-duplicated<br/>SCD1 / SCD2)]
        Q[(dq_quarantine<br/>retry late parents)]
    end
    subgraph LHG[LH_Gold]
        G[(Star schema<br/>dim_* · fact_sales · fact_delivery)]
    end
    SM[[SM_Medical_Commerce<br/>Direct Lake semantic model<br/>dynamic RLS by region]]
    PBI[Power BI reports]
    A1 & A2 & A3 --> L --> B
    B -->|NB_02 schema contract + DQ rules + FK checks| S
    B -.->|failed rules| Q
    Q -.->|retried when the parent arrives| S
    S -->|NB_03 point-in-time SCD2 joins, incremental MERGE| G
    G --> SM --> PBI
```

The orchestration is a single pipeline, `PL_Medallion_Daily`, and it is driven by metadata:

```mermaid
flowchart LR
    GS[Get Sources<br/>NB_00_Control] --> BR[ForEach source - parallel x6<br/>NB_01_Bronze_Ingest]
    BR --> SV[ForEach source - sequential, FK order<br/>NB_02_Silver_Conform]
    SV --> GD[NB_03_Gold_Star]
    GD --> MT{Friday?}
    MT -->|yes| OP[NB_04_Maintenance<br/>OPTIMIZE VORDER + VACUUM]
```

To add a source, you add one entry to `config/sources.json`. That entry holds the schema contract, keys, watermark, history type, DQ rules and foreign keys. No new pipeline or notebook is needed.

## What it demonstrates

| Area | Implementation |
| --- | --- |
| **Ingestion** | Incremental, folder-watermarked loads from OneLake `Files/` into append-only Bronze Delta tables. Every value is kept as raw text, with lineage columns (`_source_file`, `_ingest_date`, `_ingest_ts`, `_batch_id`). |
| **Metadata-driven orchestration** | `ctl_sources` registry → pipeline `Lookup`-style notebook → `ForEach` (parallel Bronze, FK-ordered Silver). Watermarks and a run log are kept in control tables. |
| **Schema contracts** | Every column is cast to its contract type. A value that fails to cast becomes a DQ error instead of a silent `NULL`. |
| **Data quality** | Rules are declarative Spark SQL. Foreign keys are checked against Silver. Failed rows go to `dq_quarantine` with the rules they broke. |
| **Self-healing quarantine** | Rows that failed **only** on a foreign key (a late-arriving parent) are retried on later runs. They are resolved automatically when the parent arrives, and expire after 3 attempts. |
| **De-duplication & late data** | The latest version per key wins (`row_number` over the watermark). An SCD1 MERGE updates a row only when the incoming one is newer, so a late older event can never overwrite a newer state. |
| **SCD Type 2** | Products (price, Rx flag, cold-chain flag) and customers (city, region, segment) keep full history. A row hash on the tracked columns is used, and replays are idempotent. |
| **Gold star schema** | The surrogate key is deterministic (`xxhash64(business key, valid_from)`), with unknown members (`-1`). The SCD2 version valid **at order time** is attached through a point-in-time join. Facts are MERGEd incrementally, for the changed orders only. |
| **Semantic model** | TMDL in Git, Direct Lake on the Gold SQL endpoint. It holds 20 DAX measures (Net Sales, AOV, Rx share, repeat-customer rate, YoY, MTD, on-time delivery %, cold-chain on-time %) and a marked date table. |
| **Security** | A dynamic row-level-security role, `Regional Manager`: each user sees only the regions mapped to them in `sec_region_access`. |
| **Performance** | V-Order and optimize-write are on. A weekly `OPTIMIZE ... VORDER` and `VACUUM` keep Direct Lake fast. |
| **CI** | Static validation of every Fabric item: `.platform`, `%run` targets, pipeline references, TMDL columns and DAX references. The **actual notebook files** then run on Spark 3.5 + Delta, the same versions as Fabric Runtime 1.3. |
| **CD** | Microsoft's [`fabric-cicd`](https://microsoft.github.io/fabric-cicd/) publishes to DEV / PROD, and `parameter.yml` holds the per-environment values. |

## Tested, not just written

`pytest` runs the notebooks exactly as Fabric stores them in Git. A small harness (`tests/nbrunner.py`) does three things:
1. It splits `notebook-content.py` on Fabric's cell markers.
2. It resolves `%run NB_Framework`.
3. It overrides parameters after the `PARAMETERS` cell, as a pipeline Notebook activity does.

The end-to-end test then plays four days of files, landing one day at a time, through the real pipeline order and proves that:

- **Defects are caught.** Every defect the generator injected is in `dq_quarantine` under the expected rule: NULL customer, unparseable timestamp, unknown status, negative quantity, unknown product, delivery before dispatch.
- **Silver is clean.** There are no duplicate keys, no orphan order lines and no invalid statuses.
- **History is correct.** Each SCD2 key has exactly one current version, and price changes produced history.
- **Facts are priced right.** Every fact line carries the product version that was valid when the order was placed: unit price on the line = price on the dimension version, for 100% of rows.
- **Re-runs are idempotent.** A second run with no new files changes nothing.

## Repository layout

```
workspace/                         <- the Fabric workspace (Git integration format)
  LH_Bronze|LH_Silver|LH_Gold.Lakehouse
  NB_Framework.Notebook            shared, unit-tested functions (%run)
  NB_00_Control.Notebook           source registry -> pipeline ForEach
  NB_01_Bronze_Ingest.Notebook
  NB_02_Silver_Conform.Notebook
  NB_03_Gold_Star.Notebook
  NB_04_Maintenance.Notebook
  PL_Medallion_Daily.DataPipeline
  SM_Medical_Commerce.SemanticModel   TMDL, Direct Lake, RLS
  parameter.yml                    fabric-cicd environment values
config/sources.json                metadata: contracts, rules, keys, history type
generator/generate_data.py         synthetic KSA medical eCommerce feed with known defects
sql/gold_views.sql                 SQL endpoint views (KPIs, delivery SLA, DQ monitor)
deploy/deploy.py                   fabric-cicd publish
tests/                             notebook harness, unit + end-to-end tests
tools/validate_workspace.py        static checks on all Fabric items
```

## Run it in Fabric

1. **Create a workspace** on a Fabric capacity (a trial works). Either connect it to this repo (Workspace settings → Git integration → `workspace/` folder), or run `python deploy/deploy.py --environment DEV` with `FABRIC_WORKSPACE_ID` set.
2. **Land data:** `python generator/generate_data.py --out landing --days 30`, then upload the `landing` folder into `LH_Bronze` → `Files/`. You can use OneLake file explorer or `azcopy`.
3. **Run** `PL_Medallion_Daily`, and schedule it daily.
4. **Connect the model:** in `parameter.yml`, set the `LH_Gold` SQL analytics endpoint so `SM_Medical_Commerce` binds through Direct Lake. Then build a report on it.
5. **Optional:** run `sql/gold_views.sql` on the `LH_Gold` SQL endpoint.

## Run the tests locally

```bash
pip install -r requirements-dev.txt     # needs Java 17
python tools/validate_workspace.py
pytest -q tests
```

## Data model (Gold)

```mermaid
erDiagram
    fact_sales }o--|| dim_date : order_date_key
    fact_sales }o--|| dim_customer : customer_sk
    fact_sales }o--|| dim_product : product_sk
    fact_sales }o--|| dim_vendor : vendor_id
    fact_sales }o--|| dim_city : city
    fact_delivery }o--|| dim_date : delivery_date_key
    fact_delivery }o--|| dim_city : city
    fact_sales {
        string order_id
        int line_no
        bigint customer_sk
        bigint product_sk
        decimal net_amount_sar
        bool is_cancelled
    }
    fact_delivery {
        string order_id
        timestamp promised_ts
        timestamp delivered_ts
        int delivery_minutes
        bool is_on_time
        bool temp_controlled
    }
    dim_product {
        bigint product_sk
        string product_id
        bool is_rx
        bool is_cold_chain
        decimal unit_price_sar
        timestamp valid_from
        timestamp valid_to
    }
```

---
Built by **Omar Youssef**, Microsoft Certified: Fabric Data Engineer Associate (DP-700). Companion project: [Real-time cold-chain monitoring on Fabric](https://github.com/omarahmedyoussef/fabric-realtime-coldchain-monitoring).
