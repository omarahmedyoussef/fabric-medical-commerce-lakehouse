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

# # NB_00 Control: source registry
# Seeds `ctl_sources` from the metadata below and returns the sources for a layer, in run order, to the pipeline ForEach. Adding a new source is a config change here, not a new pipeline.

# PARAMETERS CELL ********************

ctl_db = "LH_Bronze"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

SOURCES_JSON = r"""{
 "sources": [
  {
   "source_name": "vendors",
   "run_order": 1,
   "format": "csv",
   "keys": [
    "vendor_id"
   ],
   "watermark_column": "updated_at",
   "history": "scd1",
   "schema": {
    "vendor_id": "string",
    "vendor_name": "string",
    "city": "string",
    "region": "string",
    "is_24h": "boolean",
    "updated_at": "timestamp"
   },
   "rules": [
    {
     "name": "vendor_id_not_null",
     "expr": "vendor_id IS NOT NULL"
    },
    {
     "name": "known_region",
     "expr": "region IN ('Central','Western','Eastern','Southern','Northern')"
    }
   ],
   "references": []
  },
  {
   "source_name": "products",
   "run_order": 2,
   "format": "csv",
   "keys": [
    "product_id"
   ],
   "watermark_column": "updated_at",
   "history": "scd2",
   "scd2_tracked": [
    "unit_price_sar",
    "category",
    "is_rx",
    "is_cold_chain"
   ],
   "schema": {
    "product_id": "string",
    "product_name": "string",
    "category": "string",
    "brand": "string",
    "is_rx": "boolean",
    "is_cold_chain": "boolean",
    "unit_price_sar": "decimal",
    "updated_at": "timestamp"
   },
   "rules": [
    {
     "name": "product_id_not_null",
     "expr": "product_id IS NOT NULL"
    },
    {
     "name": "positive_price",
     "expr": "unit_price_sar > 0"
    }
   ],
   "references": []
  },
  {
   "source_name": "customers",
   "run_order": 3,
   "format": "csv",
   "keys": [
    "customer_id"
   ],
   "watermark_column": "updated_at",
   "history": "scd2",
   "scd2_tracked": [
    "city",
    "region",
    "segment"
   ],
   "schema": {
    "customer_id": "string",
    "full_name": "string",
    "gender": "string",
    "email": "string",
    "city": "string",
    "region": "string",
    "segment": "string",
    "signup_date": "date",
    "updated_at": "timestamp"
   },
   "rules": [
    {
     "name": "customer_id_not_null",
     "expr": "customer_id IS NOT NULL"
    },
    {
     "name": "email_format",
     "expr": "email RLIKE '^[^@\\\\s]+@[^@\\\\s]+\\\\.[a-z]{2,}$'"
    }
   ],
   "references": []
  },
  {
   "source_name": "orders",
   "run_order": 4,
   "format": "json",
   "keys": [
    "order_id"
   ],
   "watermark_column": "updated_at",
   "history": "scd1",
   "schema": {
    "order_id": "string",
    "customer_id": "string",
    "vendor_id": "string",
    "order_ts": "timestamp",
    "status": "string",
    "channel": "string",
    "payment_method": "string",
    "city": "string",
    "coupon_code": "string",
    "updated_at": "timestamp"
   },
   "rules": [
    {
     "name": "order_id_not_null",
     "expr": "order_id IS NOT NULL"
    },
    {
     "name": "customer_id_not_null",
     "expr": "customer_id IS NOT NULL"
    },
    {
     "name": "order_ts_valid",
     "expr": "order_ts IS NOT NULL"
    },
    {
     "name": "valid_status",
     "expr": "status IN ('placed','dispatched','delivered','cancelled','returned')"
    }
   ],
   "references": [
    {
     "column": "customer_id",
     "source": "customers",
     "key": "customer_id"
    },
    {
     "column": "vendor_id",
     "source": "vendors",
     "key": "vendor_id"
    }
   ]
  },
  {
   "source_name": "order_items",
   "run_order": 5,
   "format": "json",
   "keys": [
    "order_id",
    "line_no"
   ],
   "watermark_column": "updated_at",
   "history": "scd1",
   "schema": {
    "order_id": "string",
    "line_no": "int",
    "product_id": "string",
    "quantity": "int",
    "unit_price_sar": "decimal",
    "discount_sar": "decimal",
    "updated_at": "timestamp"
   },
   "rules": [
    {
     "name": "positive_quantity",
     "expr": "quantity > 0"
    },
    {
     "name": "non_negative_discount",
     "expr": "discount_sar >= 0 AND discount_sar <= quantity * unit_price_sar"
    }
   ],
   "references": [
    {
     "column": "order_id",
     "source": "orders",
     "key": "order_id"
    },
    {
     "column": "product_id",
     "source": "products",
     "key": "product_id"
    }
   ]
  },
  {
   "source_name": "deliveries",
   "run_order": 6,
   "format": "json",
   "keys": [
    "order_id"
   ],
   "watermark_column": "updated_at",
   "history": "scd1",
   "schema": {
    "order_id": "string",
    "vendor_id": "string",
    "courier_id": "string",
    "dispatched_ts": "timestamp",
    "promised_ts": "timestamp",
    "delivered_ts": "timestamp",
    "status": "string",
    "temp_controlled": "boolean",
    "updated_at": "timestamp"
   },
   "rules": [
    {
     "name": "delivered_after_dispatch",
     "expr": "delivered_ts IS NULL OR delivered_ts >= dispatched_ts"
    }
   ],
   "references": [
    {
     "column": "order_id",
     "source": "orders",
     "key": "order_id"
    }
   ]
  }
 ]
}"""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json
from pyspark.sql import functions as F

cfg = json.loads(SOURCES_JSON)["sources"]
rows = [(s["source_name"], int(s["run_order"]), s["format"], json.dumps(s)) for s in cfg]
(spark.createDataFrame(rows, "source_name string, run_order int, format string, config_json string")
 .withColumn("registered_at", F.current_timestamp())
 .write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{ctl_db}.ctl_sources"))

ordered = [{"source_name": s["source_name"]} for s in sorted(cfg, key=lambda s: s["run_order"])]
notebookutils.notebook.exit(json.dumps(ordered))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
