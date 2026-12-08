# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "3d9fbb12-6fd8-4b1d-8000-0adf0260258c",
# META       "default_lakehouse_name": "LH_Gold",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# MARKDOWN ********************

# # NB_03 Gold: star schema for Direct Lake
# Rebuilds the conformed dimensions from Silver (SCD2 history kept, deterministic surrogate keys, unknown members) and MERGEs only the changed orders and deliveries into the fact tables, attaching the dimension version that was valid at order time.

# CELL ********************

%run NB_Framework

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# PARAMETERS CELL ********************

bronze_db = "LH_Bronze"
silver_db = "LH_Silver"
gold_db = "LH_Gold"
run_id = ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

run_id = new_run_id(run_id)
started = datetime.now(timezone.utc).replace(tzinfo=None)
S = lambda t: spark.table(f"{silver_db}.slv_{t}")
G = lambda t: f"{gold_db}.{t}"


def save_dim(df, name):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(G(name))


if not table_exists(G("dim_date")):
    save_dim(build_dim_date(), "dim_date")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Conformed dimensions (small: full rebuild each run, keys are deterministic so facts stay valid)
dim_customer = S("customers").select(
    F.xxhash64("customer_id", "valid_from").alias("customer_sk"), "customer_id", "full_name", "gender",
    "city", "region", "segment", "signup_date", "valid_from", "valid_to", "is_current")
save_dim(dim_customer.unionByName(spark.sql(
    "SELECT CAST(-1 AS BIGINT) customer_sk, 'UNKNOWN' customer_id, 'Unknown' full_name, 'Unknown' city, "
    "'Unknown' region, 'Unknown' segment, true is_current"), allowMissingColumns=True), "dim_customer")

dim_product = S("products").select(
    F.xxhash64("product_id", "valid_from").alias("product_sk"), "product_id", "product_name", "category",
    "brand", "is_rx", "is_cold_chain", "unit_price_sar", "valid_from", "valid_to", "is_current")
save_dim(dim_product.unionByName(spark.sql(
    "SELECT CAST(-1 AS BIGINT) product_sk, 'UNKNOWN' product_id, 'Unknown' product_name, 'Unknown' category, "
    "false is_rx, false is_cold_chain, true is_current"), allowMissingColumns=True), "dim_product")

save_dim(S("vendors").select("vendor_id", "vendor_name", "city", "region", "is_24h"), "dim_vendor")

cities = (S("vendors").select("city", "region")
          .unionByName(S("customers").filter("is_current").select("city", "region"))
          .unionByName(spark.sql("SELECT 'Unknown' city, 'Unknown' region")).distinct())
save_dim(cities, "dim_city")

if not table_exists(G("sec_region_access")):  # dynamic RLS mapping, maintained by the business
    spark.createDataFrame([("central.manager@contoso.com", "Central"), ("western.manager@contoso.com", "Western"),
                           ("eastern.manager@contoso.com", "Eastern")], "user_email string, region string") \
        .write.format("delta").saveAsTable(G("sec_region_access"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# fact_sales: order-line grain, incremental on Silver change time
wm_sales = get_watermark(bronze_db, "gold", "fact_sales", "1900-01-01 00:00:00")
since = F.to_timestamp(F.lit(wm_sales))
orders, items = S("orders"), S("order_items")
TS_FMT = "yyyy-MM-dd HH:mm:ss.SSSSSS"
max_ts = lambda df: df.agg(F.date_format(F.max("_silver_ts"), TS_FMT)).first()[0]
new_wm_sales = max([v for v in [max_ts(orders), max_ts(items)] if v is not None], default=None)
changed = (orders.filter(F.col("_silver_ts") > since).select("order_id")
           .unionByName(items.filter(F.col("_silver_ts") > since).select("order_id")).distinct())

lines = (orders.join(changed, "order_id").drop("_silver_ts", "_source_file", "_ingest_ts", "updated_at")
         .join(items.select("order_id", "line_no", "product_id", "quantity", "unit_price_sar", "discount_sar"), "order_id"))
lines = point_in_time_join(lines, spark.table(G("dim_customer")).filter("customer_sk <> -1"),
                           "customer_id", "customer_id", "order_ts", "customer_sk")
lines = point_in_time_join(lines, spark.table(G("dim_product")).filter("product_sk <> -1"),
                           "product_id", "product_id", "order_ts", "product_sk")
fact_sales = lines.select(
    "order_id", "line_no", date_key("order_ts").alias("order_date_key"), "order_ts", "customer_id", "customer_sk",
    "product_id", "product_sk", "vendor_id", "city", "channel", "payment_method", "coupon_code", "status",
    "quantity", "unit_price_sar", "discount_sar",
    (F.col("quantity") * F.col("unit_price_sar")).cast("decimal(18,2)").alias("gross_amount_sar"),
    (F.col("quantity") * F.col("unit_price_sar") - F.col("discount_sar")).cast("decimal(18,2)").alias("net_amount_sar"),
    (F.col("status") == "cancelled").alias("is_cancelled"), (F.col("status") == "returned").alias("is_returned"))
n_sales = fact_sales.count()
merge_by_keys(fact_sales, G("fact_sales"), ["order_id", "line_no"])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# fact_delivery: order grain, on-time against the promised slot
wm_del = get_watermark(bronze_db, "gold", "fact_delivery", "1900-01-01 00:00:00")
deliveries = S("deliveries")
new_wm_del = max_ts(deliveries)
d = (deliveries.filter(F.col("_silver_ts") > F.to_timestamp(F.lit(wm_del)))
     .join(orders.select("order_id", "order_ts", "city"), "order_id"))
fact_delivery = d.select(
    "order_id", date_key("delivered_ts").alias("delivery_date_key"), "vendor_id", "courier_id", "city",
    "order_ts", "dispatched_ts", "promised_ts", "delivered_ts", "status", "temp_controlled",
    ((F.unix_timestamp("delivered_ts") - F.unix_timestamp("order_ts")) / 60).cast("int").alias("delivery_minutes"),
    (F.col("delivered_ts") <= F.col("promised_ts")).alias("is_on_time"))
n_del = fact_delivery.count()
merge_by_keys(fact_delivery, G("fact_delivery"), ["order_id"])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

if new_wm_sales is not None:
    set_watermark(bronze_db, "gold", "fact_sales", new_wm_sales)
if new_wm_del is not None:
    set_watermark(bronze_db, "gold", "fact_delivery", new_wm_del)
log_run(bronze_db, run_id, "gold", "star_schema", "succeeded", rows_in=n_sales + n_del, rows_ok=n_sales + n_del,
        started_at=started, message=f"fact_sales={n_sales} fact_delivery={n_del}")
notebookutils.notebook.exit(json.dumps({"fact_sales_rows": n_sales, "fact_delivery_rows": n_del}))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
