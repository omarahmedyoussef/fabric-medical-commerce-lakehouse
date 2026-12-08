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

# # NB_04 Maintenance (weekly)
# Compacts Silver and Gold Delta tables with V-Order for fast Direct Lake reads, and removes files no longer referenced after the 7-day retention window.

# PARAMETERS CELL ********************

silver_db = "LH_Silver"
gold_db = "LH_Gold"
retain_hours = 168

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

results = []
for db in [silver_db, gold_db]:
    for t in spark.catalog.listTables(db):
        name = f"{db}.{t.name}"
        spark.sql(f"OPTIMIZE {name} VORDER")
        spark.sql(f"VACUUM {name} RETAIN {int(retain_hours)} HOURS")
        results.append(name)
print(f"maintained {len(results)} tables")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
