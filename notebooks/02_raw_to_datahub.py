# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # 02 - Raw Zone to Data Hub (Delta Lake)
# MAGIC
# MAGIC Reads data from the Raw Zone (Parquet) and writes into the **Data Hub**
# MAGIC in **Delta** format.
# MAGIC
# MAGIC - Full-load sources: overwrite the target Delta table.
# MAGIC - Incremental sources: merge/upsert using the primary key.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

from delta.tables import DeltaTable

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1 - Get active sources

# COMMAND ----------

sources = [
    row.asDict() for row in
    spark.table(METADATA_TABLE).filter("active = true").collect()
]

print(f"Processing {len(sources)} source(s) into Data Hub.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2 - Load strategy functions

# COMMAND ----------

def full_load(df_in, table_name, path):
    """Overwrite the Delta table entirely."""
    df_in.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table_name} USING DELTA LOCATION '{path}'")
    spark.sql(f"REFRESH TABLE {table_name}")
    spark.sql(f"OPTIMIZE {table_name}")
    print(f"  Full load -> {table_name}")


def incremental_load(df_in, table_name, path, pk):
    """Merge into the Delta table on primary key. First run falls back to full load."""
    if not DeltaTable.isDeltaTable(spark, path):
        full_load(df_in, table_name, path)
        print(f"  (Initialized via full load on first run)")
        return

    delta_tgt = DeltaTable.forPath(spark, path)
    (
        delta_tgt.alias("tgt")
        .merge(df_in.alias("src"), f"tgt.{pk} = src.{pk}")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    spark.sql(f"REFRESH TABLE {table_name}")
    spark.sql(f"OPTIMIZE {table_name}")
    print(f"  Incremental merge -> {table_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3 - Process each source

# COMMAND ----------

RAW_AUDIT_COLS = ["_ingestion_timestamp", "_source_id", "_ingestion_date", "_run_id"]

datahub_results = []

for src in sources:
    sid = src["source_id"]
    name = src["source_name"]
    load = src["load_type"]
    table = src["target_datahub_table"]
    pk = src["primary_key"]
    raw_path = f"{src['target_raw_path']}{INGESTION_DATE}/"
    hub_path = f"{DATAHUB_ROOT}/{name}/"

    print(f"\n--- {sid} ({name}) ---")
    print(f"  Raw: {raw_path}  |  Hub: {table}")

    try:
        df_raw = spark.read.parquet(raw_path)
        df_hub = (
            df_raw
            .drop(*RAW_AUDIT_COLS)
            .withColumn("_datahub_load_timestamp", current_timestamp())
            .withColumn("_run_id", lit(RUN_ID))
        )

        record_count = df_hub.count()

        if not DRY_RUN:
            if load == "incremental" and pk:
                incremental_load(df_hub, table, hub_path, pk)
            else:
                full_load(df_hub, table, hub_path)

        action = "Would process" if DRY_RUN else "Processed"
        print(f"  {action} {record_count} records")
        datahub_results.append(dict(source_id=sid, target_table=table, load_type=load, status="SUCCESS", record_count=record_count))

    except Exception as e:
        print(f"  FAILED: {e}")
        datahub_results.append(dict(source_id=sid, target_table=table, load_type=load, status="FAILED", record_count=0))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4 - Summary and audit

# COMMAND ----------

from pyspark.sql import Row

spark.createDataFrame([Row(**r) for r in datahub_results]).show(truncate=False)

if not DRY_RUN:
    log_audit("datahub_load", datahub_results)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5 - Validate Delta tables

# COMMAND ----------

for src in sources:
    t = src["target_datahub_table"]
    try:
        print(f"{t}: {spark.table(t).count()} records")
    except Exception as e:
        print(f"{t}: unavailable ({e})")
