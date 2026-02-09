# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # 01 - Metadata-Driven Ingestion: Sources to Raw Zone
# MAGIC
# MAGIC Reads active source definitions from the metadata table and ingests each
# MAGIC source into the **Raw Zone** on ADLS. Data is stored as Parquet, exactly
# MAGIC as received from the source, partitioned by ingestion date.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

# MAGIC %run ./olap_cube_extractor

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1 - Retrieve active sources

# COMMAND ----------

sources = [
    row.asDict() for row in
    spark.table(METADATA_TABLE).filter("active = true").collect()
]

print(f"Active sources: {len(sources)}")
for s in sources:
    print(f"  {s['source_id']}: {s['source_name']} ({s['source_type']})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2 - Reader functions

# COMMAND ----------

def read_csv_source(src):
    """Read CSV using explicit schema from metadata when available."""
    reader = (
        spark.read
        .option("header", src.get("header", True))
        .option("delimiter", src.get("delimiter") or ",")
    )
    if src.get("schema"):
        reader = reader.schema(src["schema"])
    else:
        reader = reader.option("inferSchema", "true")
    return reader.csv(src["connection_string"])


def read_jdbc_source(src):
    """Read a table via JDBC."""
    return (
        spark.read.jdbc(
            url=src["connection_string"],
            table=src["jdbc_table"],
            properties={"driver": src["jdbc_driver"]},
        )
    )


def read_olap_source(src):
    """Delegate to the OLAP extractor module with automatic fallback."""
    return extract_olap(src)


SOURCE_READERS = {
    "csv": read_csv_source,
    "jdbc": read_jdbc_source,
    "olap": read_olap_source,
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3 - Ingest to Raw Zone

# COMMAND ----------

ingestion_results = []

for src in sources:
    sid = src["source_id"]
    name = src["source_name"]
    stype = src["source_type"]
    raw_path = f"{src['target_raw_path']}{INGESTION_DATE}/"

    print(f"\n--- {sid} ({name}) ---")

    reader_fn = SOURCE_READERS.get(stype)
    if reader_fn is None:
        msg = f"No reader for source_type '{stype}'"
        print(f"  SKIPPED: {msg}")
        ingestion_results.append(dict(source_id=sid, status="SKIPPED", message=msg, record_count=0))
        continue

    try:
        df = reader_fn(src)
        df = (
            df
            .withColumn("_ingestion_timestamp", current_timestamp())
            .withColumn("_source_id", lit(sid))
            .withColumn("_ingestion_date", lit(INGESTION_DATE))
            .withColumn("_run_id", lit(RUN_ID))
        )

        record_count = df.count()

        if not DRY_RUN:
            df.write.mode("overwrite").parquet(raw_path)

        action = "Would write" if DRY_RUN else "Written"
        print(f"  {action} {record_count} records -> {raw_path}")
        ingestion_results.append(dict(source_id=sid, status="SUCCESS", message=raw_path, record_count=record_count))

    except Exception as e:
        print(f"  FAILED: {e}")
        ingestion_results.append(dict(source_id=sid, status="FAILED", message=str(e), record_count=0))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4 - Summary and audit

# COMMAND ----------

from pyspark.sql import Row

spark.createDataFrame([Row(**r) for r in ingestion_results]).show(truncate=False)

ok = sum(1 for r in ingestion_results if r["status"] == "SUCCESS")
fail = sum(1 for r in ingestion_results if r["status"] == "FAILED")
skip = sum(1 for r in ingestion_results if r["status"] == "SKIPPED")
print(f"Result: {ok} succeeded, {fail} failed, {skip} skipped")

if not DRY_RUN:
    log_audit("raw_ingestion", ingestion_results)
