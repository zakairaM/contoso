# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # 00 - Setup Metadata Source System
# MAGIC
# MAGIC Initializes the metadata-driven source system by reading source definitions
# MAGIC from JSON and persisting them as a Delta table. This table is the single
# MAGIC source of truth for the entire ingestion framework.
# MAGIC
# MAGIC **Run this notebook once during initial setup, or whenever source definitions change.**

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, BooleanType

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1 - Create databases

# COMMAND ----------

spark.sql("CREATE DATABASE IF NOT EXISTS metadata")
spark.sql(f"CREATE DATABASE IF NOT EXISTS {DATAHUB_DB}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2 - Define the metadata schema

# COMMAND ----------

metadata_schema = StructType([
    StructField("source_id", StringType(), False),
    StructField("source_name", StringType(), False),
    StructField("source_type", StringType(), False),
    StructField("connection_string", StringType(), False),
    StructField("format", StringType(), False),
    StructField("delimiter", StringType(), True),
    StructField("header", BooleanType(), True),
    StructField("schema", StringType(), True),
    StructField("load_type", StringType(), True),
    StructField("watermark_column", StringType(), True),
    StructField("active", BooleanType(), False),
    StructField("target_raw_path", StringType(), False),
    StructField("target_datahub_table", StringType(), False),
    StructField("primary_key", StringType(), True),
    StructField("description", StringType(), True),
    StructField("mdx_query", StringType(), True),
    StructField("jdbc_table", StringType(), True),
    StructField("jdbc_driver", StringType(), True),
])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3 - Load metadata from JSON and write to Delta

# COMMAND ----------

df_metadata = (
    spark.read
    .option("multiLine", True)
    .schema(metadata_schema)
    .json(METADATA_JSON_PATH)
)

df_metadata = (
    df_metadata
    .withColumn("registered_at", current_timestamp())
    .withColumn("registered_by_run", lit(RUN_ID))
)

(
    df_metadata.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(METADATA_DELTA_PATH)
)

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {METADATA_TABLE}
    USING DELTA LOCATION '{METADATA_DELTA_PATH}'
""")

spark.sql(f"REFRESH TABLE {METADATA_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4 - Verify

# COMMAND ----------

df_verify = spark.table(METADATA_TABLE)
total = df_verify.count()
active = df_verify.filter("active = true").count()

print(f"Registered sources: {total} | Active: {active}")
df_verify.select(
    "source_id", "source_name", "source_type", "load_type", "active"
).show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5 - Copy sample data to landing zone (PoC only)

# COMMAND ----------

SAMPLE_FILES = [
    "customers.csv",
    "orders.csv",
    "products.csv",
    "sales_cube_simulated.csv",
]

for name in SAMPLE_FILES:
    src = f"{LANDING_SAMPLE_DIR}/{name}"
    dst = f"{LANDING_CSV_DIR}/{name}"
    try:
        dbutils.fs.cp(src, dst)
        print(f"  {name} -> {dst}")
    except Exception as e:
        print(f"  {name} skipped ({e})")

# COMMAND ----------

# MAGIC %md
# MAGIC **Setup complete.** Metadata table: `metadata.source_system`
