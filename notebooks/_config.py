# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # Shared Configuration
# MAGIC
# MAGIC Central configuration referenced by all pipeline notebooks via `%run ./_config`.
# MAGIC All paths, table names, and shared parameters are defined here once.

# COMMAND ----------

import uuid
from datetime import datetime

# COMMAND ----------

# -- Storage paths --

LANDING_ROOT = "/mnt/landing"
RAW_ZONE_ROOT = "/mnt/raw"
DATAHUB_ROOT = "/mnt/datahub"
METADATA_DELTA_PATH = "/mnt/metadata/source_system"
AUDIT_LOG_PATH = "/mnt/metadata/audit_log"

# -- Table names --

METADATA_TABLE = "metadata.source_system"
AUDIT_TABLE = "metadata.audit_log"
DATAHUB_DB = "datahub"

# -- Source file paths --

METADATA_JSON_PATH = f"{LANDING_ROOT}/config/source_system_metadata.json"
LANDING_CSV_DIR = f"{LANDING_ROOT}/csv"
LANDING_SAMPLE_DIR = f"{LANDING_ROOT}/sample_data"

# COMMAND ----------

# -- Runtime parameters (overridable via Databricks widgets) --

try:
    dbutils.widgets.text("ingestion_date", "", "Ingestion Date (YYYY-MM-DD)")
    dbutils.widgets.dropdown("dry_run", "false", ["true", "false"], "Dry Run Mode")
    dbutils.widgets.text("run_id", "", "Run ID (auto-generated if empty)")
except Exception:
    pass

_widget_date = None
try:
    _widget_date = dbutils.widgets.get("ingestion_date")
except Exception:
    pass

_widget_run_id = None
try:
    _widget_run_id = dbutils.widgets.get("run_id")
except Exception:
    pass

_widget_dry = None
try:
    _widget_dry = dbutils.widgets.get("dry_run")
except Exception:
    pass

INGESTION_DATE = _widget_date if _widget_date else datetime.now().strftime("%Y-%m-%d")
RUN_ID = _widget_run_id if _widget_run_id else str(uuid.uuid4())
DRY_RUN = (_widget_dry == "true") if _widget_dry else False

# COMMAND ----------

# -- Audit logging utility --

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, LongType
from pyspark.sql.functions import current_timestamp, lit

_spark = SparkSession.builder.getOrCreate()

AUDIT_SCHEMA = StructType([
    StructField("run_id", StringType(), False),
    StructField("stage", StringType(), False),
    StructField("source_id", StringType(), False),
    StructField("status", StringType(), False),
    StructField("record_count", LongType(), True),
    StructField("message", StringType(), True),
    StructField("ingestion_date", StringType(), False),
])


def log_audit(stage: str, results: list):
    """Persist a list of result dicts to the audit log Delta table."""
    if not results:
        return
    rows = []
    for r in results:
        rows.append((
            RUN_ID,
            stage,
            r.get("source_id", ""),
            r.get("status", "UNKNOWN"),
            int(r.get("record_count", 0)),
            r.get("message", ""),
            INGESTION_DATE,
        ))
    df = _spark.createDataFrame(rows, schema=AUDIT_SCHEMA)
    df = df.withColumn("logged_at", current_timestamp())
    (
        df.write
        .format("delta")
        .mode("append")
        .save(AUDIT_LOG_PATH)
    )
    _spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {AUDIT_TABLE}
        USING DELTA LOCATION '{AUDIT_LOG_PATH}'
    """)

# COMMAND ----------

print(f"Config loaded | date={INGESTION_DATE} | run_id={RUN_ID} | dry_run={DRY_RUN}")
