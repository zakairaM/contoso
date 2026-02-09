# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # 03 - Pipeline Orchestrator
# MAGIC
# MAGIC Runs the full ingestion pipeline sequentially:
# MAGIC
# MAGIC 1. **Setup** - Initialize/refresh the metadata source system
# MAGIC 2. **Ingest to Raw** - Pull data from sources into the Raw Zone
# MAGIC 3. **Raw to Data Hub** - Transform and load into Delta tables
# MAGIC
# MAGIC Supports parameterization via widgets (`ingestion_date`, `dry_run`).
# MAGIC Can be triggered manually, from Databricks Jobs, or from Azure Data Factory.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

import json

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pipeline execution

# COMMAND ----------

STAGES = [
    ("Stage 1: Metadata Setup",    "./00_setup_metadata", 300),
    ("Stage 2: Raw Ingestion",     "./01_ingestion_raw",  600),
    ("Stage 3: Data Hub Loading",  "./02_raw_to_datahub", 600),
]

pipeline_start = datetime.now()
stage_results = []

print(f"Pipeline started | run_id={RUN_ID} | date={INGESTION_DATE} | dry_run={DRY_RUN}\n")

for stage_name, notebook_path, timeout in STAGES:
    print(f"--- {stage_name} ---")
    stage_start = datetime.now()
    try:
        result = dbutils.notebook.run(
            notebook_path,
            timeout_seconds=timeout,
            arguments={
                "ingestion_date": INGESTION_DATE,
                "dry_run": str(DRY_RUN).lower(),
                "run_id": RUN_ID,
            },
        )
        elapsed = (datetime.now() - stage_start).total_seconds()
        print(f"  Completed in {elapsed:.1f}s")
        stage_results.append({"stage": stage_name, "status": "SUCCESS", "elapsed_s": elapsed})

    except Exception as e:
        elapsed = (datetime.now() - stage_start).total_seconds()
        print(f"  FAILED after {elapsed:.1f}s: {e}")
        stage_results.append({"stage": stage_name, "status": "FAILED", "elapsed_s": elapsed, "error": str(e)})
        break

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pipeline summary

# COMMAND ----------

pipeline_end = datetime.now()
total_duration = pipeline_end - pipeline_start
all_ok = all(s["status"] == "SUCCESS" for s in stage_results)

print(f"\nPipeline {'SUCCEEDED' if all_ok else 'FAILED'}")
print(f"  Run ID:   {RUN_ID}")
print(f"  Started:  {pipeline_start.isoformat()}")
print(f"  Finished: {pipeline_end.isoformat()}")
print(f"  Duration: {total_duration}")
print(f"  Stages:")
for s in stage_results:
    print(f"    {s['stage']}: {s['status']} ({s['elapsed_s']:.1f}s)")

dbutils.notebook.exit(json.dumps({
    "run_id": RUN_ID,
    "status": "SUCCESS" if all_ok else "FAILED",
    "duration_seconds": total_duration.total_seconds(),
    "stages": stage_results,
}))
