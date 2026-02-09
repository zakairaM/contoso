# Contoso Metadata-Driven Ingestion Framework

A proof-of-concept for a reusable, metadata-driven data ingestion framework
built on **Databricks (PySpark/Python)**, **Azure Data Lake Storage**, and **Delta Lake**.

The framework reads source definitions from a centralized metadata table and
dynamically ingests data from multiple heterogeneous sources into a two-layer
architecture: **Raw Zone** (data as-is) and **Data Hub** (curated Delta tables).

---

## Table of Contents

1. [Architecture Overview](#architecture-overview)
2. [Project Structure](#project-structure)
3. [Prerequisites](#prerequisites)
4. [Setup Instructions](#setup-instructions)
5. [How to Run](#how-to-run)
6. [Source System Metadata](#source-system-metadata)
7. [Adding a New Data Source](#adding-a-new-data-source)
8. [OLAP Cube Extraction](#olap-cube-extraction)
9. [Orchestration Strategy](#orchestration-strategy)
10. [Key Design Decisions](#key-design-decisions)
11. [Future Roadmap](#future-roadmap)

---

## Architecture Overview

```
                    +---------------------+
                    |  Source System       |
                    |  (Metadata Table)   |
                    |  Delta on ADLS      |
                    +----------+----------+
                               |
                    Reads source definitions
                               |
                    +----------v----------+
                    |  Ingestion Framework |
                    |  (Databricks/PySpark)|
                    +----------+----------+
                               |
              +----------------+----------------+
              |                                 |
   +----------v----------+          +-----------v-----------+
   |   Raw Zone (ADLS)   |          |   Data Hub (Delta)    |
   |   Parquet format    |   --->   |   Delta Lake format   |
   |   Data as-is        |          |   Curated, queryable  |
   +---------------------+          +-----------------------+
              |                                 |
              +----------------+----------------+
                               |
                    +----------v----------+
                    |  Audit Log (Delta)  |
                    |  Run tracking       |
                    +---------------------+
```

**Data Flow:**

1. Source definitions are registered in a metadata Delta table.
2. The ingestion framework queries all active sources from metadata.
3. Each source is read using the appropriate reader (CSV, JDBC, OLAP).
4. Data lands in the **Raw Zone** (ADLS, Parquet), partitioned by ingestion date.
5. Raw data is loaded into the **Data Hub** (Delta), using full or incremental merge.
6. Every run is tracked in an **Audit Log** (Delta) with run ID, status, and counts.

---

## Project Structure

```
Contoso/
+-- README.md                              # This file
+-- config/
|   +-- source_system_metadata.json        # Source definitions (JSON input)
+-- sample_data/
|   +-- customers.csv                      # Sample customer data
|   +-- orders.csv                         # Sample order data
|   +-- products.csv                       # Sample product catalog
|   +-- sales_cube_simulated.csv           # Simulated OLAP cube extract
+-- notebooks/
|   +-- _config.py                         # Shared config, paths, audit utility
|   +-- 00_setup_metadata.py               # Initializes metadata source system
|   +-- 01_ingestion_raw.py                # Ingests sources into Raw Zone
|   +-- 02_raw_to_datahub.py               # Loads Raw data into Data Hub (Delta)
|   +-- 03_orchestrator.py                 # Runs the full pipeline end-to-end
|   +-- olap_cube_extractor.py             # OLAP extraction strategies
+-- adf_pipeline/
|   +-- pipeline_contoso_ingestion.json    # ADF pipeline definition
|   +-- linked_service_databricks.json     # ADF linked service template
+-- docs/
    +-- architecture.md                    # Detailed architecture documentation
```

---

## Prerequisites

- **Azure Databricks** workspace (Runtime 13.3 LTS or later).
- **Azure Data Lake Storage Gen2** with the following containers:
  - `landing` -- incoming source files and configuration.
  - `raw` -- Raw Zone storage.
  - `datahub` -- Data Hub storage.
  - `metadata` -- metadata source system and audit log.
- **Delta Lake** (included in Databricks Runtime).
- **Databricks Workflows** (built-in, for scheduled orchestration).

---

## Setup Instructions

### 1. Upload notebooks to Databricks

Import the `notebooks/` folder into your workspace, e.g.,
`/Repos/contoso-ingestion/notebooks/`.

### 2. Upload sample data to ADLS

Copy `sample_data/*` to:

```
/mnt/landing/sample_data/customers.csv
/mnt/landing/sample_data/orders.csv
/mnt/landing/sample_data/products.csv
/mnt/landing/sample_data/sales_cube_simulated.csv
```

### 3. Upload metadata config

Copy `config/source_system_metadata.json` to:

```
/mnt/landing/config/source_system_metadata.json
```

### 4. Configure ADLS mounts

Create mount points in Databricks (run once):

```python
configs = {
    "fs.azure.account.key.<storage-account>.dfs.core.windows.net": "<access-key>"
}
for container, mount in [("landing","/mnt/landing"), ("raw","/mnt/raw"),
                          ("datahub","/mnt/datahub"), ("metadata","/mnt/metadata")]:
    dbutils.fs.mount(
        source=f"abfss://{container}@<storage-account>.dfs.core.windows.net/",
        mount_point=mount,
        extra_configs=configs,
    )
```

---

## How to Run

### Option A -- Full pipeline via orchestrator

Run `notebooks/03_orchestrator.py`. It executes all stages sequentially:

1. `00_setup_metadata` -- loads source definitions into a Delta metadata table.
2. `01_ingestion_raw` -- reads each active source and writes to the Raw Zone.
3. `02_raw_to_datahub` -- reads from Raw and writes to the Data Hub as Delta.

### Option B -- Individual notebooks

Run any notebook independently for debugging or testing a specific stage.

### Option C -- Databricks Workflows (Recommended for Production)

Create a Databricks Job to run the orchestrator on a schedule:

1. Go to Workflows > Create Job.
2. Set the task to run `notebooks/03_orchestrator.py`.
3. Configure a schedule (e.g., daily at 02:00 UTC) or trigger via REST API.
4. Add email/webhook alerts for failures under the job's notification settings.
5. Optionally use a dedicated job cluster for cost isolation.

### Parameters

All notebooks accept these Databricks widgets:

| Widget           | Default    | Description                                 |
|------------------|------------|---------------------------------------------|
| `ingestion_date` | today      | Override the ingestion date (YYYY-MM-DD)    |
| `dry_run`        | `false`    | When `true`, reads data but skips all writes|

---

## Source System Metadata

Each entry in `source_system_metadata.json` defines a data source:

| Field                   | Type    | Description                                    |
|-------------------------|---------|------------------------------------------------|
| `source_id`             | String  | Unique identifier                              |
| `source_name`           | String  | Human-readable name                            |
| `source_type`           | String  | Reader type: `csv`, `jdbc`, `olap`             |
| `connection_string`     | String  | Path or connection string                      |
| `format`                | String  | Data format identifier                         |
| `delimiter`             | String  | CSV delimiter (default `,`)                    |
| `header`                | Boolean | Whether CSV has a header row                   |
| `schema`                | String  | Explicit schema (avoids `inferSchema` overhead)|
| `load_type`             | String  | `full` or `incremental`                        |
| `watermark_column`      | String  | Column for incremental loads                   |
| `active`                | Boolean | Whether the source is ingested                 |
| `target_raw_path`       | String  | ADLS path for Raw Zone                         |
| `target_datahub_table`  | String  | Delta table name in Data Hub                   |
| `primary_key`           | String  | Key column for merge operations                |

---

## Adding a New Data Source

Add an entry to `config/source_system_metadata.json` and re-run `00_setup_metadata`.
The framework picks it up automatically. No code changes required.

```json
{
  "source_id": "SRC_006",
  "source_name": "suppliers",
  "source_type": "csv",
  "connection_string": "/mnt/landing/csv/suppliers.csv",
  "format": "csv",
  "delimiter": ",",
  "header": true,
  "schema": "supplier_id INT, name STRING, country STRING",
  "load_type": "full",
  "active": true,
  "target_raw_path": "/mnt/raw/suppliers/",
  "target_datahub_table": "datahub.suppliers",
  "primary_key": "supplier_id",
  "description": "Supplier master data"
}
```

---

## OLAP Cube Extraction

The OLAP module (`notebooks/olap_cube_extractor.py`) supports three strategies:

| Strategy            | How it works                                              |
|---------------------|-----------------------------------------------------------|
| XMLA / ADOMD.NET   | Direct MDX execution via `pyadomd`. Needs cluster library.|
| JDBC Linked Server  | MDX routed through SQL Server `OPENROWSET` via JDBC.      |
| Simulated CSV       | Pre-generated flat file for PoC environments.             |

The dispatcher `extract_olap()` tries each strategy in order and falls back
automatically. In the main ingestion notebook, the OLAP reader delegates
directly to this module.

---

## Orchestration Strategy

### Databricks Workflows (Primary)

Databricks Workflows is the recommended orchestration method for this framework.
The entire pipeline logic already lives in Databricks notebooks, so Workflows
provides native scheduling, monitoring, and alerting without requiring an
external service.

**Advantages over Azure Data Factory:**

- No additional Azure resource to provision, configure, or pay for.
- Scheduling, retry policies, and alerting are built into the Databricks Jobs UI.
- Cluster management (auto-start, auto-terminate, job clusters) is handled
  directly without linked service abstractions.
- Debugging stays in a single platform instead of chasing errors across two.
- The orchestrator already returns structured JSON via `dbutils.notebook.exit()`,
  which Workflows can consume natively.

### Azure Data Factory (Optional, Future)

ADF pipeline definitions are included in `adf_pipeline/` as a reference for
scenarios where cross-platform orchestration is needed -- for example, chaining
the Databricks pipeline after an Azure SQL copy activity or a Synapse step.
For the PoC, ADF is not required.

---

## Key Design Decisions

| Decision                          | Rationale                                              |
|-----------------------------------|--------------------------------------------------------|
| Central `_config.py` notebook     | Single source of truth for paths, tables, parameters   |
| Explicit CSV schema from metadata | Avoids `inferSchema` scan; faster and deterministic     |
| `count()` before `write()`        | Prevents a redundant Spark action on written data       |
| `OPTIMIZE` after Delta writes     | Compacts small files for better downstream read perf    |
| `REFRESH TABLE` after writes      | Ensures Hive metastore cache reflects latest data       |
| `_run_id` column on all data      | End-to-end traceability across pipeline stages          |
| Audit log Delta table             | Persistent record of every ingestion run and outcome    |
| Dry-run mode                      | Validates reads without side effects during development |
| Orchestrator returns JSON exit    | Workflows / Jobs can parse structured results programmatically|

---

## Future Roadmap

| Phase   | Enhancement                                                      |
|---------|------------------------------------------------------------------|
| Phase 1 | Move metadata to Azure SQL or Databricks Unity Catalog           |
| Phase 2 | Add data quality checks (Great Expectations or Databricks DQ)    |
| Phase 3 | Implement schema evolution tracking and alerts                   |
| Phase 4 | Add a Silver layer (cleansed/conformed) between Raw and Data Hub |
| Phase 5 | Integrate Azure Key Vault for secrets management                 |
| Phase 6 | Add lineage tracking and audit logging to a dedicated table      |
| Phase 7 | Implement parallel ingestion using Databricks Jobs or Workflows  |
| Phase 8 | Build a front-end UI for managing source registrations           |
| Phase 9 | Support additional source types (REST API, Kafka, Azure EventHub)|

---
