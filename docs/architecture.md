# Architecture Documentation

## 1. Overview

This document describes the architecture of the Contoso Metadata-Driven Ingestion
Framework -- a PoC demonstrating how a single reusable framework can ingest
hundreds of heterogeneous data sources using a centralized metadata configuration.

---

## 2. Design Principles

- **Metadata-Driven**: All source definitions, connection details, and load
  strategies live in a centralized Delta table. No hardcoded source logic exists
  in the ingestion code.

- **Separation of Concerns**: Each pipeline stage is an independent notebook that
  can be tested, debugged, and executed in isolation.

- **Extensibility**: New data sources require only a metadata entry. New source
  types require only a reader function registered in `SOURCE_READERS`.

- **Idempotency**: Raw writes are date-partitioned with overwrite mode. Data Hub
  uses overwrite (full) or merge (incremental). Safe to re-run at any time.

- **Observability**: Every run is tagged with a UUID (`_run_id`) and logged to
  a persistent audit Delta table.

---

## 3. Component Architecture

### 3.1 Shared Configuration (`_config.py`)

Imported by every notebook via `%run ./_config`. Provides:

- All storage paths and table names (single source of truth).
- Databricks widgets for `ingestion_date` and `dry_run` parameters.
- A unique `RUN_ID` (UUID) generated per pipeline invocation.
- The `log_audit()` utility for persisting results to Delta.

### 3.2 Metadata Layer

```
source_system_metadata.json  -->  00_setup_metadata  -->  metadata.source_system (Delta)
```

- Input: JSON file on ADLS landing zone.
- Output: Delta table queried at runtime by the ingestion notebooks.
- Fields include: source_id, source_type, connection_string, load_type,
  schema, active flag, target paths, and type-specific settings (MDX, JDBC).

### 3.3 Raw Zone

```
Sources  -->  01_ingestion_raw  -->  /mnt/raw/{source}/{date}/  (Parquet)
```

- Reads each active source using the dynamically selected reader function.
- Adds audit columns: `_ingestion_timestamp`, `_source_id`, `_ingestion_date`,
  `_run_id`.
- Writes to ADLS in Parquet format, partitioned by ingestion date.
- Uses explicit schema from metadata (when available) instead of `inferSchema`.

### 3.4 Data Hub

```
/mnt/raw/{source}/{date}/  -->  02_raw_to_datahub  -->  datahub.{table} (Delta)
```

- Reads Parquet from Raw Zone, removes raw audit columns.
- Adds `_datahub_load_timestamp` and `_run_id`.
- Applies load strategy:
  - **Full load**: Overwrites the entire Delta table.
  - **Incremental**: MERGE on primary key (upsert).
- Runs `OPTIMIZE` on Delta files after write for better read performance.
- Runs `REFRESH TABLE` to keep the Hive metastore cache consistent.

### 3.5 Orchestrator

```
03_orchestrator  -->  00 -> 01 -> 02  (sequential, with error handling)
```

- Passes `ingestion_date`, `dry_run`, and `run_id` parameters to child notebooks.
- Wraps each stage in try/except with timing.
- Exits with a structured JSON result (parseable by Databricks Workflows / ADF).

### 3.6 OLAP Cube Extractor

```
olap_cube_extractor  -->  XMLA | JDBC | Simulated CSV  (auto-fallback)
```

- Three extraction strategies with automatic cascading fallback.
- Imported into `01_ingestion_raw` via `%run`, eliminating duplicated logic.

### 3.7 Audit Log

```
log_audit()  -->  /mnt/metadata/audit_log  -->  metadata.audit_log (Delta)
```

- Appended after each pipeline stage completes.
- Fields: `run_id`, `stage`, `source_id`, `status`, `record_count`, `message`,
  `ingestion_date`, `logged_at`.

---

## 4. Storage Architecture

| Layer       | Storage           | Format  | Purpose                             |
|-------------|-------------------|---------|-------------------------------------|
| Landing     | ADLS Gen2         | Various | Incoming files from source systems  |
| Metadata    | ADLS Gen2 + Delta | Delta   | Source system config + audit log    |
| Raw Zone    | ADLS Gen2         | Parquet | Data as-is, partitioned by date     |
| Data Hub    | ADLS Gen2 + Delta | Delta   | Curated tables for analytics        |

### Mount Points

| Mount Point    | ADLS Container | Usage                          |
|----------------|----------------|--------------------------------|
| `/mnt/landing` | `landing`      | Source files and config uploads |
| `/mnt/raw`     | `raw`          | Raw Zone storage               |
| `/mnt/datahub` | `datahub`      | Data Hub Delta tables          |
| `/mnt/metadata`| `metadata`     | Metadata + audit log           |

---

## 5. Data Flow Diagram

```
+-------------------+     +-------------------+     +-------------------+
|   CSV Files       |     |   JDBC Sources    |     |   OLAP Cubes      |
|   (ADLS Landing)  |     |   (SQL Server)    |     |   (SSAS)          |
+--------+----------+     +--------+----------+     +--------+----------+
         |                         |                         |
         +------------+------------+------------+------------+
                      |                         |
           +----------v----------+   +----------v----------+
           | metadata.source_    |   | Reader Functions     |
           | system (Delta)      |   | csv / jdbc / olap    |
           +----------+----------+   +----------+----------+
                      |                         |
                      +------------+------------+
                                   |
                      +------------v-----------+
                      |       RAW ZONE         |
                      |  /mnt/raw/ (Parquet)   |
                      |  + _run_id tracking    |
                      +------------+-----------+
                                   |
                      +------------v-----------+
                      |       DATA HUB         |
                      |  /mnt/datahub/ (Delta) |
                      |  Full / Merge + OPTIMIZE|
                      +------------+-----------+
                                   |
                      +------------v-----------+
                      |      AUDIT LOG         |
                      |  metadata.audit_log    |
                      +------------------------+
```

---

## 6. Load Strategies

### 6.1 Full Load

- Overwrites the entire Delta table on each run.
- Handles schema evolution via `overwriteSchema`.
- Suitable for: dimension tables, reference data (customers, products).

### 6.2 Incremental Load (Merge/Upsert)

- Delta MERGE matches on the primary key.
- Matching rows are updated; new rows are inserted.
- First run falls back to full load to bootstrap the table.
- Suitable for: fact tables, transactional data (orders).

---

## 7. Error Handling

- Each source is processed independently within a try/except block.
- A single source failure does not halt the remaining sources.
- The orchestrator wraps each stage in try/except with timing and stops
  the pipeline on stage failure.
- Structured JSON is returned via `dbutils.notebook.exit()` so Databricks
  Workflows (or ADF, if used) can parse the outcome programmatically.
- All outcomes are persisted to the audit log Delta table.

---

## 8. Parameterization

| Parameter        | Scope          | Purpose                                       |
|------------------|----------------|-----------------------------------------------|
| `ingestion_date` | All notebooks  | Override date for backfills or re-processing   |
| `dry_run`        | All notebooks  | Validate reads without writing (safe testing)  |
| `RUN_ID`         | Auto-generated | UUID for end-to-end traceability               |

Parameters are defined in `_config.py` via Databricks widgets and propagated
to child notebooks by the orchestrator.

---

## 9. Performance Optimizations

| Optimization                   | Impact                                          |
|--------------------------------|-------------------------------------------------|
| Explicit schema for CSV reads  | Eliminates `inferSchema` full-file scan          |
| `count()` before `write()`     | Avoids redundant Spark action on written data    |
| `OPTIMIZE` after Delta writes  | Compacts small files for faster downstream reads |
| `REFRESH TABLE` after writes   | Ensures metastore cache consistency              |

---

## 10. Security Considerations (Production)

- **Azure Key Vault**: Store connection strings, passwords, and keys.
  Access via `dbutils.secrets.get(scope, key)`.
- **Managed Identity**: Use for ADLS access instead of account keys.
- **Service Principal**: Required for Azure Analysis Services (OLAP).
- **Private Endpoints**: For ADLS, SQL Server, and Databricks networking.
- **RBAC**: Fine-grained access on ADLS containers and workspace resources.

---

## 11. Orchestration Strategy

### Databricks Workflows (Recommended)

Because all pipeline logic resides in Databricks notebooks, Databricks Workflows
is the natural orchestration layer. Key benefits:

- **Single platform**: Scheduling, monitoring, retries, and alerting are handled
  natively inside Databricks -- no second service to manage.
- **Cost efficiency**: Eliminates the need to provision and pay for a separate
  Azure Data Factory instance.
- **Job clusters**: Dedicated, auto-terminating clusters per job avoid contention
  with interactive workloads.
- **REST API**: Jobs can be triggered programmatically for integration with CI/CD
  or external event systems.
- **Structured exit**: The orchestrator already emits a JSON result via
  `dbutils.notebook.exit()`, which Workflows consumes natively for downstream
  branching or alerting.

### When to Consider ADF

Azure Data Factory remains useful in broader enterprise scenarios:

- Orchestrating across multiple Azure services (e.g., copy data from Azure SQL
  to ADLS before triggering Databricks).
- Enforcing governance through ADF Managed VNet and private endpoints.
- Integrating with on-premises data gateways.

ADF pipeline templates are included in `adf_pipeline/` for reference.

---

## 12. Scalability

- Each source is independent and can be parallelized via Databricks Workflows
  or concurrent notebook runs.
- Delta Lake handles large datasets efficiently with optimized writes and
  Z-ordering for query performance.
- Adding new sources requires zero code changes.
- New source types require only a reader function in `SOURCE_READERS`.
