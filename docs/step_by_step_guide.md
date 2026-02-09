# Contoso Ingestion Framework -- Step-by-Step Guide

This guide walks you through every step required to set up and run the
Contoso Metadata-Driven Ingestion Framework from scratch. Follow it in
order for a smooth experience.

---

## Phase 1 -- Azure Resource Provisioning

Before touching any code, ensure the following Azure resources exist in
your subscription.

### Step 1.1 -- Create an Azure Data Lake Storage Gen2 Account

1. Go to the Azure Portal > Create a resource > Storage account.
2. Set "Enable hierarchical namespace" to Yes (required for ADLS Gen2).
3. Create four containers inside the storage account:

| Container  | Purpose                                |
|------------|----------------------------------------|
| landing    | Incoming source files and config JSON  |
| raw        | Raw Zone -- data as-is from sources    |
| datahub    | Data Hub -- curated Delta tables       |
| metadata   | Metadata source system and audit log   |

4. Note down the storage account name and one of its access keys
   (found under Settings > Access keys). You will need these later.

### Step 1.2 -- Create an Azure Databricks Workspace

1. Go to the Azure Portal > Create a resource > Azure Databricks.
2. Select a pricing tier (Standard or Premium).
3. Once deployed, launch the Databricks workspace.
4. Create a cluster with the following settings:
   - Databricks Runtime: 13.3 LTS or later.
   - Node type: any (Standard_DS3_v2 is sufficient for the PoC).
   - Workers: 1 (single-node is fine for the demo).
5. Note down the workspace URL and cluster ID.

### Step 1.3 -- Azure Data Factory (Not Required)

Azure Data Factory is **not required** for this project. Databricks Workflows
provides native scheduling, monitoring, and alerting directly within the
Databricks workspace. ADF pipeline templates are included in `adf_pipeline/`
only as a reference for advanced cross-platform orchestration scenarios.

---

## Phase 2 -- Upload Project Files

### Step 2.1 -- Upload Sample Data to ADLS

Using Azure Storage Explorer, the Azure Portal, or the AzCopy CLI,
upload the four sample CSV files from the project's sample_data/ folder
to the landing container:

| Local File                              | ADLS Destination                               |
|-----------------------------------------|------------------------------------------------|
| sample_data/customers.csv               | landing/sample_data/customers.csv              |
| sample_data/orders.csv                  | landing/sample_data/orders.csv                 |
| sample_data/products.csv                | landing/sample_data/products.csv               |
| sample_data/sales_cube_simulated.csv    | landing/sample_data/sales_cube_simulated.csv   |

### Step 2.2 -- Upload Metadata Configuration to ADLS

Upload the metadata JSON from the project's config/ folder:

| Local File                              | ADLS Destination                               |
|-----------------------------------------|------------------------------------------------|
| config/source_system_metadata.json      | landing/config/source_system_metadata.json     |

### Step 2.3 -- Import Notebooks into Databricks

1. In the Databricks workspace, go to Workspace > Repos (or Users).
2. Create a new folder: /Repos/contoso-ingestion/notebooks/
3. Import each .py file from the project's notebooks/ folder:
   - _config.py
   - 00_setup_metadata.py
   - 01_ingestion_raw.py
   - 02_raw_to_datahub.py
   - 03_orchestrator.py
   - olap_cube_extractor.py
4. Alternatively, if the project is in a Git repo, use Databricks Repos
   to clone it directly.

---

## Phase 3 -- Configure ADLS Mounts in Databricks

Mounts map ADLS containers to local-style paths in Databricks. You only
need to do this once.

### Step 3.1 -- Open a New Notebook

1. In Databricks, create a new Python notebook (e.g., "mount_setup").
2. Attach it to your running cluster.

### Step 3.2 -- Run the Mount Commands

Paste and run the following code, replacing the two placeholders with
your actual storage account name and access key:

```python
storage_account = "<your-storage-account-name>"
access_key      = "<your-access-key>"

configs = {
    f"fs.azure.account.key.{storage_account}.dfs.core.windows.net": access_key
}

mounts = [
    ("landing",  "/mnt/landing"),
    ("raw",      "/mnt/raw"),
    ("datahub",  "/mnt/datahub"),
    ("metadata", "/mnt/metadata"),
]

for container, mount_point in mounts:
    try:
        dbutils.fs.mount(
            source=f"abfss://{container}@{storage_account}.dfs.core.windows.net/",
            mount_point=mount_point,
            extra_configs=configs,
        )
        print(f"Mounted {container} -> {mount_point}")
    except Exception as e:
        print(f"{mount_point} already mounted or error: {e}")
```

### Step 3.3 -- Verify the Mounts

Run the following to confirm all mounts are active:

```python
for m in ["/mnt/landing", "/mnt/raw", "/mnt/datahub", "/mnt/metadata"]:
    try:
        files = dbutils.fs.ls(m)
        print(f"{m}: OK ({len(files)} items)")
    except:
        print(f"{m}: NOT MOUNTED")
```

You should see "OK" for all four mount points.

---

## Phase 4 -- Run the Pipeline

You have three options. Option A is recommended for the first run.

### Option A -- Run the Full Pipeline (Recommended)

1. Open notebooks/03_orchestrator.py in Databricks.
2. Attach it to your cluster.
3. Click "Run All" at the top of the notebook.
4. The orchestrator will execute all three stages automatically:
   - Stage 1: Loads metadata JSON into a Delta table.
   - Stage 2: Ingests all active sources into the Raw Zone (Parquet).
   - Stage 3: Loads Raw data into the Data Hub (Delta tables).
5. Monitor the output. Each stage prints its status and timing.
6. At the end, a JSON summary is printed with the overall result.

### Option B -- Run Notebooks Individually

If you prefer to run each stage manually (useful for debugging):

1. Run 00_setup_metadata.py first.
   - Verify output: "Registered sources: 5 | Active: 4"
2. Run 01_ingestion_raw.py second.
   - Verify output: 4 sources with status SUCCESS.
3. Run 02_raw_to_datahub.py third.
   - Verify output: 4 Delta tables created/updated.

### Option C -- Schedule via Databricks Workflows (Recommended for Production)

Databricks Workflows lets you schedule and monitor the pipeline without
any external service. This is the recommended approach over ADF.

1. In the Databricks workspace, go to Workflows > Create Job.
2. Name the job (e.g., "Contoso Daily Ingestion").
3. Add a task:
   - Type: Notebook
   - Path: /Repos/contoso-ingestion/notebooks/03_orchestrator.py
   - Cluster: select your existing cluster or create a dedicated job cluster.
4. (Optional) Set parameters in the task:
   - ingestion_date: leave blank for today, or set a specific date.
   - dry_run: "false" for production, "true" for validation.
5. Configure a schedule (e.g., daily at 02:00 UTC):
   - Click the "Schedule" tab > Add schedule > set frequency and time.
6. Configure alerts:
   - Under "Email notifications", add addresses for failure alerts.
7. Click "Create" to save the job.
8. To run immediately, click "Run Now" on the job page.

**Advantages of Databricks Workflows over ADF:**

- No additional Azure resource to provision, configure, or pay for.
- Scheduling, retry policies, and alerting are built-in.
- Cluster management is handled directly without linked service abstractions.
- Debugging stays in a single platform.
- The orchestrator returns structured JSON that Workflows consumes natively.

---

## Phase 5 -- Verify the Results

### Step 5.1 -- Check the Raw Zone

In a Databricks notebook, run:

```python
for source in ["customers", "orders", "products", "sales_cube"]:
    path = f"/mnt/raw/{source}/"
    try:
        files = dbutils.fs.ls(path)
        print(f"{source}: {len(files)} partition(s)")
    except:
        print(f"{source}: not found")
```

You should see one date-partition folder per source.

### Step 5.2 -- Check the Data Hub Delta Tables

Run:

```python
tables = [
    "datahub.customers",
    "datahub.orders",
    "datahub.products",
    "datahub.sales_cube",
]
for t in tables:
    try:
        count = spark.table(t).count()
        print(f"{t}: {count} records")
    except Exception as e:
        print(f"{t}: error ({e})")
```

Expected output:

| Table                | Expected Count |
|----------------------|----------------|
| datahub.customers    | 10             |
| datahub.orders       | 12             |
| datahub.products     | 5              |
| datahub.sales_cube   | 12             |

### Step 5.3 -- Inspect the Data

Run:

```python
spark.table("datahub.customers").show(5, truncate=False)
spark.table("datahub.orders").show(5, truncate=False)
```

### Step 5.4 -- Check the Audit Log

Run:

```python
spark.table("metadata.audit_log").orderBy("logged_at").show(truncate=False)
```

This shows every ingestion event with run_id, status, and record counts.

### Step 5.5 -- Check the Metadata Table

Run:

```python
spark.table("metadata.source_system").select(
    "source_id", "source_name", "source_type", "active"
).show(truncate=False)
```

---

## Phase 6 -- Using Parameters

### Dry-Run Mode

To validate the pipeline without writing any data:

1. Open 03_orchestrator.py.
2. In the widgets panel at the top, set dry_run to "true".
3. Click "Run All".
4. The pipeline will read all sources and count records but skip all
   writes to Raw Zone, Data Hub, and the audit log.

### Date Override (Backfill)

To re-process data for a specific historical date:

1. Set the ingestion_date widget to a date like "2024-01-15".
2. Run the pipeline.
3. Data will be written to date-partitioned paths using that date
   instead of today's date.

---

## Phase 7 -- Adding a New Data Source

This is the core value of the framework: no code changes needed.

### Step 7.1 -- Edit the Metadata JSON

Open config/source_system_metadata.json and add a new entry:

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

### Step 7.2 -- Upload the Source Data

Upload the new CSV file to ADLS:
landing/csv/suppliers.csv

### Step 7.3 -- Upload the Updated Metadata JSON

Replace the existing metadata JSON on ADLS:
landing/config/source_system_metadata.json

### Step 7.4 -- Re-Run the Pipeline

Run 03_orchestrator.py. The framework will automatically discover and
ingest the new source alongside the existing ones.

---

## Phase 8 -- Troubleshooting

### "FileNotFoundException" or "Path does not exist"

- Cause: ADLS mounts are not configured, or files were not uploaded.
- Fix: Re-run Phase 3 (mount setup) and verify Phase 2 (file uploads).

### "Table or view not found: metadata.source_system"

- Cause: The setup notebook (00) has not been run yet.
- Fix: Run 00_setup_metadata.py before the other notebooks.

### "AnalysisException: Cannot overwrite a path that is also being read"

- Cause: Reading and writing to the same path in one operation.
- Fix: This should not occur with the current framework. If it does,
  check that target_raw_path in metadata does not overlap with the
  connection_string path.

### Incremental merge produces duplicates

- Cause: The primary_key in metadata does not match the actual unique
  column in the data.
- Fix: Verify the primary_key field in source_system_metadata.json
  matches the true unique identifier in the source data.

### OLAP source returns simulated data instead of live cube data

- Cause: The pyadomd library is not installed, or the SSAS endpoint is
  not reachable from Databricks.
- Fix: Install pyadomd on the cluster (%pip install pyadomd) and ensure
  network connectivity to the SSAS instance. For the PoC, simulated
  data is the expected behavior.

### Pipeline takes too long

- Cause: Large data volumes or undersized cluster.
- Fix: Scale up the cluster (more workers or larger node type). For the
  PoC with sample data, a single-node cluster should complete in under
  2 minutes.

---

## Quick Reference -- File Locations

| What                    | ADLS Path                                      |
|-------------------------|-------------------------------------------------|
| Metadata JSON           | /mnt/landing/config/source_system_metadata.json |
| Sample CSVs             | /mnt/landing/sample_data/*.csv                  |
| Source CSVs (runtime)   | /mnt/landing/csv/*.csv                          |
| Raw Zone output         | /mnt/raw/{source_name}/{date}/                  |
| Data Hub Delta tables   | /mnt/datahub/{source_name}/                     |
| Metadata Delta table    | /mnt/metadata/source_system/                    |
| Audit log Delta table   | /mnt/metadata/audit_log/                        |

---

## Quick Reference -- Delta Tables

| Table Name               | Database  | Content                          |
|--------------------------|-----------|----------------------------------|
| metadata.source_system   | metadata  | Source definitions (config)      |
| metadata.audit_log       | metadata  | Ingestion run history            |
| datahub.customers        | datahub   | Customer master data             |
| datahub.orders           | datahub   | Order transactions               |
| datahub.products         | datahub   | Product catalog                  |
| datahub.sales_cube       | datahub   | OLAP cube extract (sales data)   |

---

## Quick Reference -- Notebooks

| Notebook                 | Purpose                                        | Run Order |
|--------------------------|------------------------------------------------|-----------|
| _config.py               | Shared configuration (auto-imported)           | N/A       |
| 00_setup_metadata.py     | Initialize metadata Delta table                | 1st       |
| 01_ingestion_raw.py      | Ingest sources to Raw Zone (Parquet)           | 2nd       |
| 02_raw_to_datahub.py     | Load Raw to Data Hub (Delta)                   | 3rd       |
| 03_orchestrator.py       | Runs all three above in sequence               | All-in-one|
| olap_cube_extractor.py   | OLAP extraction strategies (auto-imported)     | N/A       |

---
