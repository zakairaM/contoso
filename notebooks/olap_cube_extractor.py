# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # OLAP Cube Extractor
# MAGIC
# MAGIC Extracts data from SSAS (SQL Server Analysis Services) OLAP cubes.
# MAGIC Three strategies are supported:
# MAGIC
# MAGIC 1. **XMLA / ADOMD.NET** - Direct MDX execution via `pyadomd`.
# MAGIC 2. **JDBC via Linked Server** - MDX routed through SQL Server OPENROWSET.
# MAGIC 3. **Simulated CSV** - PoC fallback when no live SSAS instance is available.
# MAGIC
# MAGIC The dispatcher `extract_olap()` selects the best available strategy
# MAGIC and falls back automatically.

# COMMAND ----------

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import current_timestamp, lit

spark = SparkSession.builder.getOrCreate()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Strategy 1 - XMLA / ADOMD.NET

# COMMAND ----------

def extract_olap_xmla(connection_string: str, mdx_query: str) -> DataFrame:
    """
    Connect to SSAS via XMLA/ADOMD.NET, execute MDX, and return a Spark DataFrame.

    Requires `pyadomd` installed on the cluster and network access to the SSAS endpoint.
    """
    try:
        from pyadomd import Pyadomd
    except ImportError:
        raise RuntimeError("pyadomd is not installed. Install via: %pip install pyadomd")

    with Pyadomd(connection_string) as conn:
        with conn.cursor() as cur:
            cur.execute(mdx_query)
            col_names = [desc.name for desc in cur.description]
            rows = cur.fetchall()

    import pandas as pd
    pdf = pd.DataFrame(rows, columns=col_names)
    return (
        spark.createDataFrame(pdf)
        .withColumn("_extraction_method", lit("xmla"))
        .withColumn("_extraction_timestamp", current_timestamp())
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Strategy 2 - JDBC via SQL Server Linked Server

# COMMAND ----------

def extract_olap_jdbc(
    jdbc_url: str,
    linked_server_name: str,
    mdx_query: str,
    jdbc_user: str = None,
    jdbc_password: str = None,
) -> DataFrame:
    """
    Route an MDX query through a SQL Server linked server and read via JDBC.
    """
    escaped_mdx = mdx_query.replace("'", "''")
    pushdown_query = (
        f"(SELECT * FROM OPENROWSET("
        f"'{linked_server_name}',"
        f"'Datasource=AnalysisServicesInstance;Initial Catalog=CubeName;',"
        f"'{escaped_mdx}'"
        f")) AS olap_result"
    )

    reader = (
        spark.read.format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", pushdown_query)
        .option("driver", "com.microsoft.sqlserver.jdbc.SQLServerDriver")
    )
    if jdbc_user and jdbc_password:
        reader = reader.option("user", jdbc_user).option("password", jdbc_password)

    return (
        reader.load()
        .withColumn("_extraction_method", lit("jdbc_linked_server"))
        .withColumn("_extraction_timestamp", current_timestamp())
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Strategy 3 - Simulated CSV (PoC fallback)

# COMMAND ----------

def extract_olap_simulated(csv_path: str) -> DataFrame:
    """Read a pre-generated CSV that mirrors a typical MDX result set."""
    return (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(csv_path)
        .withColumn("_extraction_method", lit("simulated_csv"))
        .withColumn("_extraction_timestamp", current_timestamp())
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Dispatcher

# COMMAND ----------

SIMULATED_CSV_PATH = "/mnt/landing/csv/sales_cube_simulated.csv"


def extract_olap(source_row: dict) -> DataFrame:
    """
    Select the best OLAP extraction strategy based on configuration and
    environment. Falls back to simulated CSV for PoC.
    """
    conn = source_row.get("connection_string", "")
    mdx = source_row.get("mdx_query", "")

    if conn and "MSOLAP" in conn:
        try:
            return extract_olap_xmla(conn, mdx)
        except RuntimeError:
            print("  XMLA unavailable, falling back.")

    if source_row.get("jdbc_driver"):
        try:
            return extract_olap_jdbc(conn, "SSAS_LinkedServer", mdx)
        except Exception:
            print("  JDBC unavailable, falling back.")

    print("  Using simulated OLAP data (PoC mode).")
    return extract_olap_simulated(SIMULATED_CSV_PATH)
