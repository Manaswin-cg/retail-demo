# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze Layer — Raw CSV Ingestion
# MAGIC Reads CSV files from a source path and writes them as raw Delta tables.
# MAGIC No transformations applied — data lands exactly as received.

# COMMAND ----------

# MAGIC %run ./utils

# COMMAND ----------

from pyspark.sql import functions as F

try:
    from utils import ingest_csv, save_delta  # IDE resolution; %run already injected these at runtime
except ImportError:
    pass

# Adjust this path to where you uploaded the sample_data/ folder.
# In Databricks: dbfs:/FileStore/retail-demo/sample_data/
SOURCE_BASE = "dbfs:/FileStore/retail-demo/sample_data"
BRONZE_DB   = "retail_bronze"

spark.sql(f"CREATE DATABASE IF NOT EXISTS {BRONZE_DB}")

# COMMAND ----------

ingest_csv(SOURCE_BASE, BRONZE_DB, "products",  "products.csv")
ingest_csv(SOURCE_BASE, BRONZE_DB, "customers", "customers.csv")
ingest_csv(SOURCE_BASE, BRONZE_DB, "sales",     "sales.csv")

# COMMAND ----------

# Quick validation — row counts and a sample from each table
for tbl in ("products", "customers", "sales"):
    print(f"\n=== {BRONZE_DB}.{tbl} ===")
    spark.sql(f"SELECT * FROM {BRONZE_DB}.{tbl} LIMIT 3").show(truncate=False)
