from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

# Resolve the active SparkSession whether this file is %run or imported as a module.
spark = SparkSession.getActiveSession()


def save_delta(df: DataFrame, database: str, table_name: str) -> None:
    """Write a DataFrame as an overwriting Delta table and print the row count."""
    df.cache()
    row_count = df.count()           # evaluate once from cache
    (
        df.write
          .format("delta")
          .mode("overwrite")
          .option("overwriteSchema", "true")
          .saveAsTable(f"{database}.{table_name}")
    )                                # served from cache — no second scan
    df.unpersist()
    print(f"[{database}] {table_name} — {row_count} rows written")


def ingest_csv(source_base: str, bronze_db: str, table_name: str, filename: str) -> None:
    """Read a CSV from *source_base*, stamp metadata columns, write to bronze Delta."""
    path = f"{source_base}/{filename}"
    df = (
        spark.read
             .option("header", "true")
             .option("inferSchema", "true")
             .csv(path)
             .withColumn("_ingested_at", F.current_timestamp())
             .withColumn("_source_file", F.lit(filename))
    )
    save_delta(df, bronze_db, table_name)
