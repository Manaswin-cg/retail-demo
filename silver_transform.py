# Databricks notebook source
# MAGIC %md
# MAGIC # Silver Layer — Cleansed & Joined Data
# MAGIC Reads from retail_bronze, applies data-quality rules, casts types,
# MAGIC and produces a single enriched fact table plus clean dimension tables.

# COMMAND ----------

# MAGIC %run ./utils

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import DateType, DecimalType, IntegerType

try:
    from utils import save_delta  # IDE resolution; %run already injected this at runtime
except ImportError:
    pass

BRONZE_DB = "retail_bronze"
SILVER_DB = "retail_silver"

spark.sql(f"CREATE DATABASE IF NOT EXISTS {SILVER_DB}")

# COMMAND ----------
# MAGIC %md ## 1. Clean Products

# COMMAND ----------

raw_products = spark.table(f"{BRONZE_DB}.products")

silver_products = (
    raw_products
    .dropDuplicates(["product_id"])
    .filter(F.col("product_id").isNotNull())
    .filter(F.col("unit_price").isNotNull() & (F.col("unit_price") > 0))
    .withColumn("unit_price",   F.col("unit_price").cast(DecimalType(10, 2)))
    .withColumn("product_name", F.trim(F.col("product_name")))
    .withColumn("category",     F.trim(F.col("category")))
    .withColumn("supplier",     F.trim(F.col("supplier")))
    .select("product_id", "product_name", "category", "unit_price", "supplier")
)

save_delta(silver_products, SILVER_DB, "products")

# COMMAND ----------
# MAGIC %md ## 2. Clean Customers

# COMMAND ----------

raw_customers = spark.table(f"{BRONZE_DB}.customers")

silver_customers = (
    raw_customers
    .dropDuplicates(["customer_id"])
    .filter(F.col("customer_id").isNotNull())
    .filter(F.col("email").isNotNull())
    .withColumn("signup_date", F.col("signup_date").cast(DateType()))
    .withColumn("full_name",
                F.concat_ws(" ", F.trim(F.col("first_name")), F.trim(F.col("last_name"))))
    .withColumn("email",   F.lower(F.trim(F.col("email"))))
    .withColumn("city",    F.trim(F.col("city")))
    .withColumn("state",   F.trim(F.col("state")))
    .withColumn("country", F.trim(F.col("country")))
    .select("customer_id", "full_name", "email", "city", "state", "country", "signup_date")
)

save_delta(silver_customers, SILVER_DB, "customers")

# COMMAND ----------
# MAGIC %md ## 3. Clean Sales & Enrich with Dimensions

# COMMAND ----------

raw_sales = spark.table(f"{BRONZE_DB}.sales")

clean_sales = (
    raw_sales
    .dropDuplicates(["sale_id"])
    .filter(F.col("sale_id").isNotNull())
    .filter(F.col("customer_id").isNotNull())
    .filter(F.col("product_id").isNotNull())
    .filter(F.col("quantity").isNotNull() & (F.col("quantity").cast(IntegerType()) > 0))
    .withColumn("sale_date",    F.col("sale_date").cast(DateType()))
    .withColumn("quantity",     F.col("quantity").cast(IntegerType()))
    # Fix: F.lit(0) must share the same DecimalType to avoid type mismatch
    .withColumn("discount_pct", F.coalesce(
                                    F.col("discount_pct").cast(DecimalType(5, 2)),
                                    F.lit(0).cast(DecimalType(5, 2))))
    .withColumn("channel",      F.lower(F.trim(F.col("channel"))))
    .select("sale_id", "customer_id", "product_id",
            "quantity", "sale_date", "discount_pct", "channel")
)

# Read the saved silver table — avoids stale-variable dependency if cells run out of order
dim_products = spark.table(f"{SILVER_DB}.products").select("product_id", "unit_price", "category")

silver_sales = (
    clean_sales
    .join(dim_products, on="product_id", how="inner")
    .withColumn("discount_multiplier",
                (F.lit(1) - F.col("discount_pct") / F.lit(100)))
    .withColumn("line_revenue",
                (F.col("unit_price") * F.col("quantity") * F.col("discount_multiplier"))
                .cast(DecimalType(12, 2)))
    .withColumn("sale_year",  F.year("sale_date"))
    .withColumn("sale_month", F.month("sale_date"))
    .withColumn("sale_week",  F.weekofyear("sale_date"))
    .select(
        "sale_id", "customer_id", "product_id", "category",
        "quantity", "unit_price", "discount_pct", "line_revenue",
        "sale_date", "sale_year", "sale_month", "sale_week", "channel",
    )
)

save_delta(silver_sales, SILVER_DB, "sales")

# COMMAND ----------

for tbl in ("products", "customers", "sales"):
    print(f"\n=== {SILVER_DB}.{tbl} ===")
    spark.sql(f"DESCRIBE TABLE {SILVER_DB}.{tbl}").show(truncate=False)
