# Databricks notebook source
# MAGIC %md
# MAGIC # Gold Layer — Business KPIs
# MAGIC Produces five analytics-ready tables from retail_silver:
# MAGIC 1. `kpi_summary`          — headline numbers for the full period
# MAGIC 2. `revenue_by_category`  — revenue & units per product category
# MAGIC 3. `top_products`         — top 10 products by revenue
# MAGIC 4. `monthly_trends`       — revenue, orders, AOV by month
# MAGIC 5. `customer_segments`    — RFM-lite spend tiers

# COMMAND ----------

# MAGIC %run ./utils

# COMMAND ----------

from pyspark.sql import functions as F, Window
from pyspark.sql.types import DecimalType

try:
    from utils import save_delta  # IDE resolution; %run already injected this at runtime
except ImportError:
    pass

SILVER_DB = "retail_silver"
GOLD_DB   = "retail_gold"

spark.sql(f"CREATE DATABASE IF NOT EXISTS {GOLD_DB}")

sales     = spark.table(f"{SILVER_DB}.sales")
products  = spark.table(f"{SILVER_DB}.products")
customers = spark.table(f"{SILVER_DB}.customers")

# COMMAND ----------
# MAGIC %md ## 1. Headline KPI Summary

# COMMAND ----------

kpi_summary = sales.agg(
    F.sum("line_revenue")          .cast(DecimalType(14, 2)).alias("total_revenue"),
    F.count("sale_id")                                      .alias("total_orders"),
    F.countDistinct("customer_id")                          .alias("unique_customers"),
    F.sum("quantity")                                       .alias("total_units_sold"),
    (F.sum("line_revenue") / F.count("sale_id"))
                                   .cast(DecimalType(10, 2)).alias("avg_order_value"),
    F.min("sale_date")                                      .alias("period_start"),
    F.max("sale_date")                                      .alias("period_end"),
)

save_delta(kpi_summary, GOLD_DB, "kpi_summary")
kpi_summary.show(truncate=False)

# COMMAND ----------
# MAGIC %md ## 2. Revenue by Category

# COMMAND ----------

revenue_by_category = (
    sales
    .groupBy("category")
    .agg(
        F.sum("line_revenue")  .cast(DecimalType(12, 2)).alias("revenue"),
        F.sum("quantity")                               .alias("units_sold"),
        F.count("sale_id")                              .alias("order_count"),
        F.avg("discount_pct")  .cast(DecimalType(5, 2)) .alias("avg_discount_pct"),
    )
    .withColumn("revenue_rank", F.rank().over(
        Window.orderBy(F.desc("revenue"))
    ))
    .orderBy("revenue_rank")
)

save_delta(revenue_by_category, GOLD_DB, "revenue_by_category")
revenue_by_category.show(truncate=False)

# COMMAND ----------
# MAGIC %md ## 3. Top 10 Products by Revenue

# COMMAND ----------

top_products = (
    sales
    .join(products.select("product_id", "product_name"), on="product_id")
    .groupBy("product_id", "product_name", "category")
    .agg(
        F.sum("line_revenue").cast(DecimalType(12, 2)).alias("revenue"),
        F.sum("quantity")                             .alias("units_sold"),
        F.count("sale_id")                            .alias("order_count"),
    )
    # Fix: rank with row_number() BEFORE limit() so IDs are sequential 1–10
    .withColumn("rank", F.row_number().over(Window.orderBy(F.desc("revenue"))))
    .limit(10)
    .orderBy("rank")
)

save_delta(top_products, GOLD_DB, "top_products")
top_products.show(truncate=False)

# COMMAND ----------
# MAGIC %md ## 4. Monthly Revenue Trends

# COMMAND ----------

monthly_trends = (
    sales
    .groupBy("sale_year", "sale_month")
    .agg(
        F.sum("line_revenue").cast(DecimalType(12, 2)).alias("revenue"),
        F.count("sale_id")                            .alias("orders"),
        F.sum("quantity")                             .alias("units_sold"),
        F.countDistinct("customer_id")                .alias("active_customers"),
        (F.sum("line_revenue") / F.count("sale_id"))
                             .cast(DecimalType(10, 2)).alias("avg_order_value"),
    )
    .withColumn("month_label",
                F.concat(F.col("sale_year"), F.lit("-"),
                         F.lpad(F.col("sale_month").cast("string"), 2, "0")))
    .withColumn("prev_revenue",
                F.lag("revenue").over(
                    Window.orderBy("sale_year", "sale_month")
                ))
    .withColumn("mom_growth_pct",
                F.when(F.col("prev_revenue").isNotNull() & (F.col("prev_revenue") > 0),
                       ((F.col("revenue") - F.col("prev_revenue")) /
                        F.col("prev_revenue") * 100).cast(DecimalType(6, 2)))
                 .otherwise(F.lit(None)))
    .orderBy("sale_year", "sale_month")
    .select("month_label", "sale_year", "sale_month",
            "revenue", "orders", "units_sold",
            "active_customers", "avg_order_value", "mom_growth_pct")
)

save_delta(monthly_trends, GOLD_DB, "monthly_trends")
monthly_trends.show(truncate=False)

# COMMAND ----------
# MAGIC %md ## 5. Customer Spend Segments (RFM-lite)

# COMMAND ----------

customer_spend = (
    sales
    .groupBy("customer_id")
    .agg(
        F.sum("line_revenue") .cast(DecimalType(12, 2)).alias("total_spend"),
        F.count("sale_id")                             .alias("order_count"),
        F.max("sale_date")                             .alias("last_purchase_date"),
        F.min("sale_date")                             .alias("first_purchase_date"),
    )
    .withColumn("spend_tier",
        F.when(F.col("total_spend") >= 300, "Platinum")
         .when(F.col("total_spend") >= 150, "Gold")
         .when(F.col("total_spend") >= 75,  "Silver")
         .otherwise("Bronze")
    )
)

customer_segments = (
    customer_spend
    .join(customers.select("customer_id", "full_name", "city", "state"), on="customer_id")
    .orderBy(F.desc("total_spend"))
    .select("customer_id", "full_name", "city", "state",
            "total_spend", "order_count",
            "first_purchase_date", "last_purchase_date", "spend_tier")
)

save_delta(customer_segments, GOLD_DB, "customer_segments")

print("\nCustomer segment distribution:")
(
    customer_segments
    .groupBy("spend_tier")
    .agg(
        F.count("*")            .alias("customer_count"),
        F.sum("total_spend")    .cast(DecimalType(12, 2)).alias("segment_revenue"),
        F.avg("order_count")    .cast(DecimalType(6, 2)) .alias("avg_orders"),
    )
    .orderBy(F.desc("segment_revenue"))
    .show(truncate=False)
)

# COMMAND ----------
# MAGIC %md ## Gold Layer Summary
# MAGIC
# MAGIC | Table | Description |
# MAGIC |---|---|
# MAGIC | `retail_gold.kpi_summary` | Single-row headline metrics |
# MAGIC | `retail_gold.revenue_by_category` | Revenue ranked by category |
# MAGIC | `retail_gold.top_products` | Top 10 products by revenue |
# MAGIC | `retail_gold.monthly_trends` | MoM revenue with growth % |
# MAGIC | `retail_gold.customer_segments` | Customers bucketed into spend tiers |
