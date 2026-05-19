# Retail Demo — Medallion Architecture on Databricks

A self-contained Databricks demo that ingests retail CSV data and builds a
Bronze → Silver → Gold Delta Lake pipeline, ending in five analytics-ready KPI tables.

---

## Repository Structure

```
retail-demo/
├── sample_data/
│   ├── products.csv       # 20 products across 8 categories
│   ├── customers.csv      # 25 customers across the US
│   └── sales.csv          # 180 transactions covering Jan–Dec 2024
├── bronze_ingestion.py    # Layer 1 — raw ingest with metadata columns
├── silver_transform.py    # Layer 2 — cleanse, cast types, enrich
├── gold_kpis.py           # Layer 3 — business KPIs & segments
└── README.md
```

---

## Prerequisites

| Requirement | Notes |
|---|---|
| Databricks workspace | Any cloud — AWS, Azure, GCP |
| Cluster runtime | DBR 13.3 LTS or later (includes Delta 2.4+) |
| Unity Catalog (optional) | Scripts use the legacy `spark.sql` `CREATE DATABASE` approach and work without UC |

---

## Quick Start

### 1. Upload sample data

Upload the `sample_data/` folder to DBFS:

```bash
# Using the Databricks CLI
databricks fs mkdirs dbfs:/FileStore/retail-demo/sample_data
databricks fs cp sample_data/products.csv  dbfs:/FileStore/retail-demo/sample_data/
databricks fs cp sample_data/customers.csv dbfs:/FileStore/retail-demo/sample_data/
databricks fs cp sample_data/sales.csv     dbfs:/FileStore/retail-demo/sample_data/
```

Or drag-and-drop via **Workspace → Data → DBFS → FileStore**.

### 2. Import notebooks

Import each `.py` file as a Databricks notebook:

1. Open your workspace.
2. Click **Import** (three-dot menu on a folder).
3. Select **File** and upload `bronze_ingestion.py`, `silver_transform.py`, `gold_kpis.py`.
4. Databricks detects `# COMMAND ----------` cells automatically.

### 3. Run in order

Attach all three notebooks to the same cluster and run them **sequentially**:

```
bronze_ingestion.py   →   silver_transform.py   →   gold_kpis.py
```

Each script creates its own database if it doesn't exist, so there is no
manual schema setup required.

---

## Data Model

### Bronze (`retail_bronze`)

Raw tables with two added metadata columns:

| Column | Description |
|---|---|
| `_ingested_at` | Timestamp when the row was written |
| `_source_file` | Original CSV filename |

Tables: `products`, `customers`, `sales`

### Silver (`retail_silver`)

Cleansed and type-safe tables. Key transformations:

- Duplicates dropped; nulls on key columns filtered out.
- `unit_price` cast to `DECIMAL(10,2)`.
- `sale_date` / `signup_date` cast to `DATE`.
- `discount_pct` defaults to `0` when null.
- `full_name` derived from first + last name.
- `email` normalised to lowercase.
- `sales` enriched with `unit_price`, `category`, and computed `line_revenue`.
- Calendar columns added: `sale_year`, `sale_month`, `sale_week`.

Tables: `products`, `customers`, `sales`

### Gold (`retail_gold`)

| Table | Grain | Key Columns |
|---|---|---|
| `kpi_summary` | Full period (1 row) | `total_revenue`, `total_orders`, `avg_order_value` |
| `revenue_by_category` | Category | `revenue`, `units_sold`, `revenue_rank` |
| `top_products` | Product (top 10) | `revenue`, `units_sold`, `rank` |
| `monthly_trends` | Year-Month | `revenue`, `orders`, `mom_growth_pct` |
| `customer_segments` | Customer | `total_spend`, `spend_tier` (Bronze/Silver/Gold/Platinum) |

---

## Spend Tier Thresholds

| Tier | Total Spend |
|---|---|
| Platinum | ≥ $300 |
| Gold | $150 – $299 |
| Silver | $75 – $149 |
| Bronze | < $75 |

---

## Customisation

- **Different source path**: change `SOURCE_BASE` in `bronze_ingestion.py`.
- **Different database names**: change `BRONZE_DB` / `SILVER_DB` / `GOLD_DB` at the top of each script.
- **Unity Catalog**: prefix database names with a catalog, e.g. `my_catalog.retail_bronze`, and replace `CREATE DATABASE` with `CREATE SCHEMA`.
- **Scheduled pipeline**: wrap each notebook in a Databricks Workflow with three sequential tasks.

---

## Sample Output (Gold Layer)

```
=== kpi_summary ===
total_revenue  total_orders  unique_customers  total_units_sold  avg_order_value
13,247.42      180           25                476               73.60

=== revenue_by_category (top 3) ===
category      revenue    units_sold  revenue_rank
Electronics   4,499.30   42          1
Sports        1,823.14   68          2
Appliances    1,312.40   23          3
```

---

## Troubleshooting

| Issue | Fix |
|---|---|
| `Path does not exist` | Verify the DBFS upload path matches `SOURCE_BASE` in `bronze_ingestion.py` |
| `Table not found` | Run scripts in order: bronze → silver → gold |
| `AnalysisException: Database already exists` | Safe to ignore — `CREATE DATABASE IF NOT EXISTS` is idempotent |
| Cluster type errors | Use a standard (non-serverless) cluster for legacy Hive metastore support |
