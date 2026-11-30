# declarative-pipelines

## Project Overview

This project contains a **Lakeflow Spark Declarative Pipeline (SDP)** named `DLT_Pipeline` that implements a **medallion architecture (Bronze → Silver → Gold)** for a retail sales domain. The pipeline runs on serverless compute with Photon enabled, publishes to catalog `dltravi`, schema `dlt_schema`, and is triggered on demand (no schedule attached).

All pipeline source code lives under `DLT_root/transformations_sourcecode/`:

* `bronze/` — streaming ingestion of raw source tables with data-quality expectations
* `silver/` — enrichment + Auto CDC (SCD Type 1) deduplication/upserts
* `gold/` — star-schema dimensions with full history (SCD Type 2), a sales fact table, and an aggregated business reporting view
* `tutorial/` — standalone learning samples (core DLT components, dependency flow)
* `../utilities/utils.py` — shared helpers (e.g. `is_valid_email` UDF)

## Data Flow, Step by Step

### 1. Bronze — raw ingestion (`bronze/`)

| File | Dataset | Source table | Transformation | Data quality rule (drop on violation) |
| --- | --- | --- | --- | --- |
| `ingestion_sales.py` | `sales_stg` (streaming table) | `dltravi.source.sales_east` and `dltravi.source.sales_west` | Two `append_flow`s (`east_sales`, `west_sales`) union both regions into one table | `sales_id IS NOT NULL` |
| `ingestion_products.py` | `products_stg` | `dltravi.source.products` | Pass-through streaming copy | `product_id IS NOT NULL`, `price >= 0` |
| `ingestion_customers.py` | `customers_stg` | `dltravi.source.customers` | Pass-through streaming copy | `customer_id IS NOT NULL`, `customer_name IS NOT NULL` |

### 2. Silver — enrichment + deduplication (`silver/`)

Each domain is first shaped in an intermediate **view**, then merged into a streaming table via **Auto CDC (SCD Type 1)** — latest record per key wins, keyed and ordered by a sequence column:

| File | View | Output table | Enrichment | CDC key | Sequenced by |
| --- | --- | --- | --- | --- | --- |
| `transform_sales.py` | `sales_enr_view` | `sales_enr` | Adds `total_amount = quantity * amount` | `sales_id` | `sale_timestamp` |
| `transform_products.py` | `products_enr_view` | `products_enr` | Casts `price` to integer | `product_id` | `last_updated` |
| `transform_customer.py` | `customers_enr_view` | `customers_enr` | Uppercases `customer_name` | `customer_id` | `last_updated` |

### 3. Gold — dimensional model (`gold/`)

| File | Output table | Built from | Logic |
| --- | --- | --- | --- |
| `dim_customers.py` | `dim_customers` (SCD Type 2) | `customers_enr_view` | Auto CDC keyed on `customer_id`, sequenced by `last_updated` — keeps full change history |
| `dim_products.py` | `dim_products` (SCD Type 2) | `products_enr_view` | Auto CDC keyed on `product_id`, sequenced by `last_updated` — keeps full change history |
| `fact_sales.py` | `fact_sales` (SCD Type 1) | `sales_enr_view` | Auto CDC keyed on `sales_id`, sequenced by `sale_timestamp` — latest state per sale |
| `business_sales.py` | `business_sales` (materialized view) | `fact_sales` ⋈ `dim_customers` ⋈ `dim_products` | Inner joins on `customer_id`/`product_id`, then aggregates `SUM(total_amount)` grouped by `region` and `category` as `total_sales` |

## Source → Output Summary

**Sources:** `dltravi.source.sales_east`, `dltravi.source.sales_west`, `dltravi.source.products`, `dltravi.source.customers`

**Outputs (published to `dltravi.dlt_schema`):** `sales_stg`, `products_stg`, `customers_stg`, `sales_enr`, `products_enr`, `customers_enr`, `dim_customers`, `dim_products`, `fact_sales`, `business_sales`

## Running the Pipeline

* Open the `DLT_Pipeline` pipeline and click **Run** (or run individual files from the transformations folder to preview a single dataset).
* The two `ST-sql_warehouse.stg.*` pipelines in this workspace are DBSQL-managed streaming-table pipelines — unrelated to this project.