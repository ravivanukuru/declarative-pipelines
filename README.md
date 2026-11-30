# declarative-pipelines

A retail sales data pipeline on Databricks that turns raw regional sales, product and customer data into analytics-ready tables, using a **medallion architecture (Bronze → Silver → Gold)**.

## Project Overview

This project contains a **Lakeflow Spark Declarative Pipeline (SDP)** named `DLT_Pipeline` for a retail sales domain. The pipeline runs on serverless compute with Photon enabled, publishes to catalog `dltravi`, schema `dlt_schema`, and is triggered on demand (no schedule attached).

All pipeline source code lives under `DLT_root/transformations_sourcecode/`:

* `bronze/` — streaming ingestion of raw source tables with data-quality expectations
* `silver/` — enrichment + Auto CDC (SCD Type 1) deduplication/upserts
* `gold/` — star-schema dimensions with full history (SCD Type 2), a sales fact table, and an aggregated business reporting view
* `tutorial/` — standalone learning samples (core DLT components, dependency flow)
* `../utilities/utils.py` — shared helpers (e.g. `is_valid_email` UDF)

## Architecture

```mermaid
flowchart LR
  subgraph Sources
    S1[sales_east]
    S2[sales_west]
    S3[products]
    S4[customers]
  end
  subgraph Bronze
    B1[sales_stg]
    B2[products_stg]
    B3[customers_stg]
  end
  subgraph Silver
    SV1[sales_enr]
    SV2[products_enr]
    SV3[customers_enr]
  end
  subgraph Gold
    G1[fact_sales]
    G2[dim_products]
    G3[dim_customers]
    G4[business_sales]
  end
  S1 --> B1
  S2 --> B1
  S3 --> B2
  S4 --> B3
  B1 --> SV1 --> G1
  B2 --> SV2 --> G2
  B3 --> SV3 --> G3
  G1 --> G4
  G2 --> G4
  G3 --> G4
```

## Key Concepts Demonstrated

* Streaming tables and append flows (multi-region union into a single table)
* Data-quality expectations that drop invalid records
* Auto CDC for deduplication and upserts: **SCD Type 1** (latest state) and **SCD Type 2** (full history)
* Star-schema modeling: dimensions and a fact table
* Materialized view for business reporting
* Serverless compute with Photon, and Unity Catalog governance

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

1. Open the `DLT_Pipeline` pipeline in Databricks.
2. Click **Run**, or run individual files from the transformations folder to preview a single dataset.

## Results

**Design outcomes**

* 4 raw source tables (`sales_east`, `sales_west`, `products`, `customers`) transformed into **10 published datasets** across Bronze, Silver and Gold
* Two regional sales feeds merged into a single `sales_stg` table using **append flows**
* **5 data-quality expectations** enforced at ingestion (null keys, negative prices, missing customer names), dropping invalid records
* **2 SCD Type 2 dimensions** (`dim_customers`, `dim_products`) preserving full change history, plus **1 SCD Type 1 fact table** (`fact_sales`) holding the latest state per sale
* **1 materialized view** (`business_sales`) answering "total sales by region and category" without manual joins
* Runs on-demand on **serverless compute with Photon**, so there is no cluster to manage

**Run statistics** (from a full pipeline run)

| Dataset | Rows | Notes |
| --- | --- | --- |
| `sales_stg` | 38 | Raw records from the east and west feeds (16 distinct `sales_id`) |
| `sales_enr` | 16 | Deduplicated by `sales_id` with Auto CDC (SCD Type 1) |
| `fact_sales` | 16 | One row per sale (latest state) |
| `dim_customers` | 20 | 14 distinct customers, plus 6 historical versions (SCD Type 2) |
| `dim_products` | 20 | 12 distinct products, plus 8 historical versions (SCD Type 2) |
| `business_sales` | 9 | Total sales per region and category |

**Highlights**

* Auto CDC collapsed **38 ingested sales records into 16 unique sales**, removing 22 duplicate or updated records
* SCD Type 2 preserved change history: **6 extra customer versions and 8 extra product versions**

## What I Learned

* **SCD Type 1 vs Type 2:** use Type 1 where only the latest state matters (sales facts) and Type 2 where history matters (customer and product attributes).
* **Expectations:** dropping bad records at the Bronze layer keeps Silver and Gold clean without failing the whole run.
* **Views before CDC:** shaping data in an intermediate view and then applying Auto CDC keeps the logic readable and reusable across the Silver and Gold layers.
* **Declarative approach:** describing the datasets and letting the pipeline figure out dependency order is simpler than orchestrating notebooks by hand.

## Tech Stack

Databricks · Lakeflow Spark Declarative Pipelines · Delta Lake · Auto CDC · Unity Catalog · PySpark / SQL · Serverless compute (Photon)