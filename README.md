# 🛒 Enterprise E-Commerce Olist — Data Lakehouse Pipeline

> An end-to-end data engineering project built on **Databricks** and **Delta Lake**, implementing a **Medallion Architecture** (Bronze → Silver → Gold) to transform raw Brazilian e-commerce data into business-ready analytics.

---

## 📌 Overview

This project ingests the [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) from **Amazon S3** into a scalable data lakehouse on **Databricks**, processing over **100,000 orders** spanning 2016–2018 across multiple Brazilian marketplaces.

The pipeline models the full lifecycle of an e-commerce transaction — from order placement and payment to logistics, delivery, and customer reviews — and produces curated, analytics-ready aggregations for business decision-making.

---

## 🏗️ Architecture

<img width="1024" height="559" alt="image" src="https://github.com/user-attachments/assets/5e10d845-f84d-490c-bff1-1c9bc8d72619" />


All layers are backed by **Delta Lake**, enabling ACID transactions, schema evolution, time travel, and optimized query performance.

---

## 📂 Dataset

The Olist dataset consists of **9 relational tables** covering all dimensions of the e-commerce transaction lifecycle:

| Table | Description |
|---|---|
| `olist_orders_dataset` | Order status, timestamps, and customer mapping |
| `olist_order_items_dataset` | Products, sellers, prices, and freight per order |
| `olist_order_payments_dataset` | Payment type, installments, and transaction value |
| `olist_order_reviews_dataset` | Customer review scores and written feedback |
| `olist_customers_dataset` | Customer IDs and geographic locations |
| `olist_sellers_dataset` | Seller IDs and locations |
| `olist_products_dataset` | Product attributes (category, dimensions, weight) |
| `olist_geolocation_dataset` | Brazilian zip code to lat/lng mapping |
| `product_category_name_translation` | Portuguese → English category name mapping |

---

## ⚙️ Tech Stack

| Layer | Technology |
|---|---|
| **Compute & Orchestration** | Databricks (Apache Spark) |
| **Storage Format** | Delta Lake |
| **Raw Data Source** | Amazon S3 |
| **Language** | Python / PySpark |
| **Architecture Pattern** | Medallion (Bronze / Silver / Gold) |

---

## 🔄 Pipeline Stages

### 🥉 Bronze — Raw Ingestion
- Ingests all 9 Olist CSV datasets from **Amazon S3** into Delta tables
- Preserves raw data with no transformations (immutable source of truth)
- Enforces schema on read and captures ingestion metadata
- Provides ACID-compliant storage for all source tables

### 🥈 Silver — Cleansing & Transformation
- Deduplicates records and handles nulls/missing values
- Joins orders with customers, payments, reviews, and products
- Standardizes data types, timestamps, and categorical fields
- Translates product category names from Portuguese to English
- Derives key fields: delivery duration, late delivery flags, payment totals

### 🥇 Gold — Business Aggregations
- **Revenue Analytics:** Total GMV, average order value, revenue by category/state/time period
- **Delivery Performance:** On-time vs. late delivery rates, average shipping duration by seller/region
- **Customer Insights:** Review score distributions, satisfaction trends, repeat purchase behaviour
- **Seller Performance:** Order volume, average ratings, fulfilment speed per seller
- **Geospatial Analysis:** Customer and seller density by Brazilian state

---

## 📊 Key Business Insights Enabled

- 📦 **98,207+ orders** processed across multiple marketplaces
- 💰 Approximately **R$15.9 million** in total revenue modelled across the dataset
- 🌍 Customer and seller coverage across **all 26 Brazilian states**
- ⏱️ Average delivery time analysis enabling **logistics optimisation**
- ⭐ Review score trend analysis enabling **seller quality monitoring**

---

## 🚀 Getting Started

### Prerequisites
- Databricks workspace (Community Edition or above)
- Amazon S3 bucket with the Olist CSV files (download from [Kaggle](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce))
- Databricks cluster with Delta Lake support (DBR 10.0+)

### Setup

1. **Clone the repository**
   ```bash
   git clone https://github.com/prathamp03/Enterprise-E-Commerce-Olist.git
   ```

2. **Upload data to S3**  
   Upload all Olist CSV files to your S3 bucket and configure your Databricks cluster to have read access.

3. **Configure S3 path**  
   Update the source path variable in the Bronze ingestion notebook:
   ```python
   S3_SOURCE_PATH = "s3://your-bucket-name/olist-data/"
   ```

4. **Run notebooks in order**
   ```
   01_bronze_ingestion.py      ← Ingest from S3 → Delta (Bronze)
   02_silver_transformation.py ← Clean & join → Delta (Silver)
   03_gold_aggregations.py     ← Aggregate → Delta (Gold)
   ```

---

## 📁 Project Structure

```
Enterprise-E-Commerce-Olist/
│
├── Enterprise-E-Commerce-Olist/
│   ├── 01_bronze_ingestion.py       # Raw ingestion from S3 to Delta
│   ├── 02_silver_transformation.py  # Data cleansing and joins
│   └── 03_gold_aggregations.py      # Business-ready aggregations
│
├── manifest.mf                      # Project manifest
└── README.md
```

---

## 📐 Design Principles

- **Idempotency** — All pipeline stages can be re-run safely without duplicating data
- **ACID Compliance** — Delta Lake guarantees atomicity and consistency at every layer
- **Schema Evolution** — Delta handles upstream schema changes gracefully
- **Separation of Concerns** — Each medallion layer has a single, well-defined responsibility
- **Scalability** — PySpark-based transformations scale horizontally on Databricks clusters
