"""Central configuration for the Olist E-Commerce Medallion Data Pipeline."""

import os
from pathlib import Path

from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")

RAW_CSV_DIR = BASE_DIR / "data kaggle"
BATCHES_DIR = BASE_DIR / "data_batches"

# Pipeline State (Processed batches & Delta versions)
STATE_DIR = BASE_DIR / "state"
WATERMARK_FILE = STATE_DIR / "watermarks.json"

# Lakehouse Layers (Delta Lake)
LAKEHOUSE_DIR = BASE_DIR / "lakehouse"
BRONZE_DIR = LAKEHOUSE_DIR / "bronze"
SILVER_DIR = LAKEHOUSE_DIR / "silver"

# Local DuckDB Warehouse (offline fallback)
WAREHOUSE_DIR = BASE_DIR / "warehouse"
GOLD_DB_PATH = WAREHOUSE_DIR / "olist_gold.duckdb"

# Snowflake Web Configuration
SNOWFLAKE_CONFIG = {
    "account": os.getenv("SNOWFLAKE_ACCOUNT", ""),
    "user": os.getenv("SNOWFLAKE_USER", ""),
    "password": os.getenv("SNOWFLAKE_PASSWORD", ""),
    "role": os.getenv("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
    "warehouse": os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
    "database": os.getenv("SNOWFLAKE_DATABASE", "OLIST_DW"),
    "schema": os.getenv("SNOWFLAKE_SCHEMA", "GOLD"),
}

# dbt Cloud (dbt Web) Configuration
DBT_CLOUD_CONFIG = {
    "base_url": os.getenv("DBT_CLOUD_BASE_URL", "https://jb682.us1.dbt.com").rstrip("/"),
    "api_token": os.getenv("DBT_CLOUD_API_TOKEN", ""),
    "account_id": os.getenv("DBT_CLOUD_ACCOUNT_ID", ""),
    "job_id": os.getenv("DBT_CLOUD_JOB_ID", ""),
}

# dbt Project
DBT_DIR = BASE_DIR / "dbt_project"

# Required on Windows local filesystem for delta-rs atomic log commits
DELTA_STORAGE_OPTIONS = {"allow_unsafe_rename": "true"}

OLTP_TABLES = [
    "orders",
    "order_items",
    "order_payments",
    "order_reviews",
    "customers",
    "sellers",
    "products",
    "product_category_translation",
    "geolocation",
]
