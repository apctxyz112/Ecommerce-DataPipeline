# Olist E-Commerce — End-to-End Medallion Data Pipeline

> **Dự án Data Engineering hoàn chỉnh** trên bộ dữ liệu [Olist Brazilian E-Commerce](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) (~99,441 đơn hàng), áp dụng chuẩn công nghiệp: **Incremental Load**, **Delta Lake ACID MERGE**, **SCD Type 2 (dbt Snapshots)**, **Star Schema & BI Marts**, điều phối bằng **Apache Airflow**, và xử lý trên **Snowflake + dbt Core**.

---

## Kiến trúc hệ thống

```
[1. Nguồn dữ liệu & Demo Generator]
   ├── data kaggle/                      (9 CSV gốc từ Kaggle Olist)
   ├── scripts/split_batches.py          (Chia thành N batch hoặc xuất full)
   └── scripts/generate_demo_data.py     (Gen đơn mới + CDC updates cho SCD2)
        │
        ▼  Điều phối: Apache Airflow (airflow/dags/) hoặc CLI (run_pipeline.py)
[2. Data Lake — Bronze (Delta Lake)]
   └── src/ingestion/cdc_to_bronze.py    (Nạp tăng dần, watermark tracking)
        │
        ▼
[3. Data Lake — Silver (Delta Lake + Polars)]
   └── src/processing/bronze_to_silver.py (Làm sạch, cast, Delta MERGE upsert)
        │
        ▼  ELT: PUT Parquet -> @OLIST_STAGE -> COPY INTO
[4. Data Warehouse — Snowflake (OLIST_DW)]
   ├── RAW_SILVER    (Staging tables từ Silver Parquet)
   ├── SNAPSHOTS     (SCD Type 2: snap_customers, snap_sellers)
   └── GOLD          (Star Schema: dim_*, fct_*, mart_*)
        │
        ▼  Transform & Test: dbt Core (dbt-snowflake CLI)
[5. BI & Báo cáo]
   └── Snowflake Snowsight / Power BI / Tableau / Streamlit (dashboard/app.py)
```

### Kỹ thuật Data Engineering được áp dụng

| Kỹ thuật | Vị trí | Chi tiết |
|---|---|---|
| **Incremental Load** | Bronze → Silver → Gold | Watermark tracking, chỉ nạp batch chưa xử lý |
| **Delta Lake ACID MERGE** | Silver layer | Upsert với Polars + `deltalake` MERGE |
| **SCD Type 2** | dbt Snapshots | `snap_customers_scd2`, `snap_sellers_scd2` |
| **Star Schema** | Gold layer (dbt Marts) | 5 Dimensions + 2 Facts + 3 BI Marts |
| **Data Quality Tests** | dbt Tests | 19 tests (not_null, unique, accepted_values, custom) |
| **CDC Simulation** | Demo Generator | Customer/seller relocations, order status updates |
| **ELT Pattern** | Silver → Snowflake | PUT/COPY INTO với Parquet staging |
| **Orchestration** | Airflow DAG | 4-task linear pipeline |

---

## Cấu trúc dự án

```
ecommerce-data-pipeline/
├── data kaggle/                    # 9 CSV gốc từ Kaggle
├── scripts/
│   ├── split_batches.py            # Chia data thành batches
│   ├── generate_demo_data.py       # Gen dữ liệu demo + CDC
│   └── setup_snowflake.sql         # DDL khởi tạo Snowflake
├── src/
│   ├── config.py                   # Cấu hình trung tâm
│   ├── ingestion/
│   │   └── cdc_to_bronze.py        # Nạp batches → Bronze Delta
│   ├── processing/
│   │   └── bronze_to_silver.py     # Cleaning + Delta MERGE → Silver
│   └── warehouse/
│       ├── snowflake_loader.py     # Upload Silver → Snowflake
│       └── silver_to_gold_stage.py # Load Silver → DuckDB (local)
├── dbt_project/
│   ├── dbt_project.yml
│   ├── profiles.yml                # Dual target: dev (DuckDB) & snowflake
│   ├── macros/cross_db.sql
│   ├── models/
│   │   ├── staging/                # 8 staging views + sources.yml
│   │   └── marts/                  # 5 dims + 2 facts + 3 BI marts
│   ├── snapshots/                  # SCD Type 2 (customers, sellers)
│   └── tests/                      # Custom data quality tests
├── airflow/
│   └── dags/olist_medallion_dag.py # Airflow DAG (4 tasks)
├── dashboard/
│   └── app.py                      # Streamlit BI dashboard (DuckDB)
├── tests/
│   └── test_pipeline.py            # Pytest integration tests
├── run_pipeline.py                 # CLI orchestrator
├── docker-compose.airflow.yml      # Airflow trên Docker
├── .env.example                    # Template cấu hình
├── requirements.txt
└── .github/workflows/ci.yml        # GitHub Actions CI
```

---

## Hướng dẫn cấu hình (Setup từ đầu)

### 1. Cài đặt môi trường Python

```powershell
cd "d:\Data Engineer SMD\ecommerce-data-pipeline"
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### 2. Cấu hình file `.env`

```powershell
copy .env.example .env
```

Mở `.env` và điền thông tin tài khoản Snowflake:

```ini
# Snowflake Connection
SNOWFLAKE_ACCOUNT=KCXSMSY-TH54040        # Account identifier
SNOWFLAKE_USER=PHONGNHDATA25
SNOWFLAKE_PASSWORD=your_password_here
SNOWFLAKE_ROLE=ACCOUNTADMIN
SNOWFLAKE_WAREHOUSE=COMPUTE_WH
SNOWFLAKE_DATABASE=OLIST_DW
SNOWFLAKE_SCHEMA=GOLD

# Execution mode
PIPELINE_TARGET=snowflake
```

### 3. Khởi tạo Snowflake (chạy 1 lần)

Mở **Snowflake Snowsight → SQL Worksheet**, paste nội dung file `scripts/setup_snowflake.sql` và nhấn **Run All**. Script tạo:
- Warehouse: `COMPUTE_WH`
- Database: `OLIST_DW`
- Schemas: `RAW_BRONZE`, `RAW_SILVER`, `SNAPSHOTS`, `GOLD`
- File format & Stage: `OLIST_PARQUET_FORMAT`, `@RAW_SILVER.OLIST_STAGE`

---

## Hướng dẫn chạy Pipeline (A-Z)

### Bước 1: Tạo dữ liệu Batch từ data gốc

```powershell
# Cách A: Chia thành 5 batch theo thời gian (demo Incremental Load)
.\.venv\Scripts\python.exe scripts/split_batches.py --mode batches --num-batches 5

# Cách B: Xuất 100% dữ liệu vào 1 batch duy nhất
.\.venv\Scripts\python.exe scripts/split_batches.py --mode full
```

### Bước 2: (Tùy chọn) Gen thêm dữ liệu demo — SCD Type 2 & Incremental

```powershell
.\.venv\Scripts\python.exe scripts/generate_demo_data.py \
    --num-orders 200 --customer-updates 10 --seller-updates 5 --order-updates 10
```

Mỗi lần chạy sẽ sinh `data_batches/batch_generated_<timestamp>/` chứa:
- Đơn hàng mới (Faker)
- CDC UPDATE: khách hàng/người bán đổi địa chỉ (trigger SCD2)
- CDC UPDATE: đơn hàng cập nhật trạng thái (trigger Incremental MERGE)

### Bước 3: Chạy Pipeline

**Cách 1 — CLI trực tiếp lên Snowflake (khuyên dùng khi demo):**

```powershell
# Chạy từ đầu (--reset xóa state/lakehouse cũ, nạp lại toàn bộ batch)
.\.venv\Scripts\python.exe run_pipeline.py --target snowflake --reset

# Chạy tăng dần (chỉ nạp batch mới)
.\.venv\Scripts\python.exe run_pipeline.py --target snowflake
```

**Cách 2 — Apache Airflow (Docker):**

```powershell
docker compose -f docker-compose.airflow.yml up -d
# Mở http://localhost:8080 (admin/admin) → Trigger DAG: olist_medallion_pipeline
```

**Cách 3 — Chế độ Local Offline (DuckDB, không cần Snowflake):**

```powershell
.\.venv\Scripts\python.exe run_pipeline.py --target local --reset
```

### Bước 4: Kiểm thử & Dashboard

```powershell
# Chạy kiểm thử tự động (3 pytest tests)
.\.venv\Scripts\pytest.exe -v

# Mở BI Dashboard (khi dùng local DuckDB)
.\.venv\Scripts\streamlit.exe run dashboard/app.py
```

---

## dbt Core — Chi tiết Models

### Staging (8 views)
Đọc từ `RAW_SILVER` (Snowflake) hoặc `raw_silver` (DuckDB), chuẩn hóa tên cột.

### Snapshots — SCD Type 2
| Snapshot | Source | Strategy | Unique Key | Check Cols |
|---|---|---|---|---|
| `snap_customers_scd2` | `stg_customers` | `check` | `customer_id` | `customer_city, customer_state` |
| `snap_sellers_scd2` | `stg_sellers` | `check` | `seller_id` | `seller_city, seller_state` |

### Marts — Star Schema
| Model | Type | Materialization |
|---|---|---|
| `dim_customers` | Dimension (SCD2) | table |
| `dim_sellers` | Dimension (SCD2) | table |
| `dim_products` | Dimension | table |
| `dim_date` | Dimension (generated) | table |
| `dim_geolocation` | Dimension | table |
| `fct_orders` | Fact (incremental) | incremental + merge |
| `fct_order_items` | Fact (incremental) | incremental + merge |
| `mart_daily_revenue` | BI Mart | table |
| `mart_seller_performance` | BI Mart | table |
| `mart_customer_rfm` | BI Mart (RFM) | table |

### Tests — 19 Data Quality Checks
- `not_null` trên primary keys và required fields
- `unique` trên primary keys
- `accepted_values` trên `order_status`
- Custom: `assert_positive_order_revenue`

---

## Tech Stack

| Layer | Technology |
|---|---|
| Data Source | Kaggle Olist CSV + Faker (demo generator) |
| Data Lake | Delta Lake (Bronze/Silver) |
| Processing | Polars + Delta MERGE |
| Data Warehouse | Snowflake (Cloud) |
| Transform & Test | dbt Core (dbt-snowflake) |
| Orchestration | Apache Airflow (Docker) |
| BI Dashboard | Streamlit + Plotly (DuckDB fallback) |
| CI/CD | GitHub Actions |
| Local Fallback | DuckDB + dbt-duckdb |
