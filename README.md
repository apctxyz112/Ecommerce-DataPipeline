# 🛒 Olist E-Commerce — End-to-End Medallion Data Pipeline

[![Data Pipeline CI](https://github.com/apctxyz112/Ecommerce-DataPipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/apctxyz112/Ecommerce-DataPipeline/actions)

Dự án **Data Engineering** xây dựng pipeline dữ liệu hoàn chỉnh theo kiến trúc **Medallion Lakehouse** (Bronze → Silver → Gold) trên bộ dữ liệu [Olist Brazilian E-Commerce](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) (~100K đơn hàng thực tế).

Pipeline áp dụng đầy đủ các kỹ thuật chuẩn công nghiệp: **Incremental Load**, **CDC (Change Data Capture)**, **Delta Lake ACID MERGE**, **SCD Type 2**, **Star Schema**, **Data Quality Testing**, và được điều phối bằng **Apache Airflow**.

---

## 📐 Kiến trúc hệ thống

```
┌─────────────────────────────────────────────────────────────────────┐
│                        DATA SOURCES                                │
│  ┌──────────────────┐    ┌──────────────────────────────────────┐   │
│  │  Kaggle Olist     │    │  Demo Generator (Faker)              │   │
│  │  9 CSV (~100K)    │    │  New orders + CDC updates (SCD2)     │   │
│  └────────┬─────────┘    └──────────────┬───────────────────────┘   │
│           │     split_batches.py        │  generate_demo_data.py    │
│           └──────────┬──────────────────┘                           │
│                      ▼                                              │
│              data_batches/                                          │
│           batch_01, batch_02, ...                                   │
└──────────────────────┬──────────────────────────────────────────────┘
                       │
          ┌────────────┴────────────┐
          │  Apache Airflow (DAG)   │
          │  or CLI: run_pipeline.py│
          └────────────┬────────────┘
                       ▼
┌──────────────────────────────────────────────────────────────────────┐
│  BRONZE (Delta Lake)                                                │
│  cdc_to_bronze.py — Incremental batch ingestion, watermark tracking │
└──────────────────────┬───────────────────────────────────────────────┘
                       ▼
┌──────────────────────────────────────────────────────────────────────┐
│  SILVER (Delta Lake + Polars)                                       │
│  bronze_to_silver.py — Data cleaning, type casting, Delta MERGE     │
└──────────────────────┬───────────────────────────────────────────────┘
                       ▼
┌──────────────────────────────────────────────────────────────────────┐
│  GOLD (Snowflake + dbt Core)                                        │
│  snowflake_loader.py — PUT/COPY INTO Parquet staging                │
│  dbt Core — Staging views → SCD2 Snapshots → Star Schema → Tests   │
└──────────────────────┬───────────────────────────────────────────────┘
                       ▼
┌──────────────────────────────────────────────────────────────────────┐
│  BI & ANALYTICS                                                     │
│  Snowflake Snowsight / Power BI / Tableau / Streamlit Dashboard     │
└──────────────────────────────────────────────────────────────────────┘
```

---

## ⚙️ Kỹ thuật Data Engineering

| Kỹ thuật | Mô tả | Vị trí |
|---|---|---|
| **Incremental Load** | Watermark tracking — chỉ nạp batch chưa xử lý, không reload toàn bộ | Bronze ingestion |
| **CDC Simulation** | Sinh dữ liệu thay đổi: đổi địa chỉ khách hàng/seller, cập nhật trạng thái đơn | Demo Generator |
| **Delta Lake ACID MERGE** | Upsert dữ liệu mới vào bảng Silver bằng MERGE, đảm bảo ACID trên file system | Silver layer |
| **SCD Type 2** | Lưu lịch sử thay đổi dimension (customers, sellers) qua dbt Snapshots | dbt Snapshots |
| **Star Schema** | 5 Dimensions + 2 Facts + 3 BI Marts — thiết kế chuẩn Kimball | dbt Marts (Gold) |
| **Incremental Materialization** | `fct_orders`, `fct_order_items` chỉ merge dòng mới dựa trên `updated_at` | dbt Incremental |
| **Data Quality Testing** | 19 tests: not_null, unique, accepted_values, relationships, custom assertions | dbt Tests |
| **ELT Pattern** | Load raw → warehouse trước, transform trong warehouse bằng dbt | Silver → Snowflake |
| **Orchestration** | DAG 4 task tuyến tính, schedule hàng ngày, retry tự động | Apache Airflow |

---

## 📁 Cấu trúc dự án

```
ecommerce-data-pipeline/
│
├── data kaggle/                         # 9 CSV gốc từ Kaggle Olist
│
├── scripts/
│   ├── split_batches.py                 # Chia data gốc thành N batch theo thời gian
│   ├── generate_demo_data.py            # Gen dữ liệu mới + CDC updates (Faker)
│   └── setup_snowflake.sql              # DDL khởi tạo Snowflake (chạy 1 lần)
│
├── src/
│   ├── config.py                        # Cấu hình trung tâm (.env, paths, Snowflake)
│   ├── ingestion/
│   │   └── cdc_to_bronze.py             # Batch → Bronze Delta Lake (incremental)
│   ├── processing/
│   │   └── bronze_to_silver.py          # Bronze → Silver (Polars cleaning + Delta MERGE)
│   └── warehouse/
│       ├── snowflake_loader.py          # Silver → Snowflake (PUT/COPY INTO Parquet)
│       └── silver_to_gold_stage.py      # Silver → DuckDB (local fallback)
│
├── dbt_project/
│   ├── dbt_project.yml                  # dbt project config
│   ├── profiles.yml                     # Dual target: dev (DuckDB) + snowflake
│   ├── macros/
│   │   └── cross_db.sql                 # Macros tương thích Snowflake/DuckDB
│   ├── models/
│   │   ├── staging/                     # 8 staging views + sources.yml
│   │   │   ├── stg_orders.sql
│   │   │   ├── stg_order_items.sql
│   │   │   ├── stg_order_payments.sql
│   │   │   ├── stg_order_reviews.sql
│   │   │   ├── stg_customers.sql
│   │   │   ├── stg_sellers.sql
│   │   │   ├── stg_products.sql
│   │   │   └── stg_geolocation.sql
│   │   └── marts/                       # Star Schema (Gold)
│   │       ├── dim_customers.sql        # SCD Type 2 (from snapshot)
│   │       ├── dim_sellers.sql          # SCD Type 2 (from snapshot)
│   │       ├── dim_products.sql         # SCD Type 1 + category translation
│   │       ├── dim_date.sql             # Calendar dimension (generated)
│   │       ├── dim_geolocation.sql
│   │       ├── fct_orders.sql           # Incremental merge on order_id
│   │       ├── fct_order_items.sql      # Incremental merge on order_id + item
│   │       ├── mart_daily_revenue.sql   # Doanh thu theo ngày/trạng thái
│   │       ├── mart_seller_performance.sql  # Hiệu suất người bán
│   │       └── mart_customer_rfm.sql    # Phân khúc RFM khách hàng
│   ├── snapshots/
│   │   ├── snap_customers_scd2.sql      # SCD2 tracking customer address changes
│   │   └── snap_sellers_scd2.sql        # SCD2 tracking seller location changes
│   └── tests/
│       └── assert_positive_order_revenue.sql
│
├── airflow/
│   └── dags/
│       └── olist_medallion_dag.py       # Airflow DAG (4 tasks)
│
├── dashboard/
│   └── app.py                           # Streamlit BI Dashboard (DuckDB)
│
├── tests/
│   └── test_pipeline.py                 # 3 pytest integration tests
│
├── run_pipeline.py                      # CLI orchestrator (--target local|snowflake)
├── docker-compose.airflow.yml           # Airflow trên Docker Compose
├── requirements.txt                     # Python dependencies
├── pyproject.toml                       # pytest config
├── .env.example                         # Template biến môi trường
├── .gitignore
└── .github/workflows/ci.yml            # GitHub Actions CI
```

---

## 🚀 Hướng dẫn cài đặt & cấu hình

### 1. Clone repository & tạo môi trường ảo

```bash
git clone https://github.com/apctxyz112/Ecommerce-DataPipeline.git
cd Ecommerce-DataPipeline

python -m venv .venv

# Windows PowerShell
.\.venv\Scripts\Activate.ps1

# Linux / macOS
source .venv/bin/activate

pip install -r requirements.txt
```

### 2. Cấu hình biến môi trường

```bash
cp .env.example .env    # hoặc: copy .env.example .env (Windows)
```

Chỉnh sửa file `.env` với thông tin tài khoản Snowflake:

```ini
SNOWFLAKE_ACCOUNT=your_account_identifier    # VD: KCXSMSY-TH54040
SNOWFLAKE_USER=your_username
SNOWFLAKE_PASSWORD=your_password
SNOWFLAKE_ROLE=ACCOUNTADMIN
SNOWFLAKE_WAREHOUSE=COMPUTE_WH
SNOWFLAKE_DATABASE=OLIST_DW
SNOWFLAKE_SCHEMA=GOLD
PIPELINE_TARGET=snowflake                    # hoặc "local" nếu chạy offline
```

### 3. Khởi tạo Snowflake (chạy 1 lần)

Mở **Snowflake Snowsight → SQL Worksheet**, paste nội dung file [`scripts/setup_snowflake.sql`](scripts/setup_snowflake.sql), nhấn **Run All**.

Script sẽ tạo:
- Warehouse `COMPUTE_WH` (X-Small, auto-suspend 60s)
- Database `OLIST_DW`
- Schemas: `RAW_BRONZE`, `SILVER`, `SNAPSHOTS`, `GOLD`
- File format `PARQUET_FMT` và Stage `@RAW_BRONZE.OLIST_STAGE`

---

## 🏃 Hướng dẫn chạy Pipeline

### Bước 1 — Chuẩn bị dữ liệu batch

```bash
# Chia dữ liệu gốc (9 CSV) thành 5 batch theo thứ tự thời gian
python scripts/split_batches.py --mode batches --num-batches 5

# Hoặc: xuất toàn bộ vào 1 batch duy nhất
python scripts/split_batches.py --mode full
```

### Bước 2 — (Tùy chọn) Gen thêm dữ liệu demo cho SCD2 & Incremental

```bash
python scripts/generate_demo_data.py \
    --num-orders 200 \
    --customer-updates 10 \
    --seller-updates 5 \
    --order-updates 10
```

Mỗi lần chạy sẽ sinh thư mục `data_batches/batch_generated_<timestamp>/` chứa:
- **Đơn hàng mới** (synthetic từ Faker)
- **CDC UPDATE — customers/sellers**: mô phỏng đổi địa chỉ → trigger SCD Type 2
- **CDC UPDATE — orders**: mô phỏng cập nhật trạng thái → trigger Incremental MERGE

### Bước 3 — Chạy Pipeline

**Cách 1: CLI trực tiếp (khuyên dùng khi demo)**

```bash
# Chạy full pipeline lên Snowflake (reset toàn bộ state)
python run_pipeline.py --target snowflake --reset

# Chạy tăng dần (chỉ xử lý batch mới)
python run_pipeline.py --target snowflake

# Chạy offline (DuckDB local, không cần Snowflake)
python run_pipeline.py --target local --reset
```

**Cách 2: Apache Airflow (Docker Compose)**

```bash
docker compose -f docker-compose.airflow.yml up -d
```

Mở `http://localhost:8080` → đăng nhập `admin / admin` → Trigger DAG `olist_medallion_pipeline`.

### Bước 4 — Kiểm thử & Dashboard

```bash
# Chạy integration tests
pytest -v

# Mở BI Dashboard (khi dùng target local/DuckDB)
streamlit run dashboard/app.py
```

Khi chạy target `snowflake`, dữ liệu Gold sẵn sàng truy vấn trực tiếp trên **Snowflake Snowsight** hoặc kết nối qua **Power BI / Tableau / Looker**.

---

## 🔄 Pipeline Flow chi tiết

```
run_pipeline.py / Airflow DAG
│
├── Step 1: Ingest → Bronze (Delta Lake)
│   ├── Quét data_batches/ tìm batch chưa xử lý (watermark tracking)
│   ├── Đọc CSV từ mỗi batch, ghi vào Delta Lake tables (Bronze)
│   └── Cập nhật watermarks.json (batch đã nạp + Delta version)
│
├── Step 2: Bronze → Silver (Delta Lake + Polars)
│   ├── Đọc incremental Delta versions từ Bronze (chỉ dữ liệu mới)
│   ├── Polars cleaning: cast types, xử lý null, deduplicate
│   └── Delta MERGE upsert vào Silver tables (ACID transaction)
│
├── Step 3: Silver → Warehouse
│   ├── [Snowflake] Export Silver → Parquet → PUT @OLIST_STAGE → COPY INTO RAW_SILVER
│   └── [Local]     Load Silver Delta → DuckDB raw_silver schema
│
└── Step 4: dbt Core Transformations
    ├── dbt run --select staging    → 8 staging views
    ├── dbt snapshot                → 2 SCD Type 2 snapshots
    ├── dbt run --select marts      → 10 mart models (5 dims + 2 facts + 3 BI)
    └── dbt test                    → 19 data quality tests
```

---

## 🗄️ Star Schema (Gold Layer)

```mermaid
erDiagram
    DIM_CUSTOMERS {
        string customer_sk PK
        string customer_id
        string customer_city
        string customer_state
        timestamp dbt_valid_from
        timestamp dbt_valid_to
        boolean is_current
    }
    DIM_SELLERS {
        string seller_sk PK
        string seller_id
        string seller_city
        string seller_state
        boolean is_current
    }
    DIM_PRODUCTS {
        string product_id PK
        string category_name
        string category_name_english
        float weight_g
    }
    DIM_DATE {
        date date_key PK
        int year
        int month
        int day_of_week
        boolean is_weekend
    }
    FCT_ORDERS {
        string order_id PK
        string customer_id FK
        date order_date FK
        string order_status
        float total_payment_value
        int item_count
        int delivery_days
        boolean is_late_delivery
    }
    FCT_ORDER_ITEMS {
        string order_id FK
        string product_id FK
        string seller_id FK
        float price
        float freight_value
    }

    FCT_ORDERS ||--o{ DIM_CUSTOMERS : "customer_id"
    FCT_ORDERS ||--o{ DIM_DATE : "order_date"
    FCT_ORDER_ITEMS ||--o{ FCT_ORDERS : "order_id"
    FCT_ORDER_ITEMS ||--o{ DIM_PRODUCTS : "product_id"
    FCT_ORDER_ITEMS ||--o{ DIM_SELLERS : "seller_id"
```

### BI Marts

| Mart | Mô tả |
|---|---|
| `mart_daily_revenue` | Doanh thu, số đơn, giá trị trung bình theo ngày và trạng thái |
| `mart_seller_performance` | Số đơn, doanh thu, điểm review trung bình theo seller |
| `mart_customer_rfm` | Phân khúc khách hàng theo Recency - Frequency - Monetary |

---

## 🧪 Data Quality Tests

| # | Test | Model | Loại |
|---|---|---|---|
| 1-2 | `unique` + `not_null` | `dim_customers.customer_sk` | Schema |
| 3 | `not_null` | `dim_customers.customer_id` | Schema |
| 4-5 | `unique` + `not_null` | `dim_sellers.seller_sk` | Schema |
| 6-7 | `unique` + `not_null` | `dim_products.product_id` | Schema |
| 8-9 | `unique` + `not_null` | `dim_date.date_key` | Schema |
| 10-11 | `unique` + `not_null` | `fct_orders.order_id` | Schema |
| 12 | `not_null` | `fct_orders.customer_id` | Schema |
| 13 | `accepted_values` | `fct_orders.order_status` | Schema |
| 14-15 | `not_null` | `fct_order_items.order_id`, `.product_id` | Schema |
| 16 | `relationships` | `fct_order_items.product_id → dim_products` | Referential |
| 17 | `not_null` | `dim_customers.is_current` | Schema |
| 18 | `not_null` | `dim_sellers.seller_id` | Schema |
| 19 | `assert_positive_order_revenue` | `fct_orders` | Custom |

---

## 🛠️ Tech Stack

| Layer | Công nghệ |
|---|---|
| **Language** | Python 3.12+ |
| **Data Lake** | Delta Lake (`deltalake` + `pyarrow`) |
| **Processing** | Polars (cleaning, type casting) |
| **Data Warehouse** | Snowflake (Cloud) |
| **ELT Transform** | dbt Core (`dbt-snowflake`) |
| **Orchestration** | Apache Airflow 2.10 (Docker Compose) |
| **BI Dashboard** | Streamlit + Plotly |
| **Data Generator** | Faker |
| **Local Fallback** | DuckDB + `dbt-duckdb` |
| **CI/CD** | GitHub Actions |
| **Version Control** | Git + GitHub |

---

## 📊 Demo kết quả Pipeline

Sau khi chạy full pipeline với toàn bộ dữ liệu Olist + 2 batch demo CDC:

```
================ PIPELINE VERIFICATION SUMMARY ================
  - Gold fct_orders rows:                        99,791
  - Gold fct_order_items rows:                   113,099
  - Gold dim_customers total (with SCD2 history): 99,791
  - Gold dim_sellers total (with SCD2 history):    3,095
  - Gold mart_daily_revenue rows:                  2,156
  - Gold mart_seller_performance rows:             3,064
  - Gold mart_customer_rfm rows:                  95,340
================================================================

dbt:  PASS=8 staging + PASS=2 snapshots + PASS=10 marts + PASS=19 tests
pytest: 3/3 passed
```

---

## 📄 License

MIT
