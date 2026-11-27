# Olist E-Commerce End-to-End Medallion Data Pipeline (Snowflake + dbt Web + Airflow)

Dự án Data Engineering hoàn chỉnh trên bộ dữ liệu Olist (`data kaggle/`), áp dụng chuẩn **Incremental Load**, **Delta Lake ACID `MERGE`**, **SCD Type 1 & Type 2 (dbt Snapshots)**, **Star Schema & BI Marts**, điều phối bằng **Apache Airflow** và lưu trữ/xử lý trên **Snowflake Web + dbt Web (dbt Cloud)**.

---

## Kiến trúc hệ thống

```
[1. Nguồn dữ liệu & Demo Generator (data kaggle/ -> data_batches/)]
   ├── scripts/split_batches.py       (Chia dữ liệu gốc thành N batch hoặc xuất full)
   └── scripts/generate_demo_data.py  (Gen đơn mới + CDC Update cho SCD2 & Incremental)
        │
        ▼  Điều phối: Apache Airflow (airflow/dags/olist_medallion_dag.py)
[2. Data Lake — Bronze (Delta Lake)]
   └── src/ingestion/cdc_to_bronze.py (Nạp tăng dần theo batch chưa xử lý)
        │
        ▼
[3. Data Lake — Silver (Delta Lake + Polars)]
   └── src/processing/bronze_to_silver.py (Làm sạch, deduplicate, Delta ACID MERGE)
        │
        ▼  ELT Loader (PUT Parquet -> @RAW_SILVER.OLIST_STAGE -> COPY INTO)
[4. Data Warehouse — Snowflake Web (OLIST_DW)]
   ├── RAW_SILVER   (Bảng staging từ Silver Parquet)
   ├── SNAPSHOTS    (SCD Type 2: snap_customers_scd2, snap_sellers_scd2)
   └── GOLD         (dim_customers, dim_sellers, dim_products, dim_date,
                     fct_orders [incremental], fct_order_items [incremental],
                     mart_daily_revenue, mart_seller_performance, mart_customer_rfm)
        ▲
        │  Transform & Test: dbt Cloud (dbt Web) hoặc dbt-snowflake CLI
[5. BI & Báo cáo]
   └── Snowflake Snowsight / Power BI / Tableau / Streamlit (dashboard/app.py)
```

---

## Phần 1: Hướng dẫn cấu hình

### 1.1. Cài đặt môi trường Python
Mở PowerShell tại thư mục gốc dự án:
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### 1.2. Cấu hình file `.env`
Sao chép từ `.env.example` thành `.env`:
```powershell
copy .env.example .env
```
Mở `.env` và điền thông tin tài khoản **Snowflake Web** (và **dbt Cloud** nếu muốn Airflow/CLI tự trigger job trên dbt Web):
```ini
# Snowflake Web Connection
SNOWFLAKE_ACCOUNT=KCXSMSY-TH54040
SNOWFLAKE_USER=PHONGNHDATA25
SNOWFLAKE_PASSWORD=your_password_here
SNOWFLAKE_ROLE=ACCOUNTADMIN
SNOWFLAKE_WAREHOUSE=COMPUTE_WH
SNOWFLAKE_DATABASE=OLIST_DW
SNOWFLAKE_SCHEMA=GOLD

# dbt Cloud (dbt Web) API Integration (tùy chọn)
DBT_CLOUD_API_TOKEN=
DBT_CLOUD_ACCOUNT_ID=
DBT_CLOUD_JOB_ID=

# Chế độ mặc định: "snowflake" hoặc "local"
PIPELINE_TARGET=snowflake
```

### 1.3. Khởi tạo Snowflake Web (chạy 1 lần)
Bạn có thể chạy tự động bằng Python hoặc chạy tay trên Snowflake Web:
- **Cách 1 (Trên Snowflake Web / Snowsight)**: Mở **SQL Worksheet**, copy nội dung file [scripts/setup_snowflake.sql](scripts/setup_snowflake.sql) và nhấn **Run All**.
- **Cách 2 (Tự động qua CLI)**: Đã tích hợp sẵn Warehouse `COMPUTE_WH`, Database `OLIST_DW`, các schema `RAW_BRONZE`, `RAW_SILVER`, `SNAPSHOTS`, `GOLD`.

### 1.4. Kết nối dbt Web (dbt Cloud)
1. Đăng nhập **dbt Cloud** -> tạo Project mới -> kết nối tới repository Git của bạn.
2. Tại mục **Project subdirectory**, nhập: `dbt_project`.
3. Cấu hình **Connection**: chọn **Snowflake**, nhập Account, User, Password, Role `ACCOUNTADMIN`, Warehouse `COMPUTE_WH`, Database `OLIST_DW`, Schema `GOLD`.
4. Tạo **Deployment Job** trên dbt Cloud với các lệnh:
   ```bash
   dbt run --select staging
   dbt snapshot
   dbt run --select marts
   dbt test
   ```
5. (Tùy chọn) Lấy `DBT_CLOUD_API_TOKEN`, `DBT_CLOUD_ACCOUNT_ID`, `DBT_CLOUD_JOB_ID` điền vào `.env` để Airflow hoặc `run_pipeline.py --dbt-cloud` tự động kích hoạt Job trên dbt Web.

---

## Phần 2: Hướng dẫn chạy lại từ đầu (A-Z)

### Bước 1: Tạo dữ liệu Batch từ bộ data gốc (`data kaggle/`)
Chọn **1 trong 2** cách:
```powershell
# Cách A: Chia dữ liệu gốc (99,441 đơn) thành 5 batch theo thời gian để demo Incremental
.\.venv\Scripts\python.exe scripts/split_batches.py --mode batches --num-batches 5

# Cách B: Đưa 100% dữ liệu gốc vào 1 batch duy nhất
.\.venv\Scripts\python.exe scripts/split_batches.py --mode full
```

### Bước 2: Gen thêm dữ liệu mới & CDC Updates để demo SCD Type 2
Mỗi lần muốn mô phỏng dữ liệu ngày mới (đơn mới + khách hàng/người bán đổi địa chỉ + đơn hàng cập nhật trạng thái):
```powershell
.\.venv\Scripts\python.exe scripts/generate_demo_data.py --num-orders 200 --customer-updates 10 --seller-updates 5 --order-updates 10
```
Dữ liệu mới sẽ được sinh vào `data_batches/batch_generated_<timestamp>/`.

### Bước 3: Chạy Pipeline (chọn 1 trong 3 cách)

1. **Chạy trực tiếp lên Snowflake Web bằng CLI (khuyên dùng khi demo nhanh)**:
   ```powershell
   # Chạy lại từ đầu (--reset xóa state/lakehouse cũ để nạp lại toàn bộ các batch hiện có)
   .\.venv\Scripts\python.exe run_pipeline.py --target snowflake --reset

   # Hoặc chạy tăng dần (chỉ nạp các batch mới sinh thêm từ Bước 2):
   .\.venv\Scripts\python.exe run_pipeline.py --target snowflake

   # Nếu muốn trigger dbt Cloud (dbt Web) thay vì chạy dbt CLI local:
   .\.venv\Scripts\python.exe run_pipeline.py --target snowflake --dbt-cloud
   ```

2. **Chạy điều phối bằng Apache Airflow (Docker)**:
   ```powershell
   docker compose -f docker-compose.airflow.yml up -d
   ```
   - Mở trình duyệt tại `http://localhost:8080` (tài khoản mặc định: `admin` / `admin`).
   - Bật và bấm **Trigger DAG** `olist_medallion_snowflake_pipeline`.

3. **Chạy chế độ Local Offline (DuckDB - không cần Snowflake)**:
   ```powershell
   .\.venv\Scripts\python.exe run_pipeline.py --target local --reset
   ```

### Bước 4: Kiểm thử & Xem BI Dashboard
```powershell
# Chạy kiểm thử tự động
.\.venv\Scripts\pytest.exe -v

# Mở giao diện BI Dashboard (khi dùng dữ liệu local DuckDB)
.\.venv\Scripts\streamlit.exe run dashboard/app.py
```
*(Nếu chạy `--target snowflake`, bạn có thể vào **Snowflake Web (Snowsight) -> Projects -> Dashboards** hoặc kết nối **Power BI / Tableau** trực tiếp tới `OLIST_DW.GOLD` để xem báo cáo).*
