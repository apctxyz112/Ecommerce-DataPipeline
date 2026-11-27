"""Apache Airflow DAG for the Olist Medallion Data Pipeline (Snowflake + dbt Web/CLI).

Orchestrates:
  1. Ingest new/unprocessed batches from `data_batches/` -> Bronze (Delta Lake)
  2. Incremental cleaning & Delta MERGE -> Silver (Delta Lake)
  3. ELT Load -> Snowflake (`RAW_SILVER` via Stage + COPY INTO) or Local DuckDB
  4. dbt Transformations (SCD Type 2 Snapshots, Incremental Facts, BI Marts & Tests)
     via dbt Cloud (dbt Web API) or local `dbt-snowflake` CLI
"""

from __future__ import annotations

import os
import subprocess
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator

PROJECT_ROOT = Path(os.getenv("AIRFLOW_PROJECT_ROOT", "/opt/airflow/project"))
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


def _task_ingest_to_bronze(**_ctx) -> dict:
    from src.config import BATCHES_DIR
    from src.ingestion.cdc_to_bronze import ingest_batches_dir_to_bronze

    res = ingest_batches_dir_to_bronze(BATCHES_DIR)
    print(f"[Airflow] Bronze ingested batches: {res}")
    return res


def _task_bronze_to_silver(**_ctx) -> dict:
    from src.processing.bronze_to_silver import process_bronze_to_silver

    res = process_bronze_to_silver()
    print(f"[Airflow] Silver merged counts: {res}")
    return res


def _task_load_to_warehouse(**_ctx) -> dict:
    target = os.getenv("PIPELINE_TARGET", "snowflake").lower()
    if target == "snowflake":
        from src.warehouse.snowflake_loader import upload_silver_to_snowflake

        res = upload_silver_to_snowflake()
        print(f"[Airflow] Loaded Silver -> Snowflake RAW_SILVER: {res}")
        return res

    from src.warehouse.silver_to_gold_stage import load_silver_to_duckdb_stage

    res = load_silver_to_duckdb_stage()
    print(f"[Airflow] Loaded Silver -> Local DuckDB raw_silver: {res}")
    return res


def _task_run_dbt(**_ctx) -> None:
    from src.config import DBT_CLOUD_CONFIG, DBT_DIR

    if DBT_CLOUD_CONFIG["api_token"] and DBT_CLOUD_CONFIG["job_id"]:
        from src.warehouse.dbt_cloud_client import trigger_dbt_cloud_job

        trigger_dbt_cloud_job(cause="Airflow DAG olist_medallion_pipeline", wait=True)
        return

    dbt_target = "snowflake" if os.getenv("PIPELINE_TARGET", "snowflake").lower() == "snowflake" else "dev"
    env = os.environ.copy()
    env["DBT_TARGET"] = dbt_target
    env["USERPROFILE"] = str(DBT_DIR)
    env["HOME"] = str(DBT_DIR)
    env["DBT_SEND_ANONYMOUS_USAGE_STATS"] = "false"

    for args in [
        ["run", "--select", "staging"],
        ["snapshot"],
        ["run", "--select", "marts"],
        ["test"],
    ]:
        subprocess.run(
            ["dbt", *args, "--profiles-dir", str(DBT_DIR), "--target", dbt_target],
            cwd=str(DBT_DIR),
            env=env,
            check=True,
        )


default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="olist_medallion_snowflake_pipeline",
    default_args=default_args,
    description="End-to-end Olist ELT: Batches -> Bronze/Silver Delta -> Snowflake -> dbt (SCD2 & Incremental)",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["medallion", "snowflake", "dbt", "scd2", "incremental"],
) as dag:
    ingest_bronze = PythonOperator(
        task_id="ingest_batches_to_bronze",
        python_callable=_task_ingest_to_bronze,
    )

    silver_merge = PythonOperator(
        task_id="bronze_to_silver_delta_merge",
        python_callable=_task_bronze_to_silver,
    )

    load_warehouse = PythonOperator(
        task_id="load_silver_to_warehouse",
        python_callable=_task_load_to_warehouse,
    )

    run_dbt = PythonOperator(
        task_id="run_dbt_scd2_and_marts",
        python_callable=_task_run_dbt,
    )

    ingest_bronze >> silver_merge >> load_warehouse >> run_dbt
