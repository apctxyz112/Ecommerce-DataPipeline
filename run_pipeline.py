"""End-to-End Orchestrator for the Olist Medallion Data Pipeline.

Ingests unprocessed batches from `data_batches/` (created by `scripts/split_batches.py`
and `scripts/generate_demo_data.py`), merges into Silver Delta Lake, loads into
Snowflake Web (or local DuckDB), and executes dbt (SCD2 Snapshots, Incremental Facts,
Gold BI Marts, and Data Quality Tests).

Usage:
  python run_pipeline.py --target local --reset
  python run_pipeline.py --target snowflake --dbt-cloud
"""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
from pathlib import Path

import duckdb

from src.config import (
    BATCHES_DIR,
    BRONZE_DIR,
    DBT_DIR,
    GOLD_DB_PATH,
    SILVER_DIR,
    STATE_DIR,
    WAREHOUSE_DIR,
)
from src.ingestion.cdc_to_bronze import ingest_batches_dir_to_bronze
from src.processing.bronze_to_silver import process_bronze_to_silver
from src.warehouse.silver_to_gold_stage import load_silver_to_duckdb_stage


def _run_dbt(command: list[str], dbt_target: str = "dev") -> None:
    dbt_exe = Path(sys.executable).parent / "dbt"
    if sys.platform == "win32":
        dbt_exe = dbt_exe.with_suffix(".exe")
    cmd = [str(dbt_exe), *command, "--profiles-dir", str(DBT_DIR), "--target", dbt_target]
    env = os.environ.copy()
    env["DBT_TARGET"] = dbt_target
    env["USERPROFILE"] = str(DBT_DIR)
    env["HOME"] = str(DBT_DIR)
    env["SNOWFLAKE_HOME"] = str(DBT_DIR)
    env["DBT_SEND_ANONYMOUS_USAGE_STATS"] = "false"
    print(f"  -> Running: {' '.join(cmd)}")
    subprocess.run(cmd, cwd=str(DBT_DIR), env=env, check=True)


def reset_environment() -> None:
    for folder in (STATE_DIR, BRONZE_DIR, SILVER_DIR, WAREHOUSE_DIR):
        if folder.exists():
            shutil.rmtree(folder)
    print("[RESET] Cleared state, Bronze, Silver, and Gold warehouse directories.")


def print_verification_summary() -> None:
    print("\n================ PIPELINE VERIFICATION SUMMARY ================")
    with duckdb.connect(str(GOLD_DB_PATH), read_only=True) as conn:
        for query, label in [
            ("SELECT COUNT(*) FROM main_gold.fct_orders", "Gold fct_orders rows"),
            ("SELECT COUNT(*) FROM main_gold.fct_order_items", "Gold fct_order_items rows"),
            ("SELECT COUNT(*) FROM main_gold.dim_customers", "Gold dim_customers total rows (with SCD2 history)"),
            ("SELECT COUNT(*) FROM main_gold.dim_customers WHERE is_current = FALSE", "Gold dim_customers historical (expired) SCD2 rows"),
            ("SELECT COUNT(*) FROM main_gold.dim_sellers", "Gold dim_sellers total rows (with SCD2 history)"),
            ("SELECT COUNT(*) FROM main_gold.dim_sellers WHERE is_current = FALSE", "Gold dim_sellers historical (expired) SCD2 rows"),
            ("SELECT COUNT(*) FROM main_gold.mart_daily_revenue", "Gold mart_daily_revenue rows"),
            ("SELECT COUNT(*) FROM main_gold.mart_seller_performance", "Gold mart_seller_performance rows"),
            ("SELECT COUNT(*) FROM main_gold.mart_customer_rfm", "Gold mart_customer_rfm rows"),
        ]:
            val = conn.execute(query).fetchone()[0]
            print(f"  - {label}: {val:,}")
    print("================================================================")


def run_batches_pipeline(target: str = "local", use_dbt_cloud: bool = False) -> None:
    """Process all unprocessed batches in `data_batches/` through Bronze -> Silver -> Gold."""
    print("\n=== Step 1: Ingesting unprocessed batches from data_batches/ -> Bronze Delta ===")
    ingested = ingest_batches_dir_to_bronze(BATCHES_DIR)
    print(f"  Ingested batches: {list(ingested.keys())}")

    print("\n=== Step 2: Incremental Cleaning & Delta MERGE (Bronze -> Silver) ===")
    silver_counts = process_bronze_to_silver()
    for tbl, cnt in silver_counts.items():
        print(f"  Silver {tbl}: merged {cnt} rows")

    if target == "snowflake":
        print("\n=== Step 3: ELT Upload (Silver Delta -> Snowflake @OLIST_STAGE -> RAW_SILVER) ===")
        from src.warehouse.snowflake_loader import upload_silver_to_snowflake

        sf_counts = upload_silver_to_snowflake()
        print(f"  Snowflake RAW_SILVER loaded: {sf_counts}")
    else:
        print("\n=== Step 3: ELT Load (Silver Delta -> Local DuckDB Staging) ===")
        load_silver_to_duckdb_stage()

    if use_dbt_cloud:
        print("\n=== Step 4: Triggering dbt Cloud (dbt Web) Job ===")
        from src.warehouse.dbt_cloud_client import trigger_dbt_cloud_job

        trigger_dbt_cloud_job(cause="run_pipeline.py", wait=True)
    else:
        dbt_target = "snowflake" if target == "snowflake" else "dev"
        print(f"\n=== Step 4: dbt (target={dbt_target}) Staging -> Snapshot (SCD2) -> Marts -> Test ===")
        _run_dbt(["run", "--select", "staging"], dbt_target)
        _run_dbt(["snapshot"], dbt_target)
        _run_dbt(["run", "--select", "marts"], dbt_target)
        _run_dbt(["test"], dbt_target)


def main() -> None:
    parser = argparse.ArgumentParser(description="Olist Medallion Data Pipeline Orchestrator")
    parser.add_argument("--reset", action="store_true", help="Reset state, Bronze, Silver, and Gold before running")
    parser.add_argument("--target", choices=["local", "snowflake"], default="local")
    parser.add_argument("--dbt-cloud", action="store_true", help="Trigger dbt Cloud job instead of local dbt CLI")
    args = parser.parse_args()

    if args.reset:
        reset_environment()

    run_batches_pipeline(target=args.target, use_dbt_cloud=args.dbt_cloud)
    if args.target == "local":
        print_verification_summary()


if __name__ == "__main__":
    main()
