"""Automated tests for Batch Incremental Load, Delta MERGE, and Gold Warehouse."""

from __future__ import annotations

import duckdb

from src.config import BRONZE_DIR, GOLD_DB_PATH, SILVER_DIR
from src.ingestion.cdc_to_bronze import load_watermarks


def test_batches_recorded() -> None:
    state = load_watermarks()
    processed = state.get("processed_batches", [])
    assert len(processed) >= 5
    assert "batch_01" in processed


def test_bronze_and_silver_delta_exist() -> None:
    assert (BRONZE_DIR / "orders" / "_delta_log").exists()
    assert (SILVER_DIR / "orders" / "_delta_log").exists()


def test_gold_incremental_and_marts() -> None:
    with duckdb.connect(str(GOLD_DB_PATH), read_only=True) as conn:
        total_orders = conn.execute("SELECT COUNT(*) FROM main_gold.fct_orders").fetchone()[0]
        assert total_orders >= 99441

        rfm_rows = conn.execute("SELECT COUNT(*) FROM main_gold.mart_customer_rfm").fetchone()[0]
        assert rfm_rows > 0
