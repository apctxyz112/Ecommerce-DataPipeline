"""Incremental Bronze -> Silver Transformation using Polars & Delta Lake MERGE.

Reads only newly committed Bronze Delta Lake versions (via version tracking in
`state/watermarks.json`), cleans/standardizes/deduplicates records, and performs
ACID `MERGE` (UPSERT) into Silver Delta Lake tables.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from src.config import (
    BRONZE_DIR,
    DELTA_STORAGE_OPTIONS,
    OLTP_TABLES,
    SILVER_DIR,
    WATERMARK_FILE,
)
from src.ingestion.cdc_to_bronze import load_watermarks, save_watermarks

TABLE_PRIMARY_KEYS: dict[str, list[str]] = {
    "orders": ["order_id"],
    "order_items": ["order_id", "order_item_id"],
    "order_payments": ["order_id", "payment_sequential"],
    "order_reviews": ["review_id", "order_id"],
    "customers": ["customer_id"],
    "sellers": ["seller_id"],
    "products": ["product_id"],
    "product_category_translation": ["product_category_name"],
    "geolocation": ["geolocation_zip_code_prefix"],
}


def _read_incremental_bronze(
    table_name: str,
    bronze_dir: Path,
    last_processed_version: int | None,
) -> tuple[pl.DataFrame | None, int]:
    bronze_path = bronze_dir / table_name
    dt = DeltaTable(str(bronze_path), storage_options=DELTA_STORAGE_OPTIONS)
    current_version = dt.version()

    if last_processed_version is not None and current_version <= last_processed_version:
        return None, current_version

    if last_processed_version is None:
        arrow_tbl = dt.to_pyarrow_table()
    else:
        prev_dt = DeltaTable(
            str(bronze_path),
            version=last_processed_version,
            storage_options=DELTA_STORAGE_OPTIONS,
        )
        prev_files = set(prev_dt.file_uris())
        curr_files = set(dt.file_uris())
        new_files = list(curr_files - prev_files)
        if not new_files:
            return None, current_version
        arrow_tbl = pl.read_parquet(new_files).to_arrow()

    return pl.from_arrow(arrow_tbl), current_version


def _clean_table(table_name: str, df: pl.DataFrame) -> pl.DataFrame:
    # Deduplicate by primary key, keeping latest updated_at & _ingested_at
    pk_cols = TABLE_PRIMARY_KEYS[table_name]
    df = df.sort(["updated_at", "_ingested_at"], descending=False)

    if table_name == "orders":
        df = df.with_columns(
            pl.col("order_status").cast(pl.Utf8).str.strip_chars().str.to_lowercase(),
            pl.col("order_purchase_timestamp").cast(pl.Utf8),
            pl.col("order_approved_at").cast(pl.Utf8),
            pl.col("order_delivered_carrier_date").cast(pl.Utf8),
            pl.col("order_delivered_customer_date").cast(pl.Utf8),
            pl.col("order_estimated_delivery_date").cast(pl.Utf8),
        )
    elif table_name == "order_items":
        df = df.with_columns(
            pl.col("order_item_id").cast(pl.Int64, strict=False),
            pl.col("price").cast(pl.Float64, strict=False),
            pl.col("freight_value").cast(pl.Float64, strict=False),
        ).filter(pl.col("price") >= 0)
    elif table_name == "order_payments":
        df = df.with_columns(
            pl.col("payment_sequential").cast(pl.Int64, strict=False),
            pl.col("payment_type").cast(pl.Utf8).str.strip_chars().str.to_lowercase(),
            pl.col("payment_installments").cast(pl.Int64, strict=False),
            pl.col("payment_value").cast(pl.Float64, strict=False),
        ).filter(pl.col("payment_value") >= 0)
    elif table_name == "order_reviews":
        df = df.with_columns(
            pl.col("review_score").cast(pl.Int64, strict=False),
            pl.col("review_comment_title").cast(pl.Utf8).fill_null(""),
            pl.col("review_comment_message").cast(pl.Utf8).fill_null(""),
        )
    elif table_name == "customers":
        df = df.with_columns(
            pl.col("customer_zip_code_prefix").cast(pl.Utf8).str.zfill(5),
            pl.col("customer_city").cast(pl.Utf8).str.strip_chars().str.to_lowercase(),
            pl.col("customer_state").cast(pl.Utf8).str.strip_chars().str.to_uppercase(),
        )
    elif table_name == "sellers":
        df = df.with_columns(
            pl.col("seller_zip_code_prefix").cast(pl.Utf8).str.zfill(5),
            pl.col("seller_city").cast(pl.Utf8).str.strip_chars().str.to_lowercase(),
            pl.col("seller_state").cast(pl.Utf8).str.strip_chars().str.to_uppercase(),
        )
    elif table_name == "products":
        df = df.with_columns(
            pl.when(pl.col("product_category_name").cast(pl.Utf8).str.strip_chars() == "")
            .then(pl.lit("unknown"))
            .otherwise(pl.col("product_category_name").cast(pl.Utf8).str.strip_chars())
            .fill_null("unknown")
            .alias("product_category_name"),
            pl.col("product_name_lenght").cast(pl.Float64, strict=False),
            pl.col("product_description_lenght").cast(pl.Float64, strict=False),
            pl.col("product_photos_qty").cast(pl.Float64, strict=False),
            pl.col("product_weight_g").cast(pl.Float64, strict=False),
            pl.col("product_length_cm").cast(pl.Float64, strict=False),
            pl.col("product_height_cm").cast(pl.Float64, strict=False),
            pl.col("product_width_cm").cast(pl.Float64, strict=False),
        )
    elif table_name == "geolocation":
        df = (
            df.with_columns(
                pl.col("geolocation_zip_code_prefix").cast(pl.Utf8).str.zfill(5),
                pl.col("geolocation_city").cast(pl.Utf8).str.strip_chars().str.to_lowercase(),
                pl.col("geolocation_state").cast(pl.Utf8).str.strip_chars().str.to_uppercase(),
                pl.col("geolocation_lat").cast(pl.Float64, strict=False),
                pl.col("geolocation_lng").cast(pl.Float64, strict=False),
            )
            .group_by("geolocation_zip_code_prefix")
            .agg(
                pl.col("geolocation_lat").median().alias("geolocation_lat"),
                pl.col("geolocation_lng").median().alias("geolocation_lng"),
                pl.col("geolocation_city").first().alias("geolocation_city"),
                pl.col("geolocation_state").first().alias("geolocation_state"),
                pl.col("updated_at").max().alias("updated_at"),
                pl.col("_ingested_at").max().alias("_ingested_at"),
                pl.col("_batch_id").last().alias("_batch_id"),
                pl.col("_source_system").last().alias("_source_system"),
            )
        )
        return df

    return df.unique(subset=pk_cols, keep="last")


def _merge_to_silver(
    table_name: str,
    df: pl.DataFrame,
    silver_dir: Path,
) -> int:
    target_path = silver_dir / table_name
    pk_cols = TABLE_PRIMARY_KEYS[table_name]
    arrow_tbl: pa.Table = df.to_arrow()

    if not target_path.exists():
        write_deltalake(
            str(target_path),
            arrow_tbl,
            mode="overwrite",
            storage_options=DELTA_STORAGE_OPTIONS,
        )
        return len(df)

    silver_dt = DeltaTable(str(target_path), storage_options=DELTA_STORAGE_OPTIONS)
    predicate = " AND ".join(f"target.{k} = source.{k}" for k in pk_cols)
    (
        silver_dt.merge(
            source=arrow_tbl,
            predicate=predicate,
            source_alias="source",
            target_alias="target",
        )
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute()
    )
    return len(df)


def process_bronze_to_silver(
    bronze_dir: Path = BRONZE_DIR,
    silver_dir: Path = SILVER_DIR,
    watermark_path: Path = WATERMARK_FILE,
) -> dict[str, int]:
    """Incrementally transform Bronze Delta tables and MERGE into Silver Delta tables."""
    silver_dir.mkdir(parents=True, exist_ok=True)
    state = load_watermarks(watermark_path)
    silver_versions: dict[str, int] = state.setdefault("silver_bronze_versions", {})

    merged_counts: dict[str, int] = {}

    for table in OLTP_TABLES:
        bronze_path = bronze_dir / table
        if not bronze_path.exists():
            merged_counts[table] = 0
            continue

        last_ver = silver_versions.get(table)
        inc_df, curr_ver = _read_incremental_bronze(table, bronze_dir, last_ver)
        if inc_df is None or inc_df.is_empty():
            merged_counts[table] = 0
            silver_versions[table] = curr_ver
            continue

        cleaned_df = _clean_table(table, inc_df)
        count = _merge_to_silver(table, cleaned_df, silver_dir)
        merged_counts[table] = count
        silver_versions[table] = curr_ver

    save_watermarks(state, watermark_path)
    return merged_counts
