"""Split raw Olist Kaggle CSVs into N chronological batches OR export 100% as one full batch.

Usage:
  # Split into 5 chronological batches for incremental demo:
  python scripts/split_batches.py --mode batches --num-batches 5

  # Export 100% of raw data into a single full batch:
  python scripts/split_batches.py --mode full
"""

from __future__ import annotations

import argparse
import json
import shutil
import sys
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.config import BATCHES_DIR, RAW_CSV_DIR

CSV_OPTS = {"encoding": "utf-8", "encoding_errors": "replace"}


def _load_all_raw() -> dict[str, pd.DataFrame]:
    return {
        "orders": pd.read_csv(RAW_CSV_DIR / "olist_orders.csv", **CSV_OPTS),
        "order_items": pd.read_csv(RAW_CSV_DIR / "olist_order_items.csv", **CSV_OPTS),
        "order_payments": pd.read_csv(RAW_CSV_DIR / "olist_order_payments.csv", **CSV_OPTS),
        "order_reviews": pd.read_csv(RAW_CSV_DIR / "olist_order_reviews.csv", **CSV_OPTS),
        "customers": pd.read_csv(RAW_CSV_DIR / "olist_customers.csv", **CSV_OPTS),
        "sellers": pd.read_csv(RAW_CSV_DIR / "olist_sellers.csv", **CSV_OPTS),
        "products": pd.read_csv(RAW_CSV_DIR / "olist_products.csv", **CSV_OPTS),
        "product_category_translation": pd.read_csv(
            RAW_CSV_DIR / "product_category_name_translation.csv", **CSV_OPTS
        ),
        "geolocation": pd.read_csv(RAW_CSV_DIR / "olist_geolocation.csv", **CSV_OPTS),
    }


def _write_batch(batch_dir: Path, tables: dict[str, pd.DataFrame]) -> dict[str, int]:
    batch_dir.mkdir(parents=True, exist_ok=True)
    summary: dict[str, int] = {}
    for name, df in tables.items():
        if df.empty:
            continue
        out_path = batch_dir / f"{name}.csv"
        df.to_csv(out_path, index=False, encoding="utf-8")
        summary[name] = len(df)
    (batch_dir / "_manifest.json").write_text(
        json.dumps({"rows": summary}, indent=2), encoding="utf-8"
    )
    return summary


def export_full(output_dir: Path = BATCHES_DIR) -> None:
    batch_dir = output_dir / "batch_full"
    if batch_dir.exists():
        shutil.rmtree(batch_dir)

    raw = _load_all_raw()
    max_ts = str(raw["orders"]["order_purchase_timestamp"].max())
    order_ts_map = raw["orders"].set_index("order_id")["order_purchase_timestamp"].to_dict()

    raw["orders"]["updated_at"] = raw["orders"]["order_purchase_timestamp"]
    raw["order_items"]["updated_at"] = raw["order_items"]["order_id"].map(order_ts_map)
    raw["order_payments"]["updated_at"] = raw["order_payments"]["order_id"].map(order_ts_map)
    raw["order_reviews"]["updated_at"] = raw["order_reviews"]["order_id"].map(order_ts_map)
    for ref in ("customers", "sellers", "products", "product_category_translation", "geolocation"):
        raw[ref]["updated_at"] = max_ts
    for df in raw.values():
        df["_cdc_op"] = "INSERT"

    summary = _write_batch(batch_dir, raw)
    print(f"[FULL EXPORT] Wrote all data to {batch_dir}: {summary}")


def split_into_batches(num_batches: int = 5, output_dir: Path = BATCHES_DIR) -> None:
    if output_dir.exists():
        for p in output_dir.glob("batch_*"):
            if p.is_dir() and not p.name.startswith("batch_generated"):
                shutil.rmtree(p)

    raw = _load_all_raw()
    orders_sorted = raw["orders"].sort_values("order_purchase_timestamp").reset_index(drop=True)
    order_chunks = [
        orders_sorted.iloc[idx] for idx in np.array_split(np.arange(len(orders_sorted)), num_batches)
    ]

    seen_sellers: set[str] = set()
    seen_customers: set[str] = set()

    for idx, orders_chunk in enumerate(order_chunks, start=1):
        batch_name = f"batch_{idx:02d}"
        batch_dir = output_dir / batch_name
        orders_df = orders_chunk.copy()
        orders_df["updated_at"] = orders_df["order_purchase_timestamp"]

        order_ids = set(orders_df["order_id"])
        ts_map = orders_df.set_index("order_id")["order_purchase_timestamp"].to_dict()
        batch_max_ts = str(orders_df["order_purchase_timestamp"].max())

        items_df = raw["order_items"][raw["order_items"]["order_id"].isin(order_ids)].copy()
        items_df["updated_at"] = items_df["order_id"].map(ts_map)

        payments_df = raw["order_payments"][raw["order_payments"]["order_id"].isin(order_ids)].copy()
        payments_df["updated_at"] = payments_df["order_id"].map(ts_map)

        reviews_df = raw["order_reviews"][raw["order_reviews"]["order_id"].isin(order_ids)].copy()
        reviews_df["updated_at"] = reviews_df["order_id"].map(ts_map)

        new_cust_ids = set(orders_df["customer_id"]) - seen_customers
        seen_customers.update(new_cust_ids)
        customers_df = raw["customers"][raw["customers"]["customer_id"].isin(new_cust_ids)].copy()
        customers_df["updated_at"] = batch_max_ts

        new_seller_ids = set(items_df["seller_id"]) - seen_sellers
        seen_sellers.update(new_seller_ids)
        sellers_df = raw["sellers"][raw["sellers"]["seller_id"].isin(new_seller_ids)].copy()
        sellers_df["updated_at"] = batch_max_ts

        batch_tables: dict[str, pd.DataFrame] = {
            "orders": orders_df,
            "order_items": items_df,
            "order_payments": payments_df,
            "order_reviews": reviews_df,
            "customers": customers_df,
            "sellers": sellers_df,
        }

        # Reference tables land in batch_01
        if idx == 1:
            for ref in ("products", "product_category_translation", "geolocation"):
                ref_df = raw[ref].copy()
                ref_df["updated_at"] = batch_max_ts
                batch_tables[ref] = ref_df

        for df in batch_tables.values():
            df["_cdc_op"] = "INSERT"

        summary = _write_batch(batch_dir, batch_tables)
        print(
            f"[{batch_name}] {orders_df['order_purchase_timestamp'].min()} -> {batch_max_ts} | "
            f"orders={summary.get('orders', 0):,}, items={summary.get('order_items', 0):,}"
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="Split Olist raw data into demo batches or full load")
    parser.add_argument("--mode", choices=["batches", "full"], default="batches")
    parser.add_argument("--num-batches", type=int, default=5)
    args = parser.parse_args()

    if args.mode == "full":
        export_full()
    else:
        split_into_batches(num_batches=args.num_batches)


if __name__ == "__main__":
    main()
