"""Synthetic Incremental + CDC Demo Data Generator for Olist E-Commerce.

Generates a new timestamped batch (`data_batches/batch_generated_<ts>/`) containing:
  1. Brand-new orders, order_items, payments, reviews, and customers (INSERT)
  2. Simulated CDC updates to existing customers & sellers (relocations -> triggers SCD Type 2)
  3. Simulated CDC updates to existing shipped orders (delivered -> triggers Incremental MERGE)

Usage:
  python scripts/generate_demo_data.py --num-orders 200 --customer-updates 10 --seller-updates 5
"""

from __future__ import annotations

import argparse
import json
import random
import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
from faker import Faker

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.config import BATCHES_DIR, RAW_CSV_DIR

CSV_OPTS = {"encoding": "utf-8", "encoding_errors": "replace"}
BRAZIL_STATES = ["SP", "RJ", "MG", "RS", "PR", "SC", "BA", "DF", "GO", "PE"]
PAYMENT_TYPES = ["credit_card", "boleto", "voucher", "debit_card"]


def generate_batch(
    num_orders: int = 200,
    customer_updates: int = 10,
    seller_updates: int = 5,
    order_updates: int = 10,
    output_dir: Path = BATCHES_DIR,
) -> Path:
    fake = Faker("pt_BR")
    Faker.seed(int(datetime.now().timestamp()))

    raw_orders = pd.read_csv(RAW_CSV_DIR / "olist_orders.csv", **CSV_OPTS)
    raw_customers = pd.read_csv(RAW_CSV_DIR / "olist_customers.csv", **CSV_OPTS)
    raw_sellers = pd.read_csv(RAW_CSV_DIR / "olist_sellers.csv", **CSV_OPTS)
    raw_products = pd.read_csv(RAW_CSV_DIR / "olist_products.csv", **CSV_OPTS)

    product_ids = raw_products["product_id"].tolist()
    seller_ids = raw_sellers["seller_id"].tolist()

    now_dt = datetime.now(timezone.utc)
    batch_tag = now_dt.strftime("%Y%m%d_%H%M%S")
    batch_dir = output_dir / f"batch_generated_{batch_tag}"
    batch_dir.mkdir(parents=True, exist_ok=True)
    ts_str = now_dt.strftime("%Y-%m-%d %H:%M:%S")

    orders_rows = []
    items_rows = []
    payments_rows = []
    reviews_rows = []
    customers_rows = []
    sellers_rows = []

    # 1. Generate new INSERT orders + related entities
    for i in range(num_orders):
        order_id = uuid.uuid4().hex
        customer_id = uuid.uuid4().hex
        customer_unique_id = uuid.uuid4().hex
        purchase_dt = now_dt - timedelta(minutes=random.randint(1, 1440))
        purchase_str = purchase_dt.strftime("%Y-%m-%d %H:%M:%S")
        approved_str = (purchase_dt + timedelta(minutes=15)).strftime("%Y-%m-%d %H:%M:%S")
        est_str = (purchase_dt + timedelta(days=10)).strftime("%Y-%m-%d %H:%M:%S")

        state = random.choice(BRAZIL_STATES)
        city = fake.city().lower()
        zip_prefix = f"{random.randint(1000, 99999):05d}"

        customers_rows.append(
            {
                "customer_id": customer_id,
                "customer_unique_id": customer_unique_id,
                "customer_zip_code_prefix": zip_prefix,
                "customer_city": city,
                "customer_state": state,
                "updated_at": purchase_str,
                "_cdc_op": "INSERT",
            }
        )

        orders_rows.append(
            {
                "order_id": order_id,
                "customer_id": customer_id,
                "order_status": "delivered",
                "order_purchase_timestamp": purchase_str,
                "order_approved_at": approved_str,
                "order_delivered_carrier_date": approved_str,
                "order_delivered_customer_date": ts_str,
                "order_estimated_delivery_date": est_str,
                "updated_at": ts_str,
                "_cdc_op": "INSERT",
            }
        )

        item_cnt = random.choice([1, 1, 1, 2])
        total_val = 0.0
        for item_seq in range(1, item_cnt + 1):
            price = round(random.uniform(25.0, 450.0), 2)
            freight = round(random.uniform(10.0, 45.0), 2)
            total_val += price + freight
            items_rows.append(
                {
                    "order_id": order_id,
                    "order_item_id": item_seq,
                    "product_id": random.choice(product_ids),
                    "seller_id": random.choice(seller_ids),
                    "shipping_limit_date": (purchase_dt + timedelta(days=3)).strftime("%Y-%m-%d %H:%M:%S"),
                    "price": price,
                    "freight_value": freight,
                    "updated_at": ts_str,
                    "_cdc_op": "INSERT",
                }
            )

        payments_rows.append(
            {
                "order_id": order_id,
                "payment_sequential": 1,
                "payment_type": random.choice(PAYMENT_TYPES),
                "payment_installments": random.choice([1, 2, 3, 6, 10]),
                "payment_value": round(total_val, 2),
                "updated_at": ts_str,
                "_cdc_op": "INSERT",
            }
        )

        reviews_rows.append(
            {
                "review_id": uuid.uuid4().hex,
                "order_id": order_id,
                "review_score": random.choices([5, 4, 3, 2, 1], weights=[55, 22, 10, 5, 8])[0],
                "review_comment_title": "",
                "review_comment_message": "Simulated demo order review",
                "review_creation_date": ts_str,
                "review_answer_timestamp": ts_str,
                "updated_at": ts_str,
                "_cdc_op": "INSERT",
            }
        )

    # 2. CDC UPDATEs on existing customers (triggers SCD Type 2)
    if customer_updates > 0:
        sample_cust = raw_customers.sample(n=min(customer_updates, len(raw_customers)))
        for _, row in sample_cust.iterrows():
            customers_rows.append(
                {
                    "customer_id": row["customer_id"],
                    "customer_unique_id": row["customer_unique_id"],
                    "customer_zip_code_prefix": str(row["customer_zip_code_prefix"]).zfill(5),
                    "customer_city": f"{fake.city().lower()} (relocated)",
                    "customer_state": random.choice(BRAZIL_STATES),
                    "updated_at": ts_str,
                    "_cdc_op": "UPDATE",
                }
            )

    # 3. CDC UPDATEs on existing sellers (triggers SCD Type 2)
    if seller_updates > 0:
        sample_sell = raw_sellers.sample(n=min(seller_updates, len(raw_sellers)))
        for _, row in sample_sell.iterrows():
            sellers_rows.append(
                {
                    "seller_id": row["seller_id"],
                    "seller_zip_code_prefix": str(row["seller_zip_code_prefix"]).zfill(5),
                    "seller_city": f"{fake.city().lower()} (relocated)",
                    "seller_state": random.choice(BRAZIL_STATES),
                    "updated_at": ts_str,
                    "_cdc_op": "UPDATE",
                }
            )

    # 4. CDC UPDATEs on existing shipped orders (triggers Incremental Fact MERGE)
    if order_updates > 0:
        shipped = raw_orders[raw_orders["order_status"] == "shipped"].head(order_updates)
        for _, row in shipped.iterrows():
            orders_rows.append(
                {
                    "order_id": row["order_id"],
                    "customer_id": row["customer_id"],
                    "order_status": "delivered",
                    "order_purchase_timestamp": row["order_purchase_timestamp"],
                    "order_approved_at": row["order_approved_at"],
                    "order_delivered_carrier_date": row["order_delivered_carrier_date"],
                    "order_delivered_customer_date": ts_str,
                    "order_estimated_delivery_date": row["order_estimated_delivery_date"],
                    "updated_at": ts_str,
                    "_cdc_op": "UPDATE",
                }
            )

    outputs = {
        "orders": pd.DataFrame(orders_rows),
        "order_items": pd.DataFrame(items_rows),
        "order_payments": pd.DataFrame(payments_rows),
        "order_reviews": pd.DataFrame(reviews_rows),
        "customers": pd.DataFrame(customers_rows),
        "sellers": pd.DataFrame(sellers_rows),
    }

    summary: dict[str, int] = {}
    for name, df in outputs.items():
        if not df.empty:
            df.to_csv(batch_dir / f"{name}.csv", index=False, encoding="utf-8")
            summary[name] = len(df)

    (batch_dir / "_manifest.json").write_text(
        json.dumps(
            {
                "generated_at": ts_str,
                "new_orders": num_orders,
                "cdc_customer_updates": customer_updates,
                "cdc_seller_updates": seller_updates,
                "cdc_order_updates": order_updates,
                "rows": summary,
            },
            indent=2,
        ),
        encoding="utf-8",
    )

    print(f"[GENERATED DEMO BATCH] {batch_dir}")
    print(f"  Summary: {summary}")
    return batch_dir


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate synthetic incremental + CDC batch for Olist")
    parser.add_argument("--num-orders", type=int, default=200)
    parser.add_argument("--customer-updates", type=int, default=10)
    parser.add_argument("--seller-updates", type=int, default=5)
    parser.add_argument("--order-updates", type=int, default=10)
    args = parser.parse_args()

    generate_batch(
        num_orders=args.num_orders,
        customer_updates=args.customer_updates,
        seller_updates=args.seller_updates,
        order_updates=args.order_updates,
    )


if __name__ == "__main__":
    main()
