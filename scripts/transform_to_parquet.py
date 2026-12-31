
import shutil
import json
import logging
from pathlib import Path

import pandas as pd

BRONZE_DIR = Path("storage/bronze")
SILVER_DIR = Path("storage/lake/silver")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)


def load_orders():
    all_orders = []

    files = sorted(BRONZE_DIR.glob("orders_*.json"))

    if not files:
        raise FileNotFoundError(
            "No Bronze JSON files found. Run API ingestion first."
        )

    for file_path in files:
        logging.info("Reading %s", file_path)

        with file_path.open("r", encoding="utf-8") as file:
            payload = json.load(file)

        orders = payload.get("orders", [])

        for order in orders:
            order["source_ingested_at"] = payload.get("ingested_at")

        all_orders.extend(orders)

    return all_orders


def transform():
    orders = load_orders()

    order_rows = []
    item_rows = []

    for order in orders:
        required = ["id", "userId", "total", "products"]

        if any(order.get(key) is None for key in required):
            logging.warning("Skipping invalid order: %s", order.get("id"))
            continue

        if not isinstance(order["products"], list):
            logging.warning("Invalid products in order %s", order["id"])
            continue

        if float(order["total"]) < 0:
            logging.warning("Negative total in order %s", order["id"])
            continue

        try:
            ingestion_time = pd.to_datetime(
                order["source_ingested_at"],
                utc=True
            )
        except (ValueError, TypeError):
            ingestion_time = pd.Timestamp.now(tz="UTC")

        order_rows.append({
            "order_id": int(order["id"]),
            "customer_id": int(order["userId"]),
            "order_total": float(order["total"]),
            "total_products": int(order.get("totalProducts", 0)),
            "total_quantity": int(order.get("totalQuantity", 0)),
            "ingestion_timestamp": ingestion_time
        })

        for product in order["products"]:
            if not all(
                product.get(key) is not None
                for key in ["id", "quantity", "price"]
            ):
                logging.warning(
                    "Skipping invalid product in order %s",
                    order["id"]
                )
                continue

            quantity = int(product["quantity"])
            price = float(product["price"])

            if quantity <= 0 or price < 0:
                continue

            item_rows.append({
                "order_id": int(order["id"]),
                "product_id": int(product["id"]),
                "product_title": str(product.get("title", "UNKNOWN")),
                "quantity": quantity,
                "unit_price": price,
                "line_total": round(quantity * price, 2),
                "ingestion_timestamp": ingestion_time
            })

    orders_df = pd.DataFrame(order_rows)
    items_df = pd.DataFrame(item_rows)

    if orders_df.empty:
        raise ValueError("No valid orders found.")

    if items_df.empty:
        raise ValueError("No valid order items found.")

    # Keep the latest version of each order.
    orders_df = orders_df.sort_values("ingestion_timestamp")

    orders_df = orders_df.drop_duplicates(
        subset=["order_id"],
        keep="last"
    )

    # Assign partition columns to orders.
    orders_df["ingestion_year"] = (
        orders_df["ingestion_timestamp"].dt.year
    )
    orders_df["ingestion_month"] = (
        orders_df["ingestion_timestamp"].dt.month
    )

    # Retain items belonging to the latest order version.
    items_df = items_df.merge(
        orders_df[
            [
                "order_id",
                "ingestion_timestamp",
                "ingestion_year",
                "ingestion_month"
            ]
        ],
        on=["order_id", "ingestion_timestamp"],
        how="inner"
    )

    # Remove repeated order-product combinations.
    items_df = items_df.sort_values("ingestion_timestamp")

    items_df = items_df.drop_duplicates(
        subset=["order_id", "product_id"],
        keep="last"
    )

    items_df = items_df.drop(columns=["ingestion_timestamp"])

    # Rebuild Silver output instead of appending old Parquet files.
    orders_output = SILVER_DIR / "orders"
    items_output = SILVER_DIR / "order_items"

    for output_dir in [orders_output, items_output]:
        if output_dir.exists():
            shutil.rmtree(output_dir)

    SILVER_DIR.mkdir(parents=True, exist_ok=True)

    orders_df.to_parquet(
        orders_output,
        engine="pyarrow",
        index=False,
        partition_cols=["ingestion_year", "ingestion_month"]
    )

    items_df.to_parquet(
        items_output,
        engine="pyarrow",
        index=False,
        partition_cols=["ingestion_year", "ingestion_month"]
    )

    logging.info("Silver transformation completed.")
    logging.info("Valid orders: %s", len(orders_df))
    logging.info("Valid order items: %s", len(items_df))


if __name__ == "__main__":
    transform()
