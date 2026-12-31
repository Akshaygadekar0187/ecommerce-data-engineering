
import json
import os
import logging

from pathlib import Path
from datetime import datetime, timezone
from decimal import Decimal

import pymysql
from dotenv import load_dotenv


# ------------------------------------
# 1. CONFIGURATION
# ------------------------------------

PROJECT_DIR = Path(__file__).resolve().parent.parent

BRONZE_DIR = PROJECT_DIR / "storage" / "bronze"
LOG_DIR = PROJECT_DIR / "logs"

load_dotenv(PROJECT_DIR / ".env")

LOG_DIR.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    handlers=[
        logging.FileHandler(LOG_DIR / "warehouse.log"),
        logging.StreamHandler()
    ]
)

logger = logging.getLogger(__name__)


# ------------------------------------
# 2. DATABASE CONNECTION
# ------------------------------------

def get_connection():

    return pymysql.connect(
        host=os.getenv("DB_HOST", "127.0.0.1"),
        port=int(os.getenv("DB_PORT", "3306")),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        database=os.getenv("DB_NAME"),
        cursorclass=pymysql.cursors.DictCursor,
        autocommit=False
    )


# ------------------------------------
# 3. LOAD DIMENSION: CUSTOMER
# ------------------------------------

def load_customer(cursor, customer_id):

    cursor.execute(
        """
        INSERT INTO dim_customer (customer_id)
        VALUES (%s)
        ON DUPLICATE KEY UPDATE customer_id = VALUES(customer_id)
        """,
        (customer_id,)
    )

    cursor.execute(
        """
        SELECT customer_key
        FROM dim_customer
        WHERE customer_id = %s
        """,
        (customer_id,)
    )

    return cursor.fetchone()["customer_key"]


# ------------------------------------
# 4. LOAD DIMENSION: PRODUCT
# ------------------------------------

def load_product(cursor, product):

    product_id = product["id"]
    title = product["title"]

    cursor.execute(
        """
        INSERT INTO dim_product (product_id, product_title)
        VALUES (%s, %s)
        ON DUPLICATE KEY UPDATE
            product_title = VALUES(product_title)
        """,
        (product_id, title)
    )

    cursor.execute(
        """
        SELECT product_key
        FROM dim_product
        WHERE product_id = %s
        """,
        (product_id,)
    )

    return cursor.fetchone()["product_key"]


# ------------------------------------
# 5. LOAD DIMENSION: DATE
# ------------------------------------

def load_date(cursor, ingestion_datetime):

    full_date = ingestion_datetime.date()
    date_key = int(full_date.strftime("%Y%m%d"))

    cursor.execute(
        """
        INSERT INTO dim_date (
            date_key,
            full_date,
            year,
            month,
            day,
            month_name
        )
        VALUES (%s, %s, %s, %s, %s, %s)
        ON DUPLICATE KEY UPDATE date_key = VALUES(date_key)
        """,
        (
            date_key,
            full_date,
            full_date.year,
            full_date.month,
            full_date.day,
            full_date.strftime("%B")
        )
    )

    return date_key


# ------------------------------------
# 6. LOAD FACT: ORDERS
# ------------------------------------

def load_order(cursor, order, customer_key, date_key,
               ingestion_datetime):

    cursor.execute(
        """
        INSERT INTO fact_orders (
            order_id,
            customer_key,
            ingestion_date_key,
            order_total,
            total_products,
            total_quantity,
            ingestion_timestamp
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s)

        ON DUPLICATE KEY UPDATE
            customer_key = VALUES(customer_key),
            ingestion_date_key = VALUES(ingestion_date_key),
            order_total = VALUES(order_total),
            total_products = VALUES(total_products),
            total_quantity = VALUES(total_quantity),
            ingestion_timestamp = VALUES(ingestion_timestamp)
        """,
        (
            order["id"],
            customer_key,
            date_key,
            Decimal(str(order["total"])),
            order.get("totalProducts", len(order["products"])),
            order.get("totalQuantity", 0),
            ingestion_datetime.replace(tzinfo=None)
        )
    )


# ------------------------------------
# 7. LOAD FACT: ORDER ITEMS
# ------------------------------------

def load_order_items(cursor, order):

    for product in order["products"]:

        product_key = load_product(cursor, product)

        quantity = int(product["quantity"])

        unit_price = Decimal(str(product["price"]))

        line_total = Decimal(
            str(product.get("total", unit_price * quantity))
        )

        cursor.execute(
            """
            INSERT INTO fact_order_items (
                order_id,
                product_key,
                quantity,
                unit_price,
                line_total
            )
            VALUES (%s, %s, %s, %s, %s)

            ON DUPLICATE KEY UPDATE
                quantity = VALUES(quantity),
                unit_price = VALUES(unit_price),
                line_total = VALUES(line_total)
            """,
            (
                order["id"],
                product_key,
                quantity,
                unit_price,
                line_total
            )
        )


# ------------------------------------
# 8. PROCESS BRONZE JSON FILES
# ------------------------------------

def process_file(cursor, filepath):

    logger.info("Processing file: %s", filepath.name)

    with open(filepath, "r", encoding="utf-8") as file:
        raw_data = json.load(file)

    ingestion_datetime = datetime.fromisoformat(
        raw_data["ingested_at"]
    )

    if ingestion_datetime.tzinfo is None:
        ingestion_datetime = ingestion_datetime.replace(
            tzinfo=timezone.utc
        )

    ingestion_datetime = ingestion_datetime.astimezone(
        timezone.utc
    )

    date_key = load_date(cursor, ingestion_datetime)

    orders = raw_data["orders"]

    for order in orders:

        customer_key = load_customer(
            cursor,
            order["userId"]
        )

        load_order(
            cursor,
            order,
            customer_key,
            date_key,
            ingestion_datetime
        )

        load_order_items(cursor, order)

    logger.info(
        "Loaded %s orders from %s",
        len(orders),
        filepath.name
    )


# ------------------------------------
# 9. MAIN
# ------------------------------------

def main():

    files = sorted(BRONZE_DIR.glob("orders_*.json"))

    if not files:
        logger.warning("No Bronze JSON files found.")
        return

    connection = None

    try:

        connection = get_connection()

        with connection.cursor() as cursor:

            for filepath in files:
                process_file(cursor, filepath)

        connection.commit()

        logger.info("Warehouse loading completed successfully!")

    except Exception:

        if connection:
            connection.rollback()

        logger.exception("Warehouse loading failed.")

        raise

    finally:

        if connection:
            connection.close()


if __name__ == "__main__":
    main()
