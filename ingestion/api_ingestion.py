
import json
import logging
from datetime import datetime, timezone
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


# -----------------------------------
# 1. PROJECT CONFIGURATION
# -----------------------------------

BASE_URL = "https://dummyjson.com/carts"

PROJECT_DIR = Path(__file__).resolve().parent.parent

BRONZE_DIR = PROJECT_DIR / "storage" / "bronze"
LOG_DIR = PROJECT_DIR / "logs"

BRONZE_DIR.mkdir(parents=True, exist_ok=True)
LOG_DIR.mkdir(parents=True, exist_ok=True)


# -----------------------------------
# 2. LOGGING CONFIGURATION
# -----------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    handlers=[
        logging.FileHandler(LOG_DIR / "ingestion.log"),
        logging.StreamHandler()
    ]
)

logger = logging.getLogger(__name__)


# -----------------------------------
# 3. HTTP SESSION WITH RETRIES
# -----------------------------------

retry_strategy = Retry(
    total=3,
    backoff_factor=1,
    status_forcelist=[429, 500, 502, 503, 504],
    allowed_methods=["GET"]
)

adapter = HTTPAdapter(max_retries=retry_strategy)

session = requests.Session()
session.mount("https://", adapter)


# -----------------------------------
# 4. FETCH DATA FROM API
# -----------------------------------

def fetch_orders(limit=10):

    all_orders = []
    skip = 0

    while True:

        params = {
            "limit": limit,
            "skip": skip
        }

        logger.info("Fetching orders. Skip=%s", skip)

        response = session.get(
            BASE_URL,
            params=params,
            timeout=15
        )

        response.raise_for_status()

        data = response.json()

        orders = data.get("carts", [])

        all_orders.extend(orders)

        total = data.get("total", 0)

        logger.info("Fetched %s orders", len(orders))

        if not orders or skip + len(orders) >= total:
            break

        skip += len(orders)

    return all_orders


# -----------------------------------
# 5. VALIDATE DATA
# -----------------------------------

def validate_order(order):

    required_fields = [
        "id",
        "userId",
        "total",
        "products"
    ]

    for field in required_fields:

        if field not in order or order[field] is None:
            return False

    if not isinstance(order["id"], int):
        return False

    if not isinstance(order["userId"], int):
        return False

    if not isinstance(order["total"], (int, float)):
        return False

    if order["total"] < 0:
        return False

    if not isinstance(order["products"], list):
        return False

    return True


# -----------------------------------
# 6. SAVE RAW DATA
# -----------------------------------

def save_raw_data(orders):

    timestamp = datetime.now(timezone.utc)

    filename = timestamp.strftime(
        "orders_%Y%m%d_%H%M%S.json"
    )

    filepath = BRONZE_DIR / filename

    raw_data = {
        "source": BASE_URL,
        "ingested_at": timestamp.isoformat(),
        "record_count": len(orders),
        "orders": orders
    }

    with open(filepath, "w", encoding="utf-8") as file:

        json.dump(
            raw_data,
            file,
            indent=4
        )

    logger.info("Raw data saved: %s", filepath)

    return filepath


# -----------------------------------
# 7. MAIN PIPELINE
# -----------------------------------

def main():

    try:

        logger.info("ETL ingestion started")

        orders = fetch_orders(limit=10)

        valid_orders = []
        invalid_orders = []

        for order in orders:

            if validate_order(order):
                valid_orders.append(order)
            else:
                invalid_orders.append(order)

        logger.info("Total orders: %s", len(orders))
        logger.info("Valid orders: %s", len(valid_orders))
        logger.info("Invalid orders: %s", len(invalid_orders))

        # Preserve the original source records.
        save_raw_data(orders)

        if invalid_orders:

            error_file = BRONZE_DIR / "invalid_orders.json"

            with open(error_file, "w", encoding="utf-8") as file:
                json.dump(invalid_orders, file, indent=4)

        logger.info("Ingestion completed successfully")

    except requests.RequestException:
        logger.exception("API request failed")

    except (ValueError, TypeError):
        logger.exception("Data processing failed")

    except OSError:
        logger.exception("File storage failed")

    finally:
        session.close()


if __name__ == "__main__":
    main()
