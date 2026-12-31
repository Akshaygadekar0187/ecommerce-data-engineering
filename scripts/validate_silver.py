
from pathlib import Path
import sys

import pandas as pd

PROJECT_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_DIR))

from logging_config import get_logger

logger = get_logger("silver_validation")

BASE_DIR = PROJECT_DIR / "storage" / "lake" / "silver"

ORDER_COLUMNS = [
    "order_id",
    "customer_id",
    "order_total",
    "total_products",
    "total_quantity",
    "ingestion_timestamp",
]

ITEM_COLUMNS = [
    "order_id",
    "product_id",
    "product_title",
    "quantity",
    "unit_price",
    "line_total",
]


def check(condition, message, errors):
    if not condition:
        errors.append(message)


def validate_orders(file):
    df = pd.read_parquet(file)
    errors = []

    check(not df.empty, "Dataset is empty", errors)

    check(
        set(ORDER_COLUMNS).issubset(df.columns),
        "Missing required columns",
        errors,
    )

    if not set(ORDER_COLUMNS).issubset(df.columns):
        return errors

    check(
        not df[["order_id", "customer_id"]].isnull().any().any(),
        "Null order_id or customer_id",
        errors,
    )

    check(
        not df["order_id"].duplicated().any(),
        "Duplicate order_id",
        errors,
    )

    numeric_columns = [
        "order_id",
        "customer_id",
        "order_total",
        "total_products",
        "total_quantity",
    ]

    for column in numeric_columns:
        values = pd.to_numeric(df[column], errors="coerce")
        check(
            values.notna().all(),
            f"Invalid numeric values in {column}",
            errors,
        )

    for column in ["order_total", "total_products", "total_quantity"]:
        values = pd.to_numeric(df[column], errors="coerce")
        check(
            (values.dropna() >= 0).all(),
            f"Negative values in {column}",
            errors,
        )

    for column in ["total_products", "total_quantity"]:
        values = pd.to_numeric(df[column], errors="coerce").dropna()
        check(
            (values > 0).all(),
            f"Zero values in {column}",
            errors,
        )

    timestamps = pd.to_datetime(
        df["ingestion_timestamp"],
        errors="coerce",
        utc=True,
    )

    check(
        timestamps.notna().all(),
        "Invalid ingestion_timestamp",
        errors,
    )

    return errors


def validate_order_items(file):
    df = pd.read_parquet(file)
    errors = []

    check(not df.empty, "Dataset is empty", errors)

    check(
        set(ITEM_COLUMNS).issubset(df.columns),
        "Missing required columns",
        errors,
    )

    if not set(ITEM_COLUMNS).issubset(df.columns):
        return errors

    required = ["order_id", "product_id", "product_title"]

    check(
        not df[required].isnull().any().any(),
        "Null values in required fields",
        errors,
    )

    check(
        not df["product_title"].astype(str).str.strip().eq("").any(),
        "Empty product_title",
        errors,
    )

    check(
        not df.duplicated(
            subset=["order_id", "product_id"]
        ).any(),
        "Duplicate order/product pair",
        errors,
    )

    numeric_columns = [
        "order_id",
        "product_id",
        "quantity",
        "unit_price",
        "line_total",
    ]

    for column in numeric_columns:
        values = pd.to_numeric(df[column], errors="coerce")
        check(
            values.notna().all(),
            f"Invalid numeric values in {column}",
            errors,
        )

    quantity = pd.to_numeric(df["quantity"], errors="coerce")
    unit_price = pd.to_numeric(df["unit_price"], errors="coerce")
    line_total = pd.to_numeric(df["line_total"], errors="coerce")

    check(
        (quantity.dropna() > 0).all(),
        "Quantity must be positive",
        errors,
    )

    check(
        (unit_price.dropna() >= 0).all(),
        "Negative unit_price",
        errors,
    )

    check(
        (line_total.dropna() >= 0).all(),
        "Negative line_total",
        errors,
    )

    valid = (
        quantity.notna()
        & unit_price.notna()
        & line_total.notna()
    )

    expected = quantity[valid] * unit_price[valid]
    actual = line_total[valid]

    check(
        ((expected - actual).abs() <= 0.01).all(),
        "line_total does not match quantity * unit_price",
        errors,
    )

    return errors


def run_validation():

    total_files = 0
    failed_files = 0

    datasets = {
        "orders": validate_orders,
        "order_items": validate_order_items,
    }

    logger.info("Silver data quality validation started")

    print("\n========== SILVER DATA QUALITY REPORT ==========\n")

    for folder, validator in datasets.items():

        folder_path = BASE_DIR / folder
        files = sorted(folder_path.rglob("*.parquet"))

        if not files:
            failed_files += 1

            message = f"No Parquet files found in {folder_path}"
            print(f"FAIL: {message}")
            logger.error(message)

            continue

        for file in files:

            total_files += 1

            print(f"\nChecking: {file}")

            try:
                errors = validator(file)

                if errors:
                    failed_files += 1

                    print("STATUS: FAILED")

                    for error in errors:
                        print(f"  - {error}")

                    logger.error(
                        "Validation failed: %s | Errors: %s",
                        file,
                        errors,
                    )

                else:
                    print("STATUS: PASSED")

                    logger.info(
                        "Validation passed: %s",
                        file,
                    )

            except Exception:
                failed_files += 1

                logger.exception(
                    "Unexpected validation error: %s",
                    file,
                )

                print("STATUS: FAILED")
                print("  - Unexpected validation error")

    print("\n========== FINAL SUMMARY ==========")
    print("Files checked:", total_files)
    print("Failed files:", failed_files)
    print("Passed files:", total_files - failed_files)

    if failed_files:

        logger.error(
            "Silver validation failed. Files: %s, Failed: %s",
            total_files,
            failed_files,
        )

        print("\nDATA QUALITY CHECK FAILED")
        sys.exit(1)

    logger.info(
        "Silver validation passed. Files: %s, Failed: 0",
        total_files,
    )

    print("\nDATA QUALITY CHECK PASSED")


if __name__ == "__main__":
    run_validation()
