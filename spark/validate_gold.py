import logging
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    sum as spark_sum,
    count,
    round,
    abs as spark_abs,
    lit
)

# --------------------------------------------------
# PATHS
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parent.parent

SILVER_ORDERS = PROJECT_ROOT / "storage/lake/silver/orders"
SILVER_ITEMS = PROJECT_ROOT / "storage/lake/silver/order_items"

GOLD_PATH = PROJECT_ROOT / "storage/lake/gold_spark"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger("GoldDataQuality")

checks = []


# --------------------------------------------------
# VALIDATION RESULT HANDLER
# --------------------------------------------------

def record_check(name, passed, details=""):

    status = "PASS" if passed else "FAIL"

    checks.append({
        "check": name,
        "status": status,
        "details": str(details)
    })

    logger.info("[%s] %s | %s", status, name, details)


# --------------------------------------------------
# SPARK SESSION
# --------------------------------------------------

def create_spark_session():

    return (
        SparkSession.builder
        .appName("EcommerceGoldDataQuality")
        .master("local[*]")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


# --------------------------------------------------
# READ AND CLEAN SILVER
# --------------------------------------------------

def read_and_clean_silver(spark):

    logger.info("Reading Silver datasets")

    orders = spark.read.parquet(str(SILVER_ORDERS))
    items = spark.read.parquet(str(SILVER_ITEMS))

    # Match production_etl.py cleaning rules.
    orders = orders.dropDuplicates()
    items = items.dropDuplicates()

    orders = orders.filter(
        col("order_id").isNotNull()
        & col("customer_id").isNotNull()
        & col("order_total").isNotNull()
        & (col("order_total") >= 0)
    )

    items = items.filter(
        col("order_id").isNotNull()
        & col("product_id").isNotNull()
        & col("quantity").isNotNull()
        & (col("quantity") > 0)
        & col("line_total").isNotNull()
        & (col("line_total") >= 0)
    )

    return orders, items


# --------------------------------------------------
# BASIC DATA QUALITY CHECKS
# --------------------------------------------------

def validate_silver(orders, items):

    order_count = orders.count()
    item_count = items.count()

    record_check(
        "Silver orders are not empty",
        order_count > 0,
        f"Orders: {order_count}"
    )

    record_check(
        "Silver order items are not empty",
        item_count > 0,
        f"Items: {item_count}"
    )

    duplicate_orders = (
        orders.groupBy("order_id")
        .count()
        .filter(col("count") > 1)
        .limit(1)
        .count()
    )

    record_check(
        "Silver order IDs are unique",
        duplicate_orders == 0,
        f"Duplicate order IDs: {duplicate_orders}"
    )

    orphan_items = (
        items.join(
            orders.select("order_id"),
            on="order_id",
            how="left_anti"
        ).count()
    )

    record_check(
        "Silver items have matching orders",
        orphan_items == 0,
        f"Orphan items: {orphan_items}"
    )

    return order_count, item_count


# --------------------------------------------------
# GOLD DATA QUALITY CHECKS
# --------------------------------------------------

def validate_gold_nulls_and_duplicates(
    customer_sales,
    product_sales,
    order_analytics
):

    datasets = [
        (
            "Gold customer sales",
            customer_sales,
            ["customer_id"]
        ),
        (
            "Gold product sales",
            product_sales,
            ["product_id", "product_title"]
        ),
        (
            "Gold order analytics",
            order_analytics,
            ["order_id"]
        )
    ]

    for name, df, key_columns in datasets:

        null_condition = None

        for column_name in key_columns:

            condition = col(column_name).isNull()

            null_condition = (
                condition if null_condition is None
                else null_condition | condition
            )

        null_count = df.filter(null_condition).count()

        record_check(
            f"{name} has no null business keys",
            null_count == 0,
            f"Rows with null keys: {null_count}"
        )

        duplicate_count = (
            df.groupBy(*key_columns)
            .count()
            .filter(col("count") > 1)
            .limit(1)
            .count()
        )

        record_check(
            f"{name} has unique business keys",
            duplicate_count == 0,
            f"Duplicate key groups: {duplicate_count}"
        )


# --------------------------------------------------
# RECONCILIATION HELPER
# --------------------------------------------------

def compare_aggregates(
    name,
    expected,
    actual,
    keys,
    numeric_columns
):

    joined = expected.alias("e").join(
        actual.alias("a"),
        on=keys,
        how="full_outer"
    )

    mismatch_condition = None

    for key in keys:

        condition = (
            col(f"e.{key}").isNull()
            | col(f"a.{key}").isNull()
        )

        mismatch_condition = (
            condition if mismatch_condition is None
            else mismatch_condition | condition
        )

    for column_name in numeric_columns:

        condition = (
            spark_abs(
                col(f"e.{column_name}")
                - col(f"a.{column_name}")
            ) > lit(0.01)
        )

        mismatch_condition = (
            mismatch_condition | condition
        )

    mismatch_count = joined.filter(
        mismatch_condition
    ).count()

    record_check(
        name,
        mismatch_count == 0,
        f"Mismatched groups: {mismatch_count}"
    )


# --------------------------------------------------
# CUSTOMER SALES RECONCILIATION
# --------------------------------------------------

def validate_customer_sales(orders, customer_sales):

    expected = orders.groupBy(
        "customer_id"
    ).agg(
        round(
            spark_sum("order_total"), 2
        ).alias("total_revenue"),

        count("order_id").alias("total_orders")
    )

    actual = customer_sales.select(
        "customer_id",
        "total_revenue",
        "total_orders"
    )

    compare_aggregates(
        "Customer revenue and order count reconciliation",
        expected,
        actual,
        ["customer_id"],
        ["total_revenue", "total_orders"]
    )


# --------------------------------------------------
# PRODUCT SALES RECONCILIATION
# --------------------------------------------------

def validate_product_sales(items, product_sales):

    expected = items.groupBy(
        "product_id",
        "product_title"
    ).agg(
        spark_sum("quantity").alias("total_quantity_sold"),

        round(
            spark_sum("line_total"), 2
        ).alias("total_sales")
    )

    actual = product_sales.select(
        "product_id",
        "product_title",
        "total_quantity_sold",
        "total_sales"
    )

    compare_aggregates(
        "Product quantity and revenue reconciliation",
        expected,
        actual,
        ["product_id", "product_title"],
        ["total_quantity_sold", "total_sales"]
    )


# --------------------------------------------------
# ORDER ANALYTICS RECONCILIATION
# --------------------------------------------------

def validate_order_analytics(
    orders,
    items,
    order_analytics
):

    item_summary = items.groupBy(
        "order_id"
    ).agg(
        spark_sum("quantity").alias("item_total_quantity"),

        round(
            spark_sum("line_total"), 2
        ).alias("items_revenue")
    )

    expected = orders.join(
        item_summary,
        on="order_id",
        how="inner"
    ).select(
        "order_id",
        "item_total_quantity",
        "items_revenue"
    )

    actual = order_analytics.select(
        "order_id",
        "item_total_quantity",
        "items_revenue"
    )

    compare_aggregates(
        "Order analytics reconciliation",
        expected,
        actual,
        ["order_id"],
        ["item_total_quantity", "items_revenue"]
    )


# --------------------------------------------------
# FINAL REPORT
# --------------------------------------------------

def print_report():

    passed = sum(
        1 for check in checks
        if check["status"] == "PASS"
    )

    failed = sum(
        1 for check in checks
        if check["status"] == "FAIL"
    )

    print("\n" + "=" * 65)
    print("          E-COMMERCE GOLD DATA QUALITY REPORT")
    print("=" * 65)

    for check in checks:

        print(
            f"[{check['status']}] "
            f"{check['check']} | {check['details']}"
        )

    print("-" * 65)
    print(f"Total checks : {len(checks)}")
    print(f"Passed       : {passed}")
    print(f"Failed       : {failed}")
    print("=" * 65)

    if failed > 0:
        print("DATA QUALITY STATUS: FAILED")
        return False

    print("DATA QUALITY STATUS: PASSED")
    return True


# --------------------------------------------------
# MAIN
# --------------------------------------------------

def main():

    spark = None

    try:

        logger.info("Starting Gold data quality validation")

        spark = create_spark_session()

        orders, items = read_and_clean_silver(spark)

        validate_silver(orders, items)

        customer_sales = spark.read.parquet(
            str(GOLD_PATH / "customer_sales")
        )

        product_sales = spark.read.parquet(
            str(GOLD_PATH / "product_sales")
        )

        order_analytics = spark.read.parquet(
            str(GOLD_PATH / "order_analytics")
        )

        validate_gold_nulls_and_duplicates(
            customer_sales,
            product_sales,
            order_analytics
        )

        validate_customer_sales(
            orders,
            customer_sales
        )

        validate_product_sales(
            items,
            product_sales
        )

        validate_order_analytics(
            orders,
            items,
            order_analytics
        )

        success = print_report()

        if not success:
            sys.exit(1)

    except Exception:

        logger.exception("Gold data quality validation failed")
        sys.exit(1)

    finally:

        if spark is not None:
            spark.stop()
            logger.info("Spark session stopped")


if __name__ == "__main__":
    main()
