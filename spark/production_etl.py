
import logging
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    sum as spark_sum,
    count,
    round,
    current_timestamp,
    desc
)

# =========================================
# 1. PROJECT CONFIGURATION
# =========================================

PROJECT_ROOT = Path(__file__).resolve().parent.parent

SILVER_ORDERS = str(
    PROJECT_ROOT / "storage/lake/silver/orders"
)

SILVER_ITEMS = str(
    PROJECT_ROOT / "storage/lake/silver/order_items"
)

GOLD_PATH = PROJECT_ROOT / "storage/lake/gold_spark"

LOG_PATH = PROJECT_ROOT / "logs"

LOG_PATH.mkdir(parents=True, exist_ok=True)
GOLD_PATH.mkdir(parents=True, exist_ok=True)

# =========================================
# 2. LOGGING CONFIGURATION
# =========================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    handlers=[
        logging.FileHandler(LOG_PATH / "spark_etl.log"),
        logging.StreamHandler(sys.stdout)
    ]
)

logger = logging.getLogger("EcommerceSparkETL")


# =========================================
# 3. START SPARK
# =========================================

def create_spark_session():

    spark = SparkSession.builder \
        .appName("EcommerceProductionETL") \
        .master("local[*]") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.adaptive.skewJoin.enabled", "true") \
        .config("spark.sql.shuffle.partitions", "8") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    return spark


# =========================================
# 4. READ SILVER DATA
# =========================================

def read_silver_data(spark):

    logger.info("Reading Silver datasets")

    orders = spark.read.parquet(SILVER_ORDERS)

    items = spark.read.parquet(SILVER_ITEMS)

    logger.info("Silver datasets loaded successfully")

    return orders, items


# =========================================
# 5. DATA CLEANING
# =========================================

def clean_data(orders, items):

    logger.info("Starting data cleaning")

    # Remove exact duplicate records
    orders = orders.dropDuplicates()

    items = items.dropDuplicates()

    # Remove invalid orders
    orders = orders.filter(
        col("order_id").isNotNull() &
        col("customer_id").isNotNull() &
        col("order_total").isNotNull() &
        (col("order_total") >= 0)
    )

    # Remove invalid order items
    items = items.filter(
        col("order_id").isNotNull() &
        col("product_id").isNotNull() &
        col("quantity").isNotNull() &
        (col("quantity") > 0) &
        col("line_total").isNotNull() &
        (col("line_total") >= 0)
    )

    logger.info("Data cleaning completed")

    return orders, items


# =========================================
# 6. DATA QUALITY VALIDATION
# =========================================

def validate_data(orders, items):

    logger.info("Starting data quality validation")

    order_count = orders.count()
    item_count = items.count()

    if order_count == 0:
        raise ValueError("Orders dataset is empty")

    if item_count == 0:
        raise ValueError("Order items dataset is empty")

    # Check order ID uniqueness
    duplicate_orders = orders.groupBy(
        "order_id"
    ).count().filter(
        col("count") > 1
    ).limit(1).count()

    if duplicate_orders > 0:
        raise ValueError(
            "Duplicate order IDs found after exact deduplication"
        )

    # Check referential integrity
    orphan_items = items.join(
        orders.select("order_id"),
        on="order_id",
        how="left_anti"
    ).count()

    if orphan_items > 0:
        raise ValueError(
            f"Found {orphan_items} order items without matching orders"
        )

    logger.info(f"Valid orders: {order_count}")
    logger.info(f"Valid order items: {item_count}")
    logger.info("Data quality validation passed")

    return order_count, item_count


# =========================================
# 7. CREATE GOLD CUSTOMER SALES
# =========================================

def create_customer_sales(orders):

    logger.info("Creating customer sales dataset")

    customer_sales = orders.groupBy(
        "customer_id"
    ).agg(
        round(
            spark_sum("order_total"), 2
        ).alias("total_revenue"),

        count("order_id").alias("total_orders")
    ).withColumn(
        "processed_at",
        current_timestamp()
    )

    return customer_sales


# =========================================
# 8. CREATE GOLD PRODUCT SALES
# =========================================

def create_product_sales(items):

    logger.info("Creating product sales dataset")

    product_sales = items.groupBy(
        "product_id",
        "product_title"
    ).agg(
        spark_sum("quantity").alias("total_quantity_sold"),

        round(
            spark_sum("line_total"), 2
        ).alias("total_sales")
    ).withColumn(
        "processed_at",
        current_timestamp()
    )

    return product_sales


# =========================================
# 9. CREATE GOLD ORDER ANALYTICS
# =========================================


def create_order_analytics(orders, items):

    logger.info("Creating order analytics dataset")

    item_summary = items.groupBy(
        "order_id"
    ).agg(
        spark_sum("quantity").alias("item_total_quantity"),

        round(
            spark_sum("line_total"), 2
        ).alias("items_revenue")
    )

    order_analytics = orders.join(
        item_summary,
        on="order_id",
        how="inner"
    ).withColumn(
        "processed_at",
        current_timestamp()
    )

    return order_analytics



# =========================================
# 10. SAVE GOLD PARQUET DATA
# =========================================

def save_gold_data(customer_sales, product_sales, order_analytics):

    logger.info("Saving Gold Parquet datasets")

    customer_sales.write \
        .mode("overwrite") \
        .parquet(str(GOLD_PATH / "customer_sales"))

    product_sales.write \
        .mode("overwrite") \
        .parquet(str(GOLD_PATH / "product_sales"))

    order_analytics.write \
        .mode("overwrite") \
        .parquet(str(GOLD_PATH / "order_analytics"))

    logger.info("All Gold datasets saved successfully")


# =========================================
# 11. MAIN ETL EXECUTION
# =========================================

def main():

    spark = None

    try:

        logger.info("========== SPARK ETL STARTED ==========")

        spark = create_spark_session()

        orders, items = read_silver_data(spark)

        orders, items = clean_data(orders, items)

        order_count, item_count = validate_data(
            orders, items
        )

        customer_sales = create_customer_sales(orders)

        product_sales = create_product_sales(items)

        order_analytics = create_order_analytics(
            orders, items
        )

        save_gold_data(
            customer_sales,
            product_sales,
            order_analytics
        )

        logger.info("========== ETL SUMMARY ==========")

        logger.info(f"Orders processed: {order_count}")
        logger.info(f"Items processed: {item_count}")

        logger.info(
            f"Customers generated: {customer_sales.count()}"
        )

        logger.info(
            f"Products generated: {product_sales.count()}"
        )

        logger.info(
            f"Order analytics generated: {order_analytics.count()}"
        )

        logger.info("========== ETL SUCCESS ==========")

    except Exception:

        logger.exception("Spark ETL FAILED")

        raise

    finally:

        if spark is not None:
            spark.stop()

            logger.info("Spark session stopped")


if __name__ == "__main__":
    main()
