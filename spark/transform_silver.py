
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum, count, desc, round

spark = SparkSession.builder \
    .appName("EcommerceTransformations") \
    .master("local[*]") \
    .getOrCreate()

# Read Silver datasets
orders = spark.read.parquet("storage/lake/silver/orders")
items = spark.read.parquet("storage/lake/silver/order_items")

# Remove exact duplicate records
orders = orders.dropDuplicates()
items = items.dropDuplicates()

print("\n========== 1. SELECT ==========")

orders.select(
    "order_id",
    "customer_id",
    "order_total"
).show(5)

print("\n========== 2. FILTER ==========")

high_value_orders = orders.filter(
    col("order_total") > 1000
)

high_value_orders.show(10)

print("\n========== 3. WITH COLUMN ==========")

orders_updated = orders.withColumn(
    "order_category",
    col("order_total").cast("double")
)

orders_updated.show(5)

print("\n========== 4. GROUP BY ==========")

customer_revenue = orders.groupBy(
    "customer_id"
).agg(
    round(sum("order_total"), 2).alias("total_revenue"),
    count("order_id").alias("total_orders")
)

customer_revenue.orderBy(
    desc("total_revenue")
).show(10)

print("\n========== 5. JOIN ==========")

joined_data = orders.join(
    items,
    on="order_id",
    how="inner"
)

joined_data.select(
    orders.order_id,
    orders.customer_id,
    items.product_title,
    items.quantity,
    items.line_total
).show(10)

print("\n========== 6. TOP SELLING PRODUCTS ==========")

top_products = items.groupBy(
    "product_id",
    "product_title"
).agg(
    sum("quantity").alias("total_quantity_sold"),
    round(sum("line_total"), 2).alias("total_sales")
)

top_products.orderBy(
    desc("total_quantity_sold")
).show(10)

# Save results in a separate Spark Gold location
customer_revenue.write \
    .mode("overwrite") \
    .parquet("storage/lake/gold_spark/customer_revenue")

top_products.write \
    .mode("overwrite") \
    .parquet("storage/lake/gold_spark/top_products")

print("\nSpark transformations completed!")

spark.stop()
