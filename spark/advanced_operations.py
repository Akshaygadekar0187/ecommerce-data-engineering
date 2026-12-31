
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, sum, count, desc,
    row_number, rank, dense_rank
)
from pyspark.sql.window import Window

spark = SparkSession.builder \
    .appName("EcommerceAdvancedSpark") \
    .master("local[*]") \
    .getOrCreate()

# Read Silver data
orders = spark.read.parquet("storage/lake/silver/orders")
items = spark.read.parquet("storage/lake/silver/order_items")

# Remove exact duplicate rows
orders = orders.dropDuplicates()
items = items.dropDuplicates()

# =====================================
# 1. CUSTOMER REVENUE
# =====================================

customer_revenue = orders.groupBy("customer_id").agg(
    sum("order_total").alias("total_revenue"),
    count("order_id").alias("total_orders")
)

print("\n===== CUSTOMER REVENUE =====")

customer_revenue.orderBy(
    desc("total_revenue")
).show(10)

# =====================================
# 2. ROW_NUMBER, RANK, DENSE_RANK
# =====================================

revenue_window = Window.orderBy(
    desc("total_revenue")
)

ranked_customers = customer_revenue \
    .withColumn(
        "row_number",
        row_number().over(revenue_window)
    ) \
    .withColumn(
        "rank",
        rank().over(revenue_window)
    ) \
    .withColumn(
        "dense_rank",
        dense_rank().over(revenue_window)
    )

print("\n===== CUSTOMER RANKING =====")

ranked_customers.orderBy("row_number").show(20)

# =====================================
# 3. TOP 3 PRODUCTS
# =====================================

product_sales = items.groupBy(
    "product_id",
    "product_title"
).agg(
    sum("quantity").alias("total_quantity"),
    sum("line_total").alias("total_sales")
)

product_window = Window.orderBy(
    desc("total_quantity")
)

top_products = product_sales.withColumn(
    "product_rank",
    dense_rank().over(product_window)
)

print("\n===== TOP 3 PRODUCTS =====")

top_products.filter(
    col("product_rank") <= 3
).orderBy("product_rank").show()

# =====================================
# 4. CUSTOMER ORDER NUMBER
# =====================================

customer_window = Window.partitionBy(
    "customer_id"
).orderBy("order_id")

customer_orders = orders.withColumn(
    "customer_order_number",
    row_number().over(customer_window)
)

print("\n===== CUSTOMER ORDER HISTORY =====")

customer_orders.select(
    "customer_id",
    "order_id",
    "order_total",
    "customer_order_number"
).orderBy(
    "customer_id",
    "order_id"
).show(20)

# =====================================
# 5. RUNNING REVENUE PER CUSTOMER
# =====================================

running_window = Window.partitionBy(
    "customer_id"
).orderBy(
    "order_id"
).rowsBetween(
    Window.unboundedPreceding,
    Window.currentRow
)

running_revenue = orders.withColumn(
    "running_revenue",
    sum("order_total").over(running_window)
)

print("\n===== RUNNING REVENUE =====")

running_revenue.select(
    "customer_id",
    "order_id",
    "order_total",
    "running_revenue"
).orderBy(
    "customer_id",
    "order_id"
).show(20)

# =====================================
# 6. PARTITIONING
# =====================================

print("\n===== DATA PARTITIONS =====")

print("Orders partitions:", orders.rdd.getNumPartitions())

partitioned_orders = orders.repartition(4, "customer_id")

print(
    "After repartition:",
    partitioned_orders.rdd.getNumPartitions()
)

# =====================================
# 7. EXPLAIN PLAN
# =====================================

print("\n===== SPARK EXECUTION PLAN =====")

customer_revenue.explain("formatted")

# =====================================
# 8. SAVE RESULTS
# =====================================

ranked_customers.write \
    .mode("overwrite") \
    .parquet("storage/lake/gold_spark/customer_rankings")

top_products.write \
    .mode("overwrite") \
    .parquet("storage/lake/gold_spark/product_rankings")

running_revenue.write \
    .mode("overwrite") \
    .parquet("storage/lake/gold_spark/running_revenue")

print("\nAdvanced Spark operations completed!")

spark.stop()
