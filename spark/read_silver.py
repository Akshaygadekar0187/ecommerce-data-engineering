
from pyspark.sql import SparkSession

# 1. Start Spark
spark = SparkSession.builder \
    .appName("EcommerceSilverReader") \
    .master("local[*]") \
    .getOrCreate()

print("\n========== SPARK STARTED ==========\n")

# 2. Dataset paths
orders_path = "storage/lake/silver/orders"
items_path = "storage/lake/silver/order_items"

# 3. Read partitioned Parquet datasets
orders_df = spark.read \
    .option("basePath", orders_path) \
    .parquet(orders_path)

items_df = spark.read \
    .option("basePath", items_path) \
    .parquet(items_path)

# 4. Display schemas
print("\n========== ORDERS SCHEMA ==========\n")
orders_df.printSchema()

print("\n========== ORDER ITEMS SCHEMA ==========\n")
items_df.printSchema()

# 5. Display sample records
print("\n========== ORDERS DATA ==========\n")
orders_df.show(5, truncate=False)

print("\n========== ORDER ITEMS DATA ==========\n")
items_df.show(5, truncate=False)

# 6. Count records
print("\n========== RECORD COUNTS ==========\n")

orders_count = orders_df.count()
items_count = items_df.count()

print("Total Orders:", orders_count)
print("Total Order Items:", items_count)

# 7. Stop Spark
spark.stop()

print("\n========== SPARK COMPLETED ==========\n")
