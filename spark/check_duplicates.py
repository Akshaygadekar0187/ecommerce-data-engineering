
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("EcommerceDuplicateCheck") \
    .master("local[*]") \
    .getOrCreate()

orders = spark.read.parquet("storage/lake/silver/orders")

items = spark.read.parquet("storage/lake/silver/order_items")

print("\n========== DUPLICATE CHECK ==========")

print("Orders total:", orders.count())
print("Orders distinct:", orders.dropDuplicates().count())

print("Items total:", items.count())
print("Items distinct:", items.dropDuplicates().count())

print("\n========== ORDER ID CHECK ==========")

orders.groupBy("order_id") \
    .count() \
    .filter("count > 1") \
    .show(10)

print("\n========== ORDER ITEM CHECK ==========")

items.groupBy("order_id", "product_id") \
    .count() \
    .filter("count > 1") \
    .show(10)

spark.stop()
