from pyspark.sql import SparkSession
from pyspark.sql.functions import sum, count, col

spark = SparkSession.builder \
    .appName("Product51Investigation") \
    .getOrCreate()

# Use the same Silver paths as production_etl.py
items = spark.read.parquet(
    "storage/lake/silver/order_items"
)

print("\n===== PRODUCT 51 SOURCE RECORDS =====")

items.filter(
    col("product_id") == 51
).orderBy("order_id").show(100, False)

print("\n===== PRODUCT 51 AGGREGATION =====")

items.filter(
    col("product_id") == 51
).groupBy(
    "product_id",
    "product_title"
).agg(
    sum("quantity").alias("total_quantity"),
    sum("line_total").alias("total_sales"),
    count("*").alias("record_count")
).show(truncate=False)

spark.stop()
