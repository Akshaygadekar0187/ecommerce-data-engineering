from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName("GoldProduct51Validation") \
    .getOrCreate()

gold = spark.read.parquet(
    "storage/lake/gold_spark/product_sales"
)

print("\n===== SPARK GOLD PRODUCT 51 =====")

gold.filter(
    col("product_id") == 51
).show(truncate=False)

print("\n===== GOLD PRODUCT 51 SCHEMA =====")

gold.printSchema()

spark.stop()
