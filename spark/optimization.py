
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, sum, count, broadcast, desc
)
from pyspark import StorageLevel

# =====================================
# 1. SPARK CONFIGURATION
# =====================================

spark = SparkSession.builder \
    .appName("EcommerceSparkOptimization") \
    .master("local[*]") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
    .config("spark.sql.adaptive.skewJoin.enabled", "true") \
    .config("spark.sql.shuffle.partitions", "8") \
    .config("spark.sql.autoBroadcastJoinThreshold", "-1") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("\n===== SPARK CONFIGURATION =====")

print("AQE:", spark.conf.get("spark.sql.adaptive.enabled"))
print("Shuffle partitions:", spark.conf.get("spark.sql.shuffle.partitions"))

# =====================================
# 2. READ SILVER DATA
# =====================================

orders = spark.read.parquet(
    "storage/lake/silver/orders"
).dropDuplicates()

items = spark.read.parquet(
    "storage/lake/silver/order_items"
).dropDuplicates()

print("\n===== DATA COUNTS =====")

print("Orders:", orders.count())
print("Items:", items.count())

# =====================================
# 3. CACHE DATA
# =====================================

print("\n===== CACHE DEMONSTRATION =====")

orders.persist(StorageLevel.MEMORY_AND_DISK)

print("Cached orders:", orders.count())

# =====================================
# 4. CREATE CUSTOMER SUMMARY
# =====================================

customer_summary = orders.groupBy(
    "customer_id"
).agg(
    sum("order_total").alias("customer_revenue"),
    count("order_id").alias("total_orders")
)

print("\n===== CUSTOMER SUMMARY =====")

customer_summary.show(10)

# =====================================
# 5. NORMAL JOIN
# =====================================

print("\n===== NORMAL JOIN PLAN =====")

normal_join = orders.join(
    customer_summary,
    on="customer_id",
    how="inner"
)

normal_join.explain("formatted")

# =====================================
# 6. BROADCAST JOIN
# =====================================

print("\n===== BROADCAST JOIN PLAN =====")

broadcast_join = orders.join(
    broadcast(customer_summary),
    on="customer_id",
    how="inner"
)

broadcast_join.explain("formatted")

print("\n===== BROADCAST JOIN RESULT =====")

broadcast_join.select(
    "customer_id",
    "order_id",
    "order_total",
    "customer_revenue",
    "total_orders"
).show(10)

# =====================================
# 7. REPARTITION
# =====================================

print("\n===== REPARTITION =====")

repartitioned = orders.repartition(
    4,
    "customer_id"
)

print(
    "Repartition count:",
    repartitioned.rdd.getNumPartitions()
)

# =====================================
# 8. COALESCE
# =====================================

coalesced = repartitioned.coalesce(2)

print(
    "Coalesce count:",
    coalesced.rdd.getNumPartitions()
)

# =====================================
# 9. SAVE OPTIMIZED GOLD DATA
# =====================================

print("\n===== SAVING GOLD DATA =====")

broadcast_join.write \
    .mode("overwrite") \
    .parquet("storage/lake/gold_spark/optimized_customer_orders")

customer_summary.write \
    .mode("overwrite") \
    .parquet("storage/lake/gold_spark/optimized_customer_summary")

print("Gold datasets saved successfully!")

# =====================================
# 10. RELEASE CACHE
# =====================================

orders.unpersist()

print("\n===== OPTIMIZATION COMPLETED =====")

spark.stop()
