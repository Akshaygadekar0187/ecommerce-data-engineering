
from pyspark.sql import SparkSession

# Create Spark Session
spark = SparkSession.builder \
    .appName("EcommerceDataPlatform") \
    .master("local[*]") \
    .getOrCreate()

print("Spark Started Successfully!")

# Create sample data
data = [
    (1, "Rahul", 2500),
    (2, "Priya", 4500),
    (3, "Amit", 1800),
    (4, "Sneha", 5200)
]

columns = ["customer_id", "name", "revenue"]

df = spark.createDataFrame(data, columns)

# Display data
df.show()

# Calculate total revenue
df.groupBy().sum("revenue").show()

spark.stop()
