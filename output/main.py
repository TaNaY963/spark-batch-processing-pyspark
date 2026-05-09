from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum, avg, count

# -----------------------------------
# Create Spark Session
# -----------------------------------

spark = SparkSession.builder \
    .appName("Spark Batch Processing Project") \
    .getOrCreate()

print("Spark Session Created Successfully!")

# -----------------------------------
# Read CSV File
# -----------------------------------

df = spark.read.csv(
    "data/sales_data.csv",
    header=True,
    inferSchema=True
)

print("Original Dataset:")
df.show()

# -----------------------------------
# Data Cleaning
# -----------------------------------

# Remove duplicate rows
df = df.dropDuplicates()

# Remove null values
df = df.na.drop()

print("Cleaned Dataset:")
df.show()

# -----------------------------------
# Data Transformation
# -----------------------------------

# Create Total Amount Column
df = df.withColumn(
    "total_amount",
    col("price") * col("quantity")
)

print("Dataset After Transformation:")
df.show()

# -----------------------------------
# Aggregation 1
# Total Sales By Category
# -----------------------------------

category_sales = df.groupBy("category") \
    .agg(
        sum("total_amount").alias("total_sales")
    )

print("Category Wise Sales:")
category_sales.show()

# -----------------------------------
# Aggregation 2
# City Wise Sales
# -----------------------------------

city_sales = df.groupBy("city") \
    .agg(
        sum("total_amount").alias("city_total_sales")
    )

print("City Wise Sales:")
city_sales.show()

# -----------------------------------
# Aggregation 3
# Average Product Price
# -----------------------------------

average_price = df.groupBy("product") \
    .agg(
        avg("price").alias("average_price")
    )

print("Average Product Price:")
average_price.show()

# -----------------------------------
# Aggregation 4
# Product Count
# -----------------------------------

product_count = df.groupBy("product") \
    .agg(
        count("product").alias("total_orders")
    )

print("Product Order Count:")
product_count.show()

# -----------------------------------
# Save Output Files
# -----------------------------------

category_sales.write.mode("overwrite") \
    .option("header", True) \
    .csv("output/category_sales")

city_sales.write.mode("overwrite") \
    .option("header", True) \
    .csv("output/city_sales")

average_price.write.mode("overwrite") \
    .option("header", True) \
    .csv("output/average_price")

product_count.write.mode("overwrite") \
    .option("header", True) \
    .csv("output/product_count")

print("Output Files Saved Successfully!")

# -----------------------------------
# Save As Parquet (Industry Standard)
# -----------------------------------

df.write.mode("overwrite") \
    .parquet("output/parquet_data")

print("Parquet File Saved Successfully!")

# -----------------------------------
# Spark SQL Example
# -----------------------------------

df.createOrReplaceTempView("sales")

sql_result = spark.sql("""
SELECT
    category,
    SUM(total_amount) AS total_sales
FROM sales
GROUP BY category
ORDER BY total_sales DESC
""")

print("Spark SQL Result:")
sql_result.show()

# -----------------------------------
# Stop Spark Session
# -----------------------------------

spark.stop()

print("Batch Processing Completed Successfully!")