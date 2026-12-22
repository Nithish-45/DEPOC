from pyspark.sql import SparkSession
from pathlib import Path
import sqlite3

# 1. Start Spark locally
spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("Retail_Gold_Layer")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# 2. Read Silver datasets
customers = spark.read.parquet("data/silver/customers")
products = spark.read.parquet("data/silver/products")
sales = spark.read.parquet("data/silver/sales")

print("\n=== SILVER RECORD COUNTS ===")

print("Customers:", customers.count())
print("Products:", products.count())
print("Sales:", sales.count())

# 3. Create Spark SQL temporary views
customers.createOrReplaceTempView("customers")
products.createOrReplaceTempView("products")
sales.createOrReplaceTempView("sales")

# 4. Create detailed sales reporting data
sales_detail = spark.sql("""
    SELECT
        s.sale_id,
        s.sale_date,
        c.customer_id,
        c.customer_name,
        c.city,
        p.product_id,
        p.product_name,
        p.category,
        s.quantity,
        p.price,
        ROUND(s.quantity * p.price, 2) AS revenue
    FROM sales s
    INNER JOIN customers c
        ON s.customer_id = c.customer_id
    INNER JOIN products p
        ON s.product_id = p.product_id
""")

print("\n=== SALES DETAIL ===")
sales_detail.show(10, truncate=False)

# 5. Register detailed sales view
sales_detail.createOrReplaceTempView("sales_detail")

# 6. Aggregate sales by product
product_sales = spark.sql("""
    SELECT
        product_id,
        product_name,
        category,
        SUM(quantity) AS total_quantity,
        ROUND(SUM(revenue), 2) AS total_revenue,
        COUNT(*) AS total_transactions
    FROM sales_detail
    GROUP BY
        product_id,
        product_name,
        category
""")

print("\n=== PRODUCT SALES ===")
product_sales.show(20, truncate=False)

# 7. Aggregate sales by city
city_sales = spark.sql("""
    SELECT
        city,
        ROUND(SUM(revenue), 2) AS total_revenue,
        SUM(quantity) AS total_quantity,
        COUNT(*) AS total_transactions
    FROM sales_detail
    GROUP BY city
""")

print("\n=== CITY SALES ===")
city_sales.show(truncate=False)

# 8. Save Gold Parquet datasets
sales_detail.write.mode("overwrite").parquet(
    "data/gold/sales_detail"
)

product_sales.write.mode("overwrite").parquet(
    "data/gold/product_sales"
)

city_sales.write.mode("overwrite").parquet(
    "data/gold/city_sales"
)

print("\nGold Parquet datasets created successfully!")

# 9. Create SQLite database
Path("database").mkdir(exist_ok=True)

connection = sqlite3.connect("database/mart.db")

# 10. Load Gold data into SQLite
sales_detail.toPandas().to_sql(
    "sales_detail",
    connection,
    if_exists="replace",
    index=False
)

product_sales.toPandas().to_sql(
    "product_sales",
    connection,
    if_exists="replace",
    index=False
)

city_sales.toPandas().to_sql(
    "city_sales",
    connection,
    if_exists="replace",
    index=False
)

connection.close()

print("\nGold data loaded into SQLite successfully!")

spark.stop()

print("\nDay 3 Gold pipeline completed successfully!")