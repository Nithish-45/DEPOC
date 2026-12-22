from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, to_date, when

# 1. Start Spark locally
spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("Retail_Silver_Layer")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# 2. Read Bronze datasets
customers = spark.read.parquet("data/bronze/customers")
products = spark.read.parquet("data/bronze/products")
sales = spark.read.parquet("data/bronze/sales")

print("\n=== BRONZE RECORD COUNTS ===")

print("Customers:", customers.count())
print("Products:", products.count())
print("Sales:", sales.count())

# 3. Identify duplicate IDs
print("\n=== DUPLICATE RECORD CHECK ===")

for name, df, key in [
    ("Customers", customers, "customer_id"),
    ("Products", products, "product_id"),
    ("Sales", sales, "sale_id")
]:
    duplicates = (
        df.groupBy(key)
        .count()
        .filter(col("count") > 1)
    )

    print(f"\n{name} duplicate IDs:")
    duplicates.show()

# 4. Identify missing values
print("\n=== NULL VALUE CHECK ===")

for name, df in [
    ("Customers", customers),
    ("Products", products),
    ("Sales", sales)
]:
    print(f"\n{name}:")

    for column in df.columns:
        missing = df.filter(
            col(column).isNull()
            | (trim(col(column)) == "")
        ).count()

        print(f"{column}: {missing} missing values")

# 5. Clean customers
customers_clean = (
    customers
    .withColumn("customer_id", col("customer_id").cast("int"))
    .withColumn("customer_name", trim(col("customer_name")))
    .withColumn("city", trim(col("city")))
    .dropDuplicates(["customer_id"])
    .filter(
        col("customer_id").isNotNull()
        & col("customer_name").isNotNull()
        & (col("customer_name") != "")
        & col("city").isNotNull()
        & (col("city") != "")
    )
)

# 6. Clean products
products_clean = (
    products
    .withColumn("product_id", col("product_id").cast("int"))
    .withColumn("price", col("price").cast("double"))
    .withColumn("product_name", trim(col("product_name")))
    .withColumn("category", trim(col("category")))
    .dropDuplicates(["product_id"])
    .filter(
        col("product_id").isNotNull()
        & col("product_name").isNotNull()
        & (col("product_name") != "")
        & col("category").isNotNull()
        & (col("category") != "")
        & col("price").isNotNull()
        & (col("price") > 0)
    )
)

# 7. Clean sales
sales_clean = (
    sales
    .withColumn("sale_id", col("sale_id").cast("int"))
    .withColumn("customer_id", col("customer_id").cast("int"))
    .withColumn("product_id", col("product_id").cast("int"))
    .withColumn("quantity", col("quantity").cast("int"))
    # .withColumn("sale_date", to_date(col("sale_date")))
    .withColumn("sale_date", col("sale_date").try_cast("date"))
    .dropDuplicates(["sale_id"])
    .filter(
        col("sale_id").isNotNull()
        & col("customer_id").isNotNull()
        & col("product_id").isNotNull()
        & col("quantity").isNotNull()
        & (col("quantity") > 0)
        & col("sale_date").isNotNull()
    )
)

# 8. Validate customer references
sales_clean = sales_clean.join(
    customers_clean.select("customer_id"),
    on="customer_id",
    how="left_semi"
)

#----------------------------------------------------------
sales_clean.show()

# #Bonus -Identify Rejected Records
# invalid_customers = sales_clean.join(
#     customers_clean.select("customer_id"),
#     on="customer_id",
#     how="left_anti"
# )

# invalid_customers.show()
#----------------------------------------------------------

# 9. Validate product references
sales_clean = sales_clean.join(
    products_clean.select("product_id"),
    on="product_id",
    how="left_semi"
)

# 10. Save Silver datasets
customers_clean.write.mode("overwrite").parquet(
    "data/silver/customers"
)

products_clean.write.mode("overwrite").parquet(
    "data/silver/products"
)

sales_clean.write.mode("overwrite").parquet(
    "data/silver/sales"
)

# 11. Display final counts
print("\n=== SILVER RECORD COUNTS ===")

print("Customers:", customers_clean.count())
print("Products:", products_clean.count())
print("Sales:", sales_clean.count())

print("\nSilver layer completed successfully!")

spark.stop()