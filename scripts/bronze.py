from pyspark.sql import SparkSession
from pathlib import Path

# Start Spark locally on your Mac
spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("Retail_Bronze_Layer")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

tables = ["customers", "products", "sales"]

for table in tables:

    print(f"\nProcessing {table}...")

    # Read raw CSV without changing data types
    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(f"data/raw/{table}.csv")
    )

    print("Raw record count:", df.count())

    # Display sample records
    df.show(5, truncate=False)

    # Save raw data as Parquet
    df.write.mode("overwrite").parquet(
        f"data/bronze/{table}"
    )

    print(f"Bronze {table} completed successfully!")

spark.stop()

print("\nAll Bronze datasets created successfully!")
