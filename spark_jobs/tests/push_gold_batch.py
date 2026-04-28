import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, hour, dayofweek

os.environ['AWS_REGION'] = 'us-east-1'
os.environ['AWS_DEFAULT_REGION'] = 'us-east-1'

spark = SparkSession.builder \
    .appName("SilverToGoldBatch") \
    .config("spark.driver.extraJavaOptions", "-Daws.region=us-east-1") \
    .config("spark.executor.extraJavaOptions", "-Daws.region=us-east-1") \
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .config("spark.sql.catalog.demo", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.demo.type", "rest") \
    .config("spark.sql.catalog.demo.uri", "http://iceberg-rest:8181") \
    .config("spark.sql.catalog.demo.io-impl", "org.apache.iceberg.aws.s3.S3FileIO") \
    .config("spark.sql.catalog.demo.s3.endpoint", "http://minio:9000") \
    .config("spark.sql.catalog.demo.s3.path-style-access", "true") \
    .config("spark.sql.defaultCatalog", "demo") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Đọc toàn bộ dữ liệu từ Silver
df_batch = spark.read.format("iceberg").load("demo.silver.transactions")

print(f"Bắt đầu chuyển {df_batch.count()} bản ghi từ Silver sang Gold...")

# Cast và thêm cột
enriched_df = df_batch.withColumn("created_at", col("created_at").cast("timestamp")) \
                      .withColumn("hour_of_day", hour(col("created_at"))) \
                      .withColumn("day_of_week", dayofweek(col("created_at"))) \
                      .withColumn("is_weekend", col("day_of_week").isin([1, 7])) \
                      .drop("ingest_timestamp")

enriched_df.createOrReplaceTempView("batch_fact_tx")

# Ghi vào Gold
spark.sql("""
    MERGE INTO demo.gold.fact_transactions t
    USING batch_fact_tx s
    ON t.transaction_id = s.transaction_id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")

print("Đã nạp xong toàn bộ dữ liệu vào bảng fact_transactions (Gold layer).")
spark.stop()
