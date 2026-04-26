import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

os.environ['AWS_REGION'] = 'us-east-1'
os.environ['AWS_DEFAULT_REGION'] = 'us-east-1'

spark = SparkSession.builder \
    .appName("CheckSilver") \
    .config("spark.driver.extraJavaOptions", "-Daws.region=us-east-1") \
    .config("spark.executor.extraJavaOptions", "-Daws.region=us-east-1") \
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .config("spark.sql.catalog.demo", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.demo.type", "rest") \
    .config("spark.sql.catalog.demo.uri", "http://iceberg-rest:8181") \
    .config("spark.sql.catalog.demo.io-impl", "org.apache.iceberg.aws.s3.S3FileIO") \
    .config("spark.sql.catalog.demo.s3.endpoint", "http://minio:9000") \
    .config("spark.sql.catalog.demo.s3.path-style-access", "true") \
    .config("spark.sql.catalog.demo.s3.region", "us-east-1") \
    .config("spark.sql.catalog.demo.client.region", "us-east-1") \
    .config("spark.sql.defaultCatalog", "demo") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("\n=================== BẢNG SILVER TRANSACTIONS ===================")
try:
    df_transactions = spark.read.format("iceberg").load("demo.silver.transactions")
    df_transactions.filter(col("amount").isNotNull()).orderBy(col("created_at").desc()).show(5, truncate=False)
    print(f"Tổng số bản ghi transactions: {df_transactions.count()}\n")
except Exception as e:
    print(f"Chưa thể đọc bảng transactions: {e}")

print("\n=================== BẢNG SILVER LOGIN EVENTS ===================")
try:
    df_login = spark.read.table("demo.silver.login_events")
    df_login.orderBy(col("created_at").desc()).show(5, truncate=False)
    print(f"\nTổng số bản ghi login_events: {df_login.count()}")
except Exception as e:
    print(f"Chưa thể đọc bảng login_events: {e}")
