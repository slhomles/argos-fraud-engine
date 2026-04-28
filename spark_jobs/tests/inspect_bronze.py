import os
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("InspectBronze") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

from pyspark.sql.functions import col
print("--- IN MẪU 5 DÒNG RAW_PAYLOAD TỪ BRONZE (MỚI NHẤT) ---")
df = spark.read.parquet("s3a://lakehouse/bronze/transactions/")
rows = df.filter(col("kafka_timestamp") > "2026-08-22 10:43:32").orderBy(col("kafka_timestamp").desc()).select("raw_payload").take(5)
for i, row in enumerate(rows):
    print(f"Record {i}:", row['raw_payload'])
if not rows:
    print("Không tìm thấy dữ liệu trong bronze transactions!")
