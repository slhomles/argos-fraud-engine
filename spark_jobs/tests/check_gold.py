from pyspark.sql import SparkSession
import os

# Set AWS/MinIO credentials
os.environ["AWS_ACCESS_KEY_ID"] = "minioadmin"
os.environ["AWS_SECRET_ACCESS_KEY"] = "minioadmin"
os.environ["AWS_REGION"] = "us-east-1"
os.environ["AWS_DEFAULT_REGION"] = "us-east-1"

# Initialize Spark Session for Iceberg
spark = SparkSession.builder \
    .appName("Check_Gold_Data") \
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .config("spark.sql.catalog.demo", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.demo.type", "rest") \
    .config("spark.sql.catalog.demo.uri", "http://iceberg-rest:8181") \
    .config("spark.sql.catalog.demo.io-impl", "org.apache.iceberg.aws.s3.S3FileIO") \
    .config("spark.sql.catalog.demo.s3.endpoint", "http://minio:9000") \
    .config("spark.sql.catalog.demo.s3.path-style-access", "true") \
    .config("spark.sql.defaultCatalog", "demo") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("\n" + "="*50)
print("KIỂM TRA DỮ LIỆU TẦNG GOLD (fact_transactions)")
print("="*50)

try:
    df = spark.sql("SELECT * FROM demo.gold.fact_transactions")
    if df.count() == 0:
        print("Bảng hiện tại đang trống (0 bản ghi).")
        print("Có vẻ job silver_to_gold lúc nãy chưa kịp ghi dữ liệu trước khi bị dừng.")
    else:
        print(f"Có {df.count()} bản ghi trong bảng.")
        df.show(truncate=False)
except Exception as e:
    print(f"Lỗi truy vấn: {e}")

print("="*50)
spark.stop()
