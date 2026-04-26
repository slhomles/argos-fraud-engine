import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, get_json_object, row_number, coalesce, to_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType, TimestampType
from pyspark.sql.window import Window

# Cấu hình đường dẫn để import được utils
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from utils.config_loader import create_spark_session

def create_spark_session_local():
    # Sử dụng hàm từ config_loader
    return create_spark_session("BronzeToSilverIceberg")

# Định nghĩa Schema cho CDC Transactions Payload
# Định nghĩa Schema cho CDC Transactions Payload
transaction_schema = StructType([
    StructField("transaction_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("from_account_id", StringType(), True),
    StructField("method_id", StringType(), True),
    StructField("amount", StringType(), True),
    StructField("currency", StringType(), True),
    StructField("transaction_type", StringType(), True),
    StructField("status", StringType(), True),
    StructField("device_id", StringType(), True),
    StructField("ip_address", StringType(), True),
    StructField("latitude", StringType(), True),
    StructField("longitude", StringType(), True),
    StructField("merchant_code", StringType(), True),
    StructField("mcc", StringType(), True),
    StructField("created_at", StringType(), True)
])

# Định nghĩa Schema cho CDC Login Events Payload
login_schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("event_status", StringType(), True),
    StructField("ip_address", StringType(), True),
    StructField("device_id", StringType(), True),
    StructField("created_at", StringType(), True)
])

def init_iceberg_tables(spark):
    """Tạo sẵn Namespace và Bảng Iceberg ở tầng Silver với phân vùng theo ngày"""
    print("--- Khởi tạo Namespace & Iceberg Tables ---")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS demo.silver")
    
    # Bảng transactions trong Iceberg phân vùng theo days(created_at)
    spark.sql("""
        CREATE TABLE IF NOT EXISTS demo.silver.transactions (
            transaction_id STRING,
            user_id STRING,
            from_account_id STRING,
            method_id STRING,
            amount DOUBLE,
            currency STRING,
            transaction_type STRING,
            status STRING,
            device_id STRING,
            ip_address STRING,
            latitude DOUBLE,
            longitude DOUBLE,
            merchant_code STRING,
            mcc STRING,
            created_at TIMESTAMP,
            ingest_timestamp TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (days(created_at))
    """)
    
    # Bảng login_events trong Iceberg phân vùng theo days(created_at)
    spark.sql("""
        CREATE TABLE IF NOT EXISTS demo.silver.login_events (
            event_id STRING,
            user_id STRING,
            event_status STRING,
            ip_address STRING,
            device_id STRING,
            created_at TIMESTAMP,
            ingest_timestamp TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (days(created_at))
    """)
    print("--- Khởi tạo bảng Iceberg hoàn tất ---")

def process_transactions_batch(df_batch, batch_id):
    """Xử lý mỗi micro-batch: Ép kiểu TIMESTAMP, Deduplicate và MERGE INTO bảng Iceberg transactions"""
    if df_batch.isEmpty():
        return
        
    print(f"[Transactions Batch {batch_id}] Xử lý {df_batch.count()} bản ghi...")
    
    # Parse Debezium Payload (Lấy từ $.payload.after nếu có, hoặc parse trực tiếp)
    parsed_df = df_batch.withColumn(
        "json_data", 
        coalesce(
            get_json_object(col("raw_payload"), "$.after"),
            get_json_object(col("raw_payload"), "$.payload.after"),
            col("raw_payload")
        )
    ).withColumn("data", from_json(col("json_data"), transaction_schema)) \
     .select(
        col("data.transaction_id"),
        col("data.user_id"),
        col("data.from_account_id"),
        col("data.method_id"),
        col("data.amount").cast("double").alias("amount"),
        col("data.currency"),
        col("data.transaction_type"),
        col("data.status"),
        col("data.device_id"),
        col("data.ip_address"),
        col("data.latitude").cast("double").alias("latitude"),
        col("data.longitude").cast("double").alias("longitude"),
        col("data.merchant_code"),
        col("data.mcc"),
        to_timestamp(col("data.created_at")).alias("created_at"),
        col("ingest_timestamp"),
        col("kafka_timestamp")
    )
    
    # Deduplicate: Lấy record mới nhất theo kafka_timestamp cho từng transaction_id
    window_spec = Window.partitionBy("transaction_id").orderBy(col("kafka_timestamp").desc())
    dedup_df = parsed_df.withColumn("row_num", row_number().over(window_spec)) \
                        .filter(col("row_num") == 1) \
                        .drop("row_num", "kafka_timestamp") \
                        .filter(col("transaction_id").isNotNull()) \
                        .coalesce(2)
    
    # Đăng ký Temp View để thực thi SQL MERGE INTO
    dedup_df.createOrReplaceTempView("batch_transactions")
    
    dedup_df.sparkSession.sql("""
        MERGE INTO demo.silver.transactions t
        USING batch_transactions s
        ON t.transaction_id = s.transaction_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

def process_login_batch(df_batch, batch_id):
    """Xử lý mỗi micro-batch: Ép kiểu TIMESTAMP, Deduplicate và MERGE INTO bảng Iceberg login_events"""
    if df_batch.isEmpty():
        return
        
    print(f"[Login Events Batch {batch_id}] Xử lý {df_batch.count()} bản ghi...")
    
    parsed_df = df_batch.withColumn(
        "json_data", 
        coalesce(
            get_json_object(col("raw_payload"), "$.after"),
            get_json_object(col("raw_payload"), "$.payload.after"),
            col("raw_payload")
        )
    ).withColumn("data", from_json(col("json_data"), login_schema)) \
     .select(
        col("data.event_id"),
        col("data.user_id"),
        col("data.event_status"),
        col("data.ip_address"),
        col("data.device_id"),
        to_timestamp(col("data.created_at")).alias("created_at"),
        col("ingest_timestamp"),
        col("kafka_timestamp")
    )
    
    window_spec = Window.partitionBy("event_id").orderBy(col("kafka_timestamp").desc())
    dedup_df = parsed_df.withColumn("row_num", row_number().over(window_spec)) \
                        .filter(col("row_num") == 1) \
                        .drop("row_num", "kafka_timestamp") \
                        .filter(col("event_id").isNotNull()) \
                        .coalesce(2)
    
    dedup_df.createOrReplaceTempView("batch_login_events")
    
    dedup_df.sparkSession.sql("""
        MERGE INTO demo.silver.login_events t
        USING batch_login_events s
        ON t.event_id = s.event_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

if __name__ == "__main__":
    spark = create_spark_session_local()
    
    init_iceberg_tables(spark)
    print("--- Đang khởi động luồng Bronze to Silver ---")
    
    # 1. Đọc stream từ tầng Bronze (transactions)
    df_tx_bronze = spark.readStream \
        .format("parquet") \
        .option("maxFilesPerTrigger", 20) \
        .load("s3a://lakehouse/bronze/transactions/")
        
    query_tx = df_tx_bronze.writeStream \
        .foreachBatch(process_transactions_batch) \
        .trigger(availableNow=True) \
        .option("checkpointLocation", "s3a://lakehouse/checkpoints/silver_transactions/") \
        .start()
        
    # 2. Đọc stream từ tầng Bronze (login_events)
    # df_login_bronze = spark.readStream \
    #     .format("parquet") \
    #     .option("maxFilesPerTrigger", 20) \
    #     .load("s3a://lakehouse/bronze/login_events/")
        
    # query_login = df_login_bronze.writeStream \
    #     .foreachBatch(process_login_batch) \
    #     .trigger(availableNow=True) \
    #     .option("checkpointLocation", "s3a://lakehouse/checkpoints/silver_login_events/") \
    #     .start()
        
    spark.streams.awaitAnyTermination()