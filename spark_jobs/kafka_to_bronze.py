import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import year, month, dayofmonth, current_timestamp

# 1. Bổ sung chính xác package aws-sdk để tránh lỗi S3A
os.environ['PYSPARK_SUBMIT_ARGS'] = (
    '--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,'
    'org.apache.hadoop:hadoop-aws:3.3.4,'
    'com.amazonaws:aws-java-sdk-bundle:1.12.262 '
    'pyspark-shell'
)

def create_spark_session():
    spark = SparkSession.builder \
        .appName("KafkaToBronze") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    return spark

def process_bronze_stream(spark, topic_name, output_path, checkpoint_path):
    print(f"Bắt đầu stream topic {topic_name} về {output_path}...")
    
    # Đọc stream từ Kafka
    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:29092") \
        .option("subscribe", topic_name) \
        .option("startingOffsets", "latest") \
        .load()
    
    # Giữ nguyên raw payload và lấy thêm metadata quản trị
    df_raw = df.selectExpr(
        "CAST(key AS STRING) AS kafka_key", 
        "CAST(value AS STRING) AS raw_payload", 
        "topic AS source_topic",
        "partition AS kafka_partition",
        "offset AS kafka_offset",
        "timestamp AS kafka_timestamp"
    )
    
    # Phân vùng theo thời điểm nạp vào Lakehouse
    df_bronze = df_raw.withColumn("ingest_timestamp", current_timestamp()) \
                      .withColumn("year", year("ingest_timestamp")) \
                      .withColumn("month", month("ingest_timestamp")) \
                      .withColumn("day", dayofmonth("ingest_timestamp"))

    # Ghi liên tục dạng Parquet xuống MinIO
    query = df_bronze.writeStream \
        .format("parquet") \
        .option("path", output_path) \
        .option("checkpointLocation", checkpoint_path) \
        .partitionBy("year", "month", "day") \
        .outputMode("append") \
        .start()
        
    return query

if __name__ == "__main__":
    spark = create_spark_session()
    
    transactions_query = process_bronze_stream(
        spark, 
        topic_name="argos.public.transactions", 
        output_path="s3a://lakehouse/bronze/transactions/", 
        checkpoint_path="s3a://lakehouse/checkpoints/bronze_transactions/"
    )
    
    login_events_query = process_bronze_stream(
        spark, 
        topic_name="argos.public.login_events", 
        output_path="s3a://lakehouse/bronze/login_events/", 
        checkpoint_path="s3a://lakehouse/checkpoints/bronze_login_events/"
    )
    
    spark.streams.awaitAnyTermination()