import os
import sys
from pyspark.sql.functions import col, row_number, to_date, hour, dayofweek, count, sum, when
from pyspark.sql.window import Window

# Cấu hình đường dẫn để import được utils
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from utils.config_loader import create_spark_session

def create_spark_session_local():
    return create_spark_session("SilverToGoldIceberg")

def init_gold_tables(spark):
    print("--- Khởi tạo Namespace & Iceberg Tables (Gold Layer) ---")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS demo.gold")
    
    # Bảng fact_transactions
    spark.sql("""
        CREATE TABLE IF NOT EXISTS demo.gold.fact_transactions (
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
            hour_of_day INT,
            day_of_week INT,
            is_weekend BOOLEAN
        )
        USING iceberg
        PARTITIONED BY (days(created_at))
    """)
    
    # Bảng dim_users (Trích xuất tạm thời từ login_events)
    spark.sql("""
        CREATE TABLE IF NOT EXISTS demo.gold.dim_users (
            user_id STRING,
            last_active_ip STRING,
            last_device_id STRING,
            last_login_status STRING,
            last_active_time TIMESTAMP
        )
        USING iceberg
    """)

    # Bảng agg_daily_fraud_metrics
    spark.sql("""
        CREATE TABLE IF NOT EXISTS demo.gold.agg_daily_fraud_metrics (
            metric_date DATE,
            user_id STRING,
            total_transactions INT,
            total_amount DOUBLE,
            failed_transactions INT,
            total_logins INT,
            failed_logins INT
        )
        USING iceberg
        PARTITIONED BY (metric_date)
    """)
    print("--- Khởi tạo bảng Gold hoàn tất ---")

def process_fact_transactions(df_batch, batch_id):
    if df_batch.isEmpty():
        return
        
    print(f"[Gold fact_transactions] Xử lý batch {batch_id} - {df_batch.count()} records")
    
    # Thêm các chiều thời gian
    enriched_df = df_batch.withColumn("created_at", col("created_at").cast("timestamp")).withColumn("hour_of_day", hour(col("created_at"))) \
                          .withColumn("day_of_week", dayofweek(col("created_at"))) \
                          .withColumn("is_weekend", col("day_of_week").isin([1, 7])) \
                          .drop("ingest_timestamp")
    
    enriched_df.createOrReplaceTempView("batch_fact_tx")
    
    enriched_df.sparkSession.sql("""
        MERGE INTO demo.gold.fact_transactions t
        USING batch_fact_tx s
        ON t.transaction_id = s.transaction_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

def process_dim_users_from_login(df_batch, batch_id):
    if df_batch.isEmpty():
        return
        
    print(f"[Gold dim_users] Cập nhật từ login events - batch {batch_id}")
    
    # Lấy event mới nhất của mỗi user trong batch
    window_spec = Window.partitionBy("user_id").orderBy(col("created_at").desc())
    latest_logins = df_batch.withColumn("row_num", row_number().over(window_spec)) \
                            .filter(col("row_num") == 1) \
                            .select(
                                col("user_id"),
                                col("ip_address").alias("last_active_ip"),
                                col("device_id").alias("last_device_id"),
                                col("event_status").alias("last_login_status"),
                                col("created_at").alias("last_active_time")
                            )
                            
    latest_logins.createOrReplaceTempView("batch_dim_users")
    
    # Upsert vào dim_users: chỉ update nếu last_active_time mới hơn
    latest_logins.sparkSession.sql("""
        MERGE INTO demo.gold.dim_users t
        USING batch_dim_users s
        ON t.user_id = s.user_id
        WHEN MATCHED AND s.last_active_time > t.last_active_time THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

def process_agg_metrics_tx(df_batch, batch_id):
    if df_batch.isEmpty():
        return
        
    # Tính aggregate cho transactions trong batch theo user và ngày
    agg_df = df_batch.withColumn("metric_date", to_date(col("created_at"))) \
                     .groupBy("metric_date", "user_id") \
                     .agg(
                         count("*").cast("int").alias("batch_total_tx"),
                         sum("amount").cast("double").alias("batch_sum_amount"),
                         sum(when(col("status") == 'FAILED', 1).otherwise(0)).cast("int").alias("batch_failed_tx")
                     )
                     
    agg_df.createOrReplaceTempView("batch_agg_tx")
    
    agg_df.sparkSession.sql("""
        MERGE INTO demo.gold.agg_daily_fraud_metrics t
        USING batch_agg_tx s
        ON t.metric_date = s.metric_date AND t.user_id = s.user_id
        WHEN MATCHED THEN UPDATE SET 
            total_transactions = coalesce(t.total_transactions, 0) + s.batch_total_tx,
            total_amount = coalesce(t.total_amount, 0.0) + coalesce(s.batch_sum_amount, 0.0),
            failed_transactions = coalesce(t.failed_transactions, 0) + s.batch_failed_tx
        WHEN NOT MATCHED THEN INSERT (metric_date, user_id, total_transactions, total_amount, failed_transactions, total_logins, failed_logins)
        VALUES (s.metric_date, s.user_id, s.batch_total_tx, coalesce(s.batch_sum_amount, 0.0), s.batch_failed_tx, 0, 0)
    """)

def process_agg_metrics_login(df_batch, batch_id):
    if df_batch.isEmpty():
        return
        
    # Tính aggregate cho login events trong batch theo user và ngày
    agg_df = df_batch.withColumn("metric_date", to_date(col("created_at"))) \
                     .groupBy("metric_date", "user_id") \
                     .agg(
                         count("*").cast("int").alias("batch_total_login"),
                         sum(when(col("event_status") == 'FAILED', 1).otherwise(0)).cast("int").alias("batch_failed_login")
                     )
                     
    agg_df.createOrReplaceTempView("batch_agg_login")
    
    agg_df.sparkSession.sql("""
        MERGE INTO demo.gold.agg_daily_fraud_metrics t
        USING batch_agg_login s
        ON t.metric_date = s.metric_date AND t.user_id = s.user_id
        WHEN MATCHED THEN UPDATE SET 
            total_logins = coalesce(t.total_logins, 0) + s.batch_total_login,
            failed_logins = coalesce(t.failed_logins, 0) + s.batch_failed_login
        WHEN NOT MATCHED THEN INSERT (metric_date, user_id, total_transactions, total_amount, failed_transactions, total_logins, failed_logins)
        VALUES (s.metric_date, s.user_id, 0, 0.0, 0, s.batch_total_login, s.batch_failed_login)
    """)

if __name__ == "__main__":
    spark = create_spark_session_local()
    init_gold_tables(spark)
    
    print("--- Đang khởi động luồng Silver to Gold ---")
    
    # 1. Đọc stream từ Silver Transactions
    df_tx_silver = spark.readStream \
        .format("iceberg") \
        .option("starting-version", "oldest") \
        .option("streaming-skip-overwrite-snapshots", "true") \
        .option("streaming-skip-delete-snapshots", "true") \
        .load("demo.silver.transactions")
        
    # Ghi vào fact_transactions và cập nhật agg metrics
    def route_tx_batch(df, batch_id):
        df.cache()
        process_fact_transactions(df, batch_id)
        process_agg_metrics_tx(df, batch_id)
        df.unpersist()

    query_tx = df_tx_silver.writeStream \
        .foreachBatch(route_tx_batch) \
        .trigger(availableNow=True) \
        .option("checkpointLocation", "s3a://lakehouse/checkpoints/gold_fact_transactions/") \
        .start()
        
    # 2. Đọc stream từ Silver Login Events
    try:
        df_login_silver = spark.readStream \
            .format("iceberg") \
            .option("starting-version", "oldest") \
            .option("streaming-skip-overwrite-snapshots", "true") \
            .option("streaming-skip-delete-snapshots", "true") \
            .load("demo.silver.login_events")
            
        def route_login_batch(df, batch_id):
            df.cache()
            process_dim_users_from_login(df, batch_id)
            process_agg_metrics_login(df, batch_id)
            df.unpersist()

        query_login = df_login_silver.writeStream \
            .foreachBatch(route_login_batch) \
            .trigger(availableNow=True) \
            .option("checkpointLocation", "s3a://lakehouse/checkpoints/gold_dim_users/") \
            .start()
    except Exception as e:
        print(f"Warning: Không thể đọc stream login_events (có thể chưa có table). Lỗi: {e}")
        
    spark.streams.awaitAnyTermination()
