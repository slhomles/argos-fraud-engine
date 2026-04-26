import os
import yaml
from pyspark.sql import SparkSession

def load_config(yaml_filename="registry.yaml"):
    """
    Đọc file cấu hình YAML và trả về nội dung dưới dạng dictionary.
    """
    current_dir = os.path.dirname(os.path.abspath(__file__))
    # Đi ngược lên 1 thư mục (về spark_jobs), sau đó vào thư mục config
    full_path = os.path.join(current_dir, "..", "config", yaml_filename)
    
    with open(full_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)

def create_spark_session(app_name):
    """
    Khởi tạo SparkSession tự động cấu hình từ registry.yaml
    """
    config = load_config()

    # 1. Đặt biến môi trường AWS
    aws_config = config.get('aws', {})
    if 'region' in aws_config:
        os.environ['AWS_REGION'] = aws_config['region']
    if 'default_region' in aws_config:
        os.environ['AWS_DEFAULT_REGION'] = aws_config['default_region']

    # 2. Xây dựng chuỗi packages cho thuộc tính PYSPARK_SUBMIT_ARGS
    # Việc này rất quan trọng để spark-submit local có thể tự tải thư viện.
    packages = config.get('spark_packages', [])
    if packages:
        packages_str = ",".join(packages)
        os.environ['PYSPARK_SUBMIT_ARGS'] = f"--packages {packages_str} pyspark-shell"

    # 3. Khởi tạo Spark Session builder
    builder = SparkSession.builder.appName(app_name)

    # 4. Truyền tất cả cấu hình động từ yaml vào builder
    spark_conf = config.get('spark_config', {})
    for key, value in spark_conf.items():
        builder = builder.config(key, str(value))

    # 5. Tạo session
    spark = builder.getOrCreate()
    
    # 6. Đặt mức log mặc định
    spark.sparkContext.setLogLevel("WARN")
    
    return spark
