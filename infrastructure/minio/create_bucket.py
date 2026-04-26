import boto3
import json
from botocore.exceptions import ClientError

def setup_minio_bucket():
    # Cấu hình kết nối tới MinIO (Cổng 9002)
    s3_client = boto3.client(
        's3',
        endpoint_url='http://127.0.0.1:9002',
        aws_access_key_id='minioadmin',
        aws_secret_access_key='minioadmin',
        region_name='us-east-1'
    )
    
    bucket_name = 'lakehouse'

    # 1. Kiểm tra sự tồn tại của Bucket
    try:
        s3_client.head_bucket(Bucket=bucket_name)
        print(f"ℹ️ Bucket '{bucket_name}' đã tồn tại.")
    except ClientError as e:
        error_code = e.response.get('Error', {}).get('Code')
        http_status = e.response.get('ResponseMetadata', {}).get('HTTPStatusCode')
        
        # Bắt đúng trường hợp bucket chưa được tạo
        if error_code in ['404', 'NoSuchBucket'] or http_status == 404:
            try:
                s3_client.create_bucket(Bucket=bucket_name)
                print(f"✅ Đã tạo bucket '{bucket_name}' thành công.")
            except ClientError as ce:
                print(f"❌ Lỗi khi tạo bucket: {ce}")
                return
        else:
            print(f"❌ Lỗi khi kết nối hoặc kiểm tra bucket: {e}")
            return

    # 2. Thiết lập policy cho phép truy cập Public Read/Write
    bucket_policy = {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow",
                "Principal": "*",
                "Action": [
                    "s3:GetBucketLocation",
                    "s3:ListBucket",
                    "s3:ListBucketMultipartUploads"
                ],
                "Resource": f"arn:aws:s3:::{bucket_name}"
            },
            {
                "Effect": "Allow",
                "Principal": "*",
                "Action": [
                    "s3:GetObject",
                    "s3:ListMultipartUploadParts",
                    "s3:PutObject",
                    "s3:AbortMultipartUpload",
                    "s3:DeleteObject"
                ],
                "Resource": f"arn:aws:s3:::{bucket_name}/*"
            }
        ]
    }

    try:
        s3_client.put_bucket_policy(
            Bucket=bucket_name,
            Policy=json.dumps(bucket_policy)
        )
        print(f"✅ Đã thiết lập Policy Public (Read/Write) cho bucket '{bucket_name}'.")
    except ClientError as e:
        print(f"❌ Lỗi khi thiết lập policy: {e}")

if __name__ == "__main__":
    print("Đang cấu hình MinIO...")
    setup_minio_bucket()