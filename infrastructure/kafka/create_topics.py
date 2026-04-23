import subprocess
import sys

# Cấu hình danh sách Topics và số lượng Partition theo yêu cầu kỹ thuật
TOPICS_CONFIG = {
    "argos.public.transactions": {"partitions": 3, "desc": "Lưu lượng lớn nhất, xử lý song song trên ClickHouse & Spark"},
    "argos.public.login_events": {"partitions": 3, "desc": "Lưu lượng cao, tính toán vận tốc địa lý (Geo / Impossible travel)"},
    "argos.public.accounts": {"partitions": 1, "desc": "Giữ 1 partition để đảm bảo thứ tự biến động số dư"},
    "argos.public.payment_methods": {"partitions": 1, "desc": "Thông tin phương thức thanh toán Master Data"},
    "argos.public.users": {"partitions": 1, "desc": "Dữ liệu Master/Dimension, tần suất cập nhật thấp"},
    "argos.alerts.fraud": {"partitions": 1, "desc": "Chứa cảnh báo đầu ra gửi SMS/Notification"}
}

KAFKA_CONTAINER = "fraud_kafka"
BOOTSTRAP_SERVER = "localhost:9092"

def create_topics():
    print("===============================================================")
    print("   ARGOS FRAUD ENGINE - KAFKA TOPICS CREATION SCRIPT           ")
    print("===============================================================\n")

    for topic_name, info in TOPICS_CONFIG.items():
        partitions = info["partitions"]
        desc = info["desc"]
        
        cmd = [
            "docker", "exec", KAFKA_CONTAINER,
            "kafka-topics",
            "--bootstrap-server", BOOTSTRAP_SERVER,
            "--create",
            "--if-not-exists",
            "--topic", topic_name,
            "--partitions", str(partitions),
            "--replication-factor", "1"
        ]
        
        try:
            result = subprocess.run(cmd, capture_output=True, text=True, check=True, stdin=subprocess.DEVNULL)
            print(f" [OK] Topic '{topic_name}' ({partitions} partitions)")
            print(f"      -> Lý do: {desc}\n")
        except subprocess.CalledProcessError as e:
            print(f" [ERROR] Không thể tạo Topic '{topic_name}': {e.stderr.strip()}\n")

    print("===============================================================")
    print("   DANH SÁCH TOPICS HIỆN CÓ TRONG KAFKA CLUSTER               ")
    print("===============================================================")
    list_cmd = [
        "docker", "exec", KAFKA_CONTAINER,
        "kafka-topics", "--bootstrap-server", BOOTSTRAP_SERVER, "--list"
    ]
    subprocess.run(list_cmd, stdin=subprocess.DEVNULL)

if __name__ == "__main__":
    create_topics()
