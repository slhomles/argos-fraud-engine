import sys
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka import KafkaException

# Cấu hình danh sách Topics và số lượng Partition theo yêu cầu kỹ thuật
TOPICS_CONFIG = {
    "argos.public.transactions": {"partitions": 3, "desc": "Lưu lượng lớn nhất, xử lý song song trên ClickHouse & Spark"},
    "argos.public.login_events": {"partitions": 3, "desc": "Lưu lượng cao, tính toán vận tốc địa lý (Geo / Impossible travel)"},
    "argos.public.accounts": {"partitions": 1, "desc": "Giữ 1 partition để đảm bảo thứ tự biến động số dư"},
    "argos.public.payment_methods": {"partitions": 1, "desc": "Thông tin phương thức thanh toán Master Data"},
    "argos.public.users": {"partitions": 1, "desc": "Dữ liệu Master/Dimension, tần suất cập nhật thấp"},
    "argos.alerts.fraud": {"partitions": 1, "desc": "Chứa cảnh báo đầu ra gửi SMS/Notification"}
}

BOOTSTRAP_SERVER = "localhost:9092"

def create_topics():
    print("===============================================================")
    print("   ARGOS FRAUD ENGINE - KAFKA TOPICS CREATION SCRIPT           ")
    print("===============================================================\n")

    admin_client = AdminClient({'bootstrap.servers': BOOTSTRAP_SERVER})
    
    # Lấy danh sách các topic hiện có để tránh báo lỗi tạo đè
    try:
        metadata = admin_client.list_topics(timeout=10)
        existing_topics = set(metadata.topics.keys())
    except KafkaException as e:
        print(f" [ERROR] Không thể kết nối tới Kafka ({BOOTSTRAP_SERVER}): {e}")
        sys.exit(1)

    new_topics = []
    for topic_name, info in TOPICS_CONFIG.items():
        if topic_name not in existing_topics:
            new_topics.append(NewTopic(topic_name, num_partitions=info["partitions"], replication_factor=1))
        else:
            print(f" [SKIP] Topic '{topic_name}' đã tồn tại.")

    if new_topics:
        # Gọi API tạo topic
        fs = admin_client.create_topics(new_topics)

        # Chờ kết quả tạo topic
        for topic, f in fs.items():
            try:
                f.result()  # Bắt lỗi nếu thất bại
                desc = TOPICS_CONFIG[topic]["desc"]
                partitions = TOPICS_CONFIG[topic]["partitions"]
                print(f" [OK] Đã tạo Topic '{topic}' ({partitions} partitions)")
                print(f"      -> Lý do: {desc}\n")
            except Exception as e:
                print(f" [ERROR] Không thể tạo Topic '{topic}': {e}\n")

    print("\n===============================================================")
    print("   DANH SÁCH TOPICS HIỆN CÓ TRONG KAFKA CLUSTER               ")
    print("===============================================================")
    metadata = admin_client.list_topics(timeout=10)
    for t in metadata.topics.values():
        # Bỏ qua các topic nội bộ của Kafka/Debezium
        if not t.topic.startswith('__'):
            print(f" - {t.topic} ({len(t.partitions)} partitions)")

if __name__ == "__main__":
    create_topics()
