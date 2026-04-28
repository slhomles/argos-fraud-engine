import json
import os
from pyflink.common import Types, WatermarkStrategy
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import FlinkKafkaConsumer, FlinkKafkaProducer
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream.functions import KeyedProcessFunction, RuntimeContext
from pyflink.datastream.state import ValueStateDescriptor, StateTtlConfig
from pyflink.common.time import Time

class FraudRuleEvaluator(KeyedProcessFunction):
    def __init__(self, rule_file_path):
        self.rule_file_path = rule_file_path
        self.rules = []
        self.tx_count_state = None

    def open(self, runtime_context: RuntimeContext):
        # 1. Tải danh sách rules từ file JSON (thay vì Hardcode)
        with open(self.rule_file_path, 'r', encoding='utf-8') as f:
            self.rules = json.load(f)
            
        # 2. Khởi tạo State cho Velocity Rules (Ví dụ: đếm số giao dịch)
        # Cấu hình TTL (Time-To-Live) tự động xóa state sau 1 giờ để tránh tràn RAM
        ttl_config = StateTtlConfig.new_builder(Time.minutes(60)) \
            .set_update_type(StateTtlConfig.UpdateType.OnCreateAndWrite) \
            .cleanup_in_rocksdb_compact_filter(1000) \
            .build()
            
        descriptor = ValueStateDescriptor("tx_count_1h", Types.INT())
        descriptor.enable_time_to_live(ttl_config)
        self.tx_count_state = runtime_context.get_state(descriptor)

    def process_element(self, value: str, ctx: 'KeyedProcessFunction.Context'):
        try:
            # Parse thông điệp Debezium JSON từ Kafka
            msg = json.loads(value)
            
            # Chỉ xử lý nếu là sự kiện CREATE (op == 'c') hoặc UPDATE
            if msg.get('op') not in ['c', 'u'] or not msg.get('payload'):
                return
                
            payload = msg['payload'].get('after', {})
            if not payload:
                return

            # Cập nhật State (Ví dụ cho Velocity Rule: Tăng bộ đếm giao dịch)
            current_count = self.tx_count_state.value()
            if current_count is None:
                current_count = 0
            current_count += 1
            self.tx_count_state.update(current_count)

            # Lặp qua các Rules để kiểm tra
            for rule in self.rules:
                # 1. Stateless Rule (THRESHOLD) - VD: R031 Chặn giao dịch >= 500 triệu
                if rule['type'] == 'THRESHOLD' and rule['target'] == 'transactions' and rule['field'] == 'amount':
                    tx_amount = float(payload.get('amount', 0))
                    if tx_amount >= rule['val']:
                        yield self._create_alert(payload, rule)
                
                # 2. Stateful Rule (VELOCITY) - VD: R022 >= 15 giao dịch / thiết bị / phút
                # (Ở đây ta demo theo user_id với bộ đếm đã tạo)
                elif rule['type'] == 'VELOCITY' and rule['target'] == 'transactions' and rule['field'] == 'tx_count_per_user':
                    if current_count >= rule['val']:
                        yield self._create_alert(payload, rule)
                        
        except Exception as e:
            print(f"Error processing message: {e}")

    def _create_alert(self, payload, rule):
        alert = {
            "alert_time": "current_timestamp", # Trong thực tế lấy system time
            "user_id": payload.get("user_id"),
            "alert_type": rule['id'],
            "alert_reason": rule['desc'],
            "transaction_amount": payload.get("amount")
        }
        return json.dumps(alert)

def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    
    # Ép Flink chạy song song trên 4 luồng (tương ứng với 4 slots của 2 TaskManagers)
    env.set_parallelism(4)
    
    # YÊU CẦU: Tải thư viện Kafka Connector cho Flink (JAR)
    jar_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "flink-sql-connector-kafka-3.1.0-1.18.jar")
    env.add_jars(f"file:///{jar_path}".replace("\\", "/"))

    # 1. Cấu hình Kafka Source (Đọc transactions)
    kafka_props = {'bootstrap.servers': 'localhost:9092', 'group.id': 'flink_rule_engine'}
    kafka_source = FlinkKafkaConsumer(
        topics='argos.public.transactions',
        deserialization_schema=SimpleStringSchema(),
        properties=kafka_props
    )
    kafka_source.set_start_from_latest()
    
    stream = env.add_source(kafka_source)

    # 2. Thực thi Rule Engine (Nhóm theo user_id để quản lý State song song)
    rule_file = os.path.join(os.path.dirname(__file__), 'rule_base.json')
    
    alerts_stream = stream \
        .key_by(lambda msg: json.loads(msg).get('payload', {}).get('after', {}).get('user_id', 'unknown') if msg else 'unknown') \
        .process(FraudRuleEvaluator(rule_file), output_type=Types.STRING())

    # 3. Cấu hình Kafka Sink (Đẩy cảnh báo ra topic fraud)
    kafka_sink = FlinkKafkaProducer(
        topic='argos.alerts.fraud',
        serialization_schema=SimpleStringSchema(),
        producer_config={'bootstrap.servers': 'localhost:9092'}
    )
    
    alerts_stream.add_sink(kafka_sink)

    print("Bắt đầu chạy Flink Rule Engine...")
    env.execute("Fraud Rule Engine Job")

if __name__ == '__main__':
    main()
