# Argos Fraud Engine

Argos Fraud Engine là một hệ thống phát hiện gian lận dựa trên kiến trúc **Data Lakehouse** (Apache Spark + Apache Iceberg + MinIO) kết hợp với **Streaming** (Kafka).

---

## 📂 Cấu trúc thư mục

Dự án được sắp xếp một cách module hóa và chuyên nghiệp theo chuẩn Data Engineering:

- `spark_jobs/`: Chứa toàn bộ các đoạn mã xử lý dữ liệu Spark.
  - `bronze_to_silver.py`: Job Incremental Batch xử lý dữ liệu thô từ Kafka đẩy vào bảng Iceberg (tầng Silver).
  - `silver_to_gold.py`: Job Incremental Batch tổng hợp số liệu kinh doanh từ tầng Silver sang Gold.
  - `config/`: Chứa các file cấu hình tập trung (VD: `registry.yaml`).
  - `utils/`: Chứa các hàm tiện ích dùng chung (VD: `config_loader.py`).
  - `tests/`: Chứa các file dùng để kiểm tra dữ liệu đầu ra (VD: `check_silver.py`, `check_gold.py`).
- `tools/`: Các công cụ sinh dữ liệu hoặc script tiện ích (VD: `mock_data_generator.py`).
- `docker-compose.yml`: Triển khai hạ tầng (Kafka, MinIO, Spark Cluster, Postgres, Airflow).
- `run_pipeline_test.ps1`: Script PowerShell để điều khiển và tự động hóa quá trình chạy thử nghiệm toàn bộ luồng.

---

## 🚀 Hướng dẫn chạy thử nghiệm luồng dữ liệu

Để giúp bạn dễ dàng chạy và kiểm thử từng bước, dự án cung cấp script tự động hóa `run_pipeline_test.ps1`. 

Mở **PowerShell** tại thư mục gốc của dự án và chạy các lệnh sau:

### 1. Bơm dữ liệu giả lập (Mock Data)
```powershell
.\run_pipeline_test.ps1 -Action mock_data
```
*Tác dụng:* Chạy file `tools\mock_data_generator.py` để sinh ra dữ liệu giao dịch giả và đẩy vào Kafka (Tầng Bronze).

### 2. Chạy luồng Bronze sang Silver (Làm sạch & Gộp dữ liệu)
```powershell
.\run_pipeline_test.ps1 -Action bronze_to_silver
```
*Tác dụng:* Spark sẽ đọc toàn bộ dữ liệu mới nhất trong Kafka, lọc bỏ dữ liệu trùng lặp và đẩy vào MinIO dưới định dạng Apache Iceberg (`demo.silver`). Luồng chạy theo mẻ (Incremental Batch) và tự tắt khi xong.

### 3. Kiểm tra dữ liệu tại tầng Silver
```powershell
.\run_pipeline_test.ps1 -Action check_silver
```
*Tác dụng:* Chạy file `spark_jobs/tests/check_silver.py`. Spark sẽ truy vấn vào bảng Iceberg tầng Silver và in ra giao diện Terminal để bạn xác nhận dữ liệu đã vào thành công.

### 4. Chạy luồng Silver sang Gold (Tổng hợp số liệu)
```powershell
.\run_pipeline_test.ps1 -Action silver_to_gold
```
*Tác dụng:* Spark đọc dữ liệu từ Silver, gom nhóm (Group By) tính toán tổng tiền, đếm số giao dịch và đẩy vào các bảng báo cáo `demo.gold`.

### 5. Kiểm tra dữ liệu tại tầng Gold
```powershell
.\run_pipeline_test.ps1 -Action check_gold
```
*Tác dụng:* Chạy file `spark_jobs/tests/check_gold.py` để in bảng dữ liệu tổng hợp (đã được làm giàu) ra màn hình.

### 6. Chạy tất cả tự động từ A-Z
```powershell
.\run_pipeline_test.ps1 -Action all
```
*Tác dụng:* Tự động chạy tuần tự toàn bộ 5 bước trên. Dành cho việc test nhanh toàn hệ thống.

---
**Lưu ý:** Trước khi chạy các Job, file `.ps1` sẽ tự động cài đặt các thư viện cần thiết (như `pyyaml`) vào bên trong Container Spark Master để đảm bảo cấu hình đọc từ `registry.yaml` không bị lỗi.
