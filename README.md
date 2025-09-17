# Hệ Thống Pipeline Dữ Liệu Tiki

## 1. Giới thiệu
Hệ thống được xây dựng nhằm thu thập dữ liệu sản phẩm từ Tiki.vn, xử lý theo pipeline tự động, lưu trữ có cấu trúc trong PostgreSQL và phục vụ phân tích bằng Power BI. Toàn bộ quy trình được điều phối bởi Apache Airflow, đảm bảo tính tự động và khả năng mở rộng.

## 2. Cấu trúc thư mục dự án
```
tiki/
├── dags/
│   ├── workflow.py
│   ├── log.py
│   ├── result.py
│   ├── kafka_consumer.py
│   ├── kafka_producer.py
│   └── process_data.py
├── data/
├── processed_data/
├── logs/
├── scripts/
│   └── init_postgres.sql
├── Dockerfile
├── docker-compose.yaml
├── requirements.txt
├── .env
├── .dockerignore
└── README.md
```

## 3. Thiết lập môi trường phát triển

### 3.1. Tạo môi trường ảo Python

**Windows:**
```bash
python -m venv venv
.\venv\Scripts\Activate.ps1
```

**macOS/Linux:**
```bash
python3 -m venv venv
source venv/bin/activate
```

### 3.2. Cài đặt thư viện phụ thuộc
```bash
pip install -r requirements.txt
```

## 4. Khởi động hệ thống bằng Docker
```bash
docker-compose up --build
```

## 5. Dấu hiệu Airflow khởi động thành công
```bash
docker logs tiki-airflow-webserver-1
```
Ví dụ log:
```
[INFO] Listening at: http://0.0.0.0:8080
[INFO] Booting worker with pid: 64
...
```

## 6. Truy cập các dịch vụ
- Airflow UI: http://localhost:8085
- Kafka UI: http://localhost:8080

## 7. Triển khai DAG và chạy pipeline
- Vào Airflow UI
- Bật DAG `tiki_workflow`
- Nhấn `Trigger DAG` để chạy

## 8. Kết nối CSDL (Đã cập nhật trong code app.py)

**Thông tin kết nối:**
- Server: localhost
- Port: 1705
- Database: tiki
- Username: tiki
- Password: tiki
## 9. Chạy Dashboard
- Gõ lệnh: python app.py
- http://127.0.0.1:5001 - Link khởi chạy Dashboard

## 10. Kết luận
Hệ thống sử dụng Kafka, Airflow và PostgreSQL tạo nên pipeline ETL hiện đại, phục vụ tốt cho phân tích dữ liệu với Python.