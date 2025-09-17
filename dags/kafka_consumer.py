"""
Kafka Consumer → PostgreSQL loader for Tiki pipeline.
----------------------------------------------------
• Đọc message JSON từ topic `tiki_products`
• Ghi batch vào bảng `products` (21 cột) trên PostgreSQL
• Task dừng khi poll rỗng `max_empty_polls` lần liên tiếp (phù hợp Airflow)
"""

from confluent_kafka import Consumer, KafkaError
import psycopg2
import json
import logging
import os
from typing import List, Dict, Any

# ---------------------------------------------------------------------------
# Logging helpers
# ---------------------------------------------------------------------------

def init_log(logger_name: str, log_dir: str, log_file: str) -> logging.Logger:
    """Khởi tạo logger ghi vào thư mục log_dir/log_file."""
    os.makedirs(log_dir, exist_ok=True)

    logger = logging.getLogger(logger_name)
    logger.setLevel(logging.INFO)

    log_path = os.path.join(log_dir, log_file)
    file_handler = logging.FileHandler(log_path, encoding="utf-8")
    file_handler.setLevel(logging.INFO)

    formatter = logging.Formatter(
        "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
    )
    file_handler.setFormatter(formatter)

    # Tránh add handler nhiều lần khi file import lặp
    if not any(isinstance(h, logging.FileHandler) and h.baseFilename == file_handler.baseFilename for h in logger.handlers):
        logger.addHandler(file_handler)

    return logger


logger = init_log("kafka_consumer", "./logs", "kafka_consumer.log")

# ---------------------------------------------------------------------------
# DB helpers
# ---------------------------------------------------------------------------

def insert_batch_to_postgres(cursor, conn, batch: List[Dict[str, Any]]) -> None:
    """Insert một batch record vào bảng products.

    Cột được map 1‑1 với bảng 21 cột. Hàm idempotent nhờ ON CONFLICT.
    """
    if not batch:
        return

    sql = """
        INSERT INTO products (
            id, sku, name, price, list_price, discount, 
            discount_rate, rating_average, review_count, 
            order_count, favourite_count, thumbnail_url, 
            quantity_sold, original_price, seller_id, seller, 
            seller_product_id, brand_name, category_l1_name, 
            category_l2_name, category_l3_name
        ) VALUES (
            %(id)s, %(sku)s, %(name)s, %(price)s, %(list_price)s, %(discount)s,
            %(discount_rate)s, %(rating_average)s, %(review_count)s,
            %(order_count)s, %(favourite_count)s, %(thumbnail_url)s,
            %(quantity_sold)s, %(original_price)s, %(seller_id)s, %(seller)s,
            %(seller_product_id)s, %(brand_name)s, %(category_l1_name)s,
            %(category_l2_name)s, %(category_l3_name)s
        )
        ON CONFLICT (id) DO NOTHING;
    """
    try:
        cursor.executemany(sql, batch)
        conn.commit()
        logger.info("Đã chèn thành công %s bản ghi vào PostgreSQL.", len(batch))
    except Exception as e:
        conn.rollback()
        logger.exception("Lỗi chèn dữ liệu PostgreSQL: %s", e)
        raise

# ---------------------------------------------------------------------------
# Main consumer logic
# ---------------------------------------------------------------------------

def consume_from_kafka(batch_size: int = 100, max_empty_polls: int = 5) -> None:
    """Consume messages từ Kafka và lưu PostgreSQL.

    Task sẽ tự kết thúc nếu liên tiếp `max_empty_polls` lần không có message.
    """

    consumer_conf = {
        "bootstrap.servers": "kafka:9092",
        "group.id": "tiki_consumer_group",
        "auto.offset.reset": "earliest",
    }
    consumer = Consumer(consumer_conf)
    consumer.subscribe(["tiki_products"])

    try:
        conn = psycopg2.connect(
            host="my_postgres",
            database="tiki",
            user="tiki",
            password="tiki",
        )
        cursor = conn.cursor()
        logger.info("Kết nối PostgreSQL thành công.")

        batch: List[Dict[str, Any]] = []
        empty_poll = 0

        while empty_poll < max_empty_polls:
            msg = consumer.poll(1.0)
            if msg is None:
                empty_poll += 1
                logger.info("No message polled (empty %s/%s)", empty_poll, max_empty_polls)
                continue

            if msg.error():
                # _PARTITION_EOF chỉ báo hết partition, không phải lỗi
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    logger.info(
                        "End of partition: %s [%s] offset %s",
                        msg.topic(),
                        msg.partition(),
                        msg.offset(),
                    )
                else:
                    logger.error("Kafka error: %s", msg.error())
                # Tiếp tục vòng lặp, không tăng empty_poll để chờ retry
                continue

            # Có message hợp lệ → reset empty_poll
            empty_poll = 0

            try:
                record = json.loads(msg.value().decode("utf-8"))
                batch.append(record)
                logger.debug("Nhận record: %s", record.get("id"))

                if len(batch) >= batch_size:
                    insert_batch_to_postgres(cursor, conn, batch)
                    batch.clear()
            except json.JSONDecodeError as e:
                logger.error("JSON malformed: %s | Error: %s", msg.value(), e)
            except Exception as e:
                logger.exception("Lỗi xử lý message Kafka: %s", e)

        # Sau khi thoát vòng while (không còn dữ liệu)
        if batch:
            insert_batch_to_postgres(cursor, conn, batch)
        logger.info("Không còn dữ liệu mới, task kết thúc thành công.")

    except Exception as e:
        logger.exception("Lỗi chính trong consumer: %s", e)
        raise
    finally:
        # Đóng resource
        try:
            consumer.close()
            logger.info("Đã đóng Kafka consumer.")
        finally:
            if "cursor" in locals():
                cursor.close()
            if "conn" in locals():
                conn.close()
            logger.info("Đã đóng kết nối PostgreSQL.")


# ---------------------------------------------------------------------------
# Entry point (stand‑alone test)
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    consume_from_kafka()
