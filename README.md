# Facebook Page Management - Event-Driven Architecture

Hệ thống quản lý phản hồi Facebook Page phân tán sử dụng Apache Kafka làm Message Broker và tích hợp AI phân tích cảm xúc tự động.

## Các chức năng chính (Lab 3)
1. **Phân tích & Tự động phản hồi (Automation Rules):** Phân loại cảm xúc comment (Tích cực/Tiêu cực/Hỏi giá/Spam) và tự động đưa ra quyết định xử lý (Ẩn, phản hồi xin lỗi/cảm ơn/inbox).
2. **Idempotency (Chống xử lý trùng lặp):** Đảm bảo mỗi event bình luận từ Facebook chỉ được xử lý đúng 1 lần duy nhất.
3. **Retry + Exponential Backoff:** Tự động gửi lại tin nhắn lỗi với độ trễ tăng dần theo cấp số nhân (1s, 2s, 4s) cho cả cuộc gọi AI API và gửi phản hồi Facebook.
4. **Circuit Breaker (Ngắt mạch):** Tự động ngắt kết nối gọi AI khi phát hiện API bị lỗi liên tiếp (ngưỡng 5 lỗi), chờ 30 giây để tự động khôi phục.
5. **Dead Letter Queue (DLQ):** Chuyển tiếp các tin nhắn lỗi vĩnh viễn (như lỗi OAuth/Token) hoặc lỗi quá số lần retry sang topic `dead_letter` để quản lý.

---

## Kiến trúc hệ thống
* **Zookeeper / Kafka Broker:** Trung chuyển tin nhắn giữa các dịch vụ.
* **Core Service (Port 3002):** Tiêu thụ comment thô từ `raw_events`, gọi AI phân tích cảm xúc và đưa ra phản hồi tự động vào `reply_commands`.
* **Retry Service (Port 3003):** Lắng nghe lỗi gửi tin nhắn từ `send_failed` để thực hiện thử lại hoặc đẩy vào DLQ.
* **Kafka UI (Port 8888):** Giao diện Web trực quan để quản lý các topic và tin nhắn.

---

## Hướng dẫn cài đặt & Chạy ứng dụng

### 1. Khởi chạy hạ tầng Kafka & Kafka UI
Đảm bảo bạn đã bật Docker Desktop. Tại thư mục gốc của dự án, chạy lệnh:
```bash
docker compose up -d
```
*Giao diện Kafka UI có thể truy cập tại địa chỉ: `http://localhost:8888`*

### 2. Cấu hình biến môi trường
Mỗi service (`services/core-service` và `services/retry-service`) có một file `.env` mẫu. Bạn có thể thay đổi `KAFKA_BROKER` và `ANTHROPIC_API_KEY` trong đó nếu cần (Nếu không có key Claude thật, hệ thống sẽ tự động chạy chế độ Mock AI để demo).

### 3. Khởi động các dịch vụ
Mở 2 terminal song song và di chuyển vào từng thư mục service để chạy:

* **Chạy Core Service:**
  ```bash
  cd services/core-service
  npm start
  ```

* **Chạy Retry Service:**
  ```bash
  cd services/retry-service
  npm start
  ```

---

## Hướng dẫn Kiểm thử (Demo)

Hệ thống đã viết sẵn một script kiểm thử tương tác (Menu bấm số) giúp gửi tin nhắn thử nghiệm vào Kafka một cách trực quan và nhanh chóng mà không cần gõ lệnh JSON dài dòng.

Mở một terminal mới (tab thứ 3) và chạy script:
```bash
cd services/core-service
node test-producer.js
```
Nhập các số tương ứng từ `1` đến `6` để test các kịch bản:
* **Bấm 1, 2, 3, 4:** Test phân tích cảm xúc AI & áp dụng bộ luật tự động phản hồi (hỏi giá, cảm ơn, xin lỗi, ẩn spam).
* **Bấm 5:** Test tính năng chống trùng lặp tin nhắn (Idempotency) bằng cách bắn liên tục 2 tin nhắn trùng ID.
* **Bấm 6:** Test Retry + Backoff & đẩy tin nhắn lỗi vào DLQ (`dead_letter`) sau khi thử lại thất bại 3 lần.
