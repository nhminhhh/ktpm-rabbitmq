# Bài tập: Thông báo đăng ký môn học với RabbitMQ

Hệ thống gồm **4 chương trình Python** sử dụng thư viện `pika` kết nối qua **RabbitMQ** theo mô hình Publish/Subscribe (`fanout` exchange):

1. `register_producer.py` (**Đăng ký**): Gửi thông báo đăng ký môn học lên exchange `course_registration_exchange` và hỗ trợ **gửi lại thông báo cũ** với cùng `notification_id`.
2. `email_service.py` (**Email**): Nhận thông báo từ `email_queue`, in xác nhận đã gửi email cho sinh viên.
3. `tuition_service.py` (**Học phí**): Nhận thông báo từ `tuition_queue`, tính `số tín chỉ × đơn giá` và in tổng tiền tích lũy của sinh viên.
4. `schedule_service.py` (**Thời khóa biểu**): Nhận thông báo từ `schedule_queue`, thêm môn và in danh sách môn hiện tại của sinh viên.

---

## Cấu trúc thông báo (JSON)

Mỗi thông báo gồm đủ 4 trường theo đề bài (kèm `created_at`):

```json
{
  "notification_id": "a1b2c3d4",
  "student_id": "SV001",
  "course_code": "INT3306",
  "credits": 3,
  "created_at": "2026-12-15T16:00:00+00:00"
}
```

## Thiết kế RabbitMQ

- **Fanout Exchange (`course_registration_exchange`, `durable=True`)**: Phát tán mỗi sự kiện đăng ký môn đến cả 3 queue riêng biệt (`email_queue`, `tuition_queue`, `schedule_queue`).
- **Queue Durable (`durable=True`)**: Queue vẫn tồn tại sau khi RabbitMQ restart.
- **Message Persistent (`delivery_mode=2`)**: Message được ghi xuống đĩa của RabbitMQ để không bị mất khi broker restart.
- **Manual Ack (`auto_ack=False`, `prefetch_count=1`)**: Consumer chỉ xác nhận (`basic_ack`) sau khi xử lý xong; nếu consumer tắt giữa chừng trước khi ack, RabbitMQ tự động đưa message về hàng đợi để xử lý lại.
- **Chống xử lý trùng (Idempotency)**: Các consumer lưu danh sách `notification_id` đã xử lý vào thư mục `data/`. Khi producer gửi lại thông báo cũ (hoặc message bị requeue sau khi đã xử lý), consumer nhận biết được mã trùng để tránh gửi email lặp / cộng trùng học phí / thêm trùng môn. Có thể truyền cờ `--allow-duplicate` để thử nghiệm kịch bản không chống trùng.

---

## Hướng dẫn cài đặt & chạy

### 1. Khởi động RabbitMQ bằng Docker

```bash
docker compose up -d
```

Giao diện quản lý RabbitMQ Management: http://localhost:15672 (user/pass: `guest` / `guest`).

### 2. Cài đặt môi trường Python

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 3. Chạy 4 chương trình ở 4 terminal khác nhau

Terminal 1 - **Email**:
```bash
python3 email_service.py
```

Terminal 2 - **Học phí** (đơn giá mặc định `500000` VNĐ/tín chỉ, có thể đổi bằng `--price`):
```bash
python3 tuition_service.py --price 550000
```

Terminal 3 - **Thời khóa biểu**:
```bash
python3 schedule_service.py
```

Terminal 4 - **Đăng ký** (chế độ menu tương tác):
```bash
python3 register_producer.py
```

Hoặc gửi nhanh bằng tham số dòng lệnh:
```bash
# Gửi thông báo mới
python3 register_producer.py --student SV001 --course INT3306 --credits 3

# Xem lịch sử đã gửi
python3 register_producer.py --list

# Gửi lại một thông báo cũ theo mã
python3 register_producer.py --resend <notification_id>
```

---

## Gợi ý các kịch bản kiểm thử để trả lời câu hỏi trên lớp

1. **Tắt một consumer (vd `tuition_service.py`), gửi đăng ký môn, rồi bật lại**: Nhờ queue durable và binding sẵn có, message vẫn nằm chờ trong `tuition_queue` và được xử lý ngay khi bật lại.
2. **Restart RabbitMQ khi đang có message chưa đọc**: Nhờ `queue durable=True` và `message persistent (delivery_mode=2)`, message không bị mất sau khi RabbitMQ khởi động lại.
3. **Tắt consumer giữa chừng khi đang xử lý (`--delay 5`)**: Nhờ `auto_ack=False` (manual ack), RabbitMQ không xóa message khi chưa nhận được `basic_ack`, nên message được giao lại cho consumer khi chạy lại.
4. **Dùng chức năng "Gửi lại thông báo cũ" trên `register_producer.py`**: Kiểm tra xem các consumer phản ứng thế nào khi nhận lại cùng một `notification_id` (mặc định bỏ qua trùng; chạy với `--allow-duplicate` nếu muốn quan sát tác động khi không kiểm tra trùng).
