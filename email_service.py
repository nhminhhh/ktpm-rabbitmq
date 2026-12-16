"""Program 2: Email Service Consumer.

Consumes course registration notifications from a durable queue using
manual acknowledgment and deduplication by notification_id.
"""

from __future__ import annotations

import argparse
import time

from common import (
    EMAIL_QUEUE,
    RegistrationMessage,
    create_connection,
    load_json_state,
    save_json_state,
    setup_durable_queue,
)

STATE_FILE = "email_state.json"


def load_processed_ids() -> list[str]:
    state = load_json_state(STATE_FILE, {"processed_ids": []})
    return list(state.get("processed_ids", []))


def mark_processed(notification_id: str, processed_ids: list[str]) -> None:
    if notification_id not in processed_ids:
        processed_ids.append(notification_id)
        save_json_state(STATE_FILE, {"processed_ids": processed_ids})


def process_message(
    msg: RegistrationMessage,
    processed_ids: list[str],
    check_duplicate: bool = True,
) -> bool:
    """Process one registration message for email notification.

    Returns True if an email was sent, False if skipped as duplicate.
    """
    if check_duplicate and msg.notification_id in processed_ids:
        print(
            f"[Email][BỎ QUA TRÙNG] Thông báo {msg.notification_id} "
            f"cho SV {msg.student_id} đã được xử lý trước đó."
        )
        return False

    print(
        f"Đã gửi email cho SV {msg.student_id} "
        f"(môn {msg.course_code}, {msg.credits} tín chỉ) "
        f"[mã TB: {msg.notification_id}]"
    )
    mark_processed(msg.notification_id, processed_ids)
    return True


def run_consumer(delay: float, check_duplicate: bool) -> None:
    processed_ids = load_processed_ids()
    connection = create_connection()
    channel = connection.channel()
    setup_durable_queue(channel, EMAIL_QUEUE)
    channel.basic_qos(prefetch_count=1)

    def on_message(ch, method, properties, body: bytes) -> None:
        try:
            msg = RegistrationMessage.from_bytes(body)
            if delay > 0:
                print(f"[Email] Đang xử lý thông báo {msg.notification_id} ({delay}s)...")
                time.sleep(delay)

            process_message(msg, processed_ids, check_duplicate=check_duplicate)
            ch.basic_ack(delivery_tag=method.delivery_tag)
        except Exception as exc:
            print(f"[Email][LỖI] Không thể xử lý message: {exc}")
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)

    print(f"=== DỊCH VỤ EMAIL ĐANG LẮNG NGHE ({EMAIL_QUEUE}) ===")
    print("Nhấn Ctrl+C để dừng.\n")
    channel.basic_consume(queue=EMAIL_QUEUE, on_message_callback=on_message, auto_ack=False)

    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        print("\nĐã dừng dịch vụ Email.")
    finally:
        if connection.is_open:
            connection.close()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Consumer gửi email thông báo đăng ký môn.")
    parser.add_argument(
        "--delay",
        type=float,
        default=0.0,
        help="Thời gian giả lập xử lý (giây) để dễ kiểm thử manual ack khi tắt giữa chừng.",
    )
    parser.add_argument(
        "--allow-duplicate",
        action="store_true",
        help="Tắt kiểm tra trùng notification_id (dùng để demo khi gửi lại thông báo cũ).",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_consumer(delay=args.delay, check_duplicate=not args.allow_duplicate)
