"""Program 4: Schedule Service Consumer (Thời khóa biểu).

Consumes course registration notifications, adds courses to each student's
schedule (deduplicated by notification_id), and prints the updated course list.
"""

from __future__ import annotations

import argparse
import time

from common import (
    SCHEDULE_QUEUE,
    RegistrationMessage,
    create_connection,
    load_json_state,
    save_json_state,
    setup_durable_queue,
)

STATE_FILE = "schedule_state.json"


def load_state() -> dict:
    return load_json_state(STATE_FILE, {"processed_ids": [], "schedules": {}})


def save_state(state: dict) -> None:
    save_json_state(STATE_FILE, state)


def print_student_schedule(student_id: str, courses: list[dict]) -> None:
    formatted = ", ".join(f"{c['course_code']} ({c['credits']} TC)" for c in courses)
    print(f"  -> Danh sách môn hiện tại của SV {student_id} ({len(courses)} môn): [{formatted}]")


def process_message(
    msg: RegistrationMessage,
    state: dict,
    check_duplicate: bool = True,
) -> list[dict]:
    """Add course to the student's schedule for one registration notification.

    Returns the student's updated course list.
    """
    processed_ids: list[str] = state["processed_ids"]
    schedules: dict[str, list[dict]] = state["schedules"]
    student_courses = schedules.setdefault(msg.student_id, [])

    if check_duplicate and msg.notification_id in processed_ids:
        print(
            f"[TKB][BỎ QUA TRÙNG] Thông báo {msg.notification_id} đã được thêm vào TKB trước đó."
        )
        print_student_schedule(msg.student_id, student_courses)
        return student_courses

    student_courses.append(
        {
            "course_code": msg.course_code,
            "credits": msg.credits,
            "notification_id": msg.notification_id,
        }
    )
    if msg.notification_id not in processed_ids:
        processed_ids.append(msg.notification_id)
    save_state(state)

    print(
        f"[TKB] Đã thêm môn {msg.course_code} ({msg.credits} TC) "
        f"cho SV {msg.student_id} [mã TB: {msg.notification_id}]"
    )
    print_student_schedule(msg.student_id, student_courses)
    return student_courses


def run_consumer(delay: float, check_duplicate: bool) -> None:
    state = load_state()
    connection = create_connection()
    channel = connection.channel()
    setup_durable_queue(channel, SCHEDULE_QUEUE)
    channel.basic_qos(prefetch_count=1)

    def on_message(ch, method, properties, body: bytes) -> None:
        try:
            msg = RegistrationMessage.from_bytes(body)
            if delay > 0:
                print(f"[TKB] Đang cập nhật thông báo {msg.notification_id} ({delay}s)...")
                time.sleep(delay)

            process_message(msg, state, check_duplicate=check_duplicate)
            ch.basic_ack(delivery_tag=method.delivery_tag)
        except Exception as exc:
            print(f"[TKB][LỖI] Không thể xử lý message: {exc}")
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)

    print(f"=== DỊCH VỤ THỜI KHÓA BIỂU ĐANG LẮNG NGHE ({SCHEDULE_QUEUE}) ===")
    print("Nhấn Ctrl+C để dừng.\n")
    channel.basic_consume(queue=SCHEDULE_QUEUE, on_message_callback=on_message, auto_ack=False)

    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        print("\nĐã dừng dịch vụ Thời khóa biểu.")
    finally:
        if connection.is_open:
            connection.close()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Consumer cập nhật thời khóa biểu sinh viên.")
    parser.add_argument(
        "--delay",
        type=float,
        default=0.0,
        help="Thời gian giả lập xử lý (giây) để kiểm thử manual ack.",
    )
    parser.add_argument(
        "--allow-duplicate",
        action="store_true",
        help="Tắt kiểm tra trùng notification_id.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_consumer(delay=args.delay, check_duplicate=not args.allow_duplicate)
