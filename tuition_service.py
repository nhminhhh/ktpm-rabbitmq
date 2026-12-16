"""Program 3: Tuition Calculation Service Consumer (Học phí).

Consumes course registration notifications, multiplies credits by a
configurable unit price, prevents double-charging via notification_id,
and prints the updated tuition total.
"""

from __future__ import annotations

import argparse
import os
import time

from common import (
    TUITION_QUEUE,
    RegistrationMessage,
    create_connection,
    load_json_state,
    save_json_state,
    setup_durable_queue,
)

STATE_FILE = "tuition_state.json"
DEFAULT_UNIT_PRICE = int(os.getenv("TUITION_UNIT_PRICE", "500000"))


def load_state() -> dict:
    return load_json_state(STATE_FILE, {"processed_ids": [], "student_totals": {}})


def save_state(state: dict) -> None:
    save_json_state(STATE_FILE, state)


def format_vnd(amount: int) -> str:
    return f"{amount:,}".replace(",", ".") + " VNĐ"


def process_message(
    msg: RegistrationMessage,
    state: dict,
    unit_price: int,
    check_duplicate: bool = True,
) -> int:
    """Update student tuition total for one registration notification.

    Returns the student's updated total tuition amount.
    """
    processed_ids: list[str] = state["processed_ids"]
    student_totals: dict[str, int] = state["student_totals"]

    if check_duplicate and msg.notification_id in processed_ids:
        current_total = student_totals.get(msg.student_id, 0)
        print(
            f"[Học phí][BỎ QUA TRÙNG] Thông báo {msg.notification_id} đã được tính trước đó. "
            f"Tổng học phí SV {msg.student_id} giữ nguyên: {format_vnd(current_total)}"
        )
        return current_total

    course_fee = msg.credits * unit_price
    new_total = student_totals.get(msg.student_id, 0) + course_fee
    student_totals[msg.student_id] = new_total
    if msg.notification_id not in processed_ids:
        processed_ids.append(msg.notification_id)
    save_state(state)

    grand_total = sum(student_totals.values())
    print(
        f"[Học phí] SV {msg.student_id} đăng ký {msg.course_code}: "
        f"{msg.credits} TC × {format_vnd(unit_price)} = {format_vnd(course_fee)} "
        f"| Tổng tiền SV {msg.student_id}: {format_vnd(new_total)} "
        f"| Tổng toàn hệ thống: {format_vnd(grand_total)} "
        f"[mã TB: {msg.notification_id}]"
    )
    return new_total


def run_consumer(unit_price: int, delay: float, check_duplicate: bool) -> None:
    state = load_state()
    connection = create_connection()
    channel = connection.channel()
    setup_durable_queue(channel, TUITION_QUEUE)
    channel.basic_qos(prefetch_count=1)

    def on_message(ch, method, properties, body: bytes) -> None:
        try:
            msg = RegistrationMessage.from_bytes(body)
            if delay > 0:
                print(f"[Học phí] Đang tính toán thông báo {msg.notification_id} ({delay}s)...")
                time.sleep(delay)

            process_message(msg, state, unit_price=unit_price, check_duplicate=check_duplicate)
            ch.basic_ack(delivery_tag=method.delivery_tag)
        except Exception as exc:
            print(f"[Học phí][LỖI] Không thể xử lý message: {exc}")
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)

    print(f"=== DỊCH VỤ HỌC PHÍ ĐANG LẮNG NGHE ({TUITION_QUEUE}) ===")
    print(f"Đơn giá hiện tại: {format_vnd(unit_price)} / tín chỉ")
    print("Nhấn Ctrl+C để dừng.\n")
    channel.basic_consume(queue=TUITION_QUEUE, on_message_callback=on_message, auto_ack=False)

    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        print("\nĐã dừng dịch vụ Học phí.")
    finally:
        if connection.is_open:
            connection.close()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Consumer tính học phí khi sinh viên đăng ký môn.")
    parser.add_argument(
        "--price",
        type=int,
        default=DEFAULT_UNIT_PRICE,
        help=f"Đơn giá mỗi tín chỉ (VNĐ), mặc định {DEFAULT_UNIT_PRICE}.",
    )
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
    run_consumer(
        unit_price=args.price,
        delay=args.delay,
        check_duplicate=not args.allow_duplicate,
    )
