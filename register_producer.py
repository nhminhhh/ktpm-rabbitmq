"""Program 1: Course Registration Producer (Đăng ký môn học).

Sends course registration notifications to RabbitMQ (fanout exchange)
with persistent delivery mode, and supports resending old notifications
using the same notification_id.
"""

from __future__ import annotations

import argparse
from dataclasses import asdict
import sys

import pika

from common import (
    EXCHANGE_NAME,
    RegistrationMessage,
    create_connection,
    load_json_state,
    setup_exchange,
    save_json_state,
)

HISTORY_FILE = "sent_history.json"


def load_history() -> list[dict]:
    return load_json_state(HISTORY_FILE, [])


def save_to_history(msg: RegistrationMessage) -> None:
    history = load_history()
    if not any(item["notification_id"] == msg.notification_id for item in history):
        history.append(asdict(msg))
        save_json_state(HISTORY_FILE, history)


def publish_notification(msg: RegistrationMessage, is_resend: bool = False) -> None:
    """Publish a persistent JSON notification to the fanout exchange."""
    connection = create_connection()
    try:
        channel = connection.channel()
        setup_exchange(channel)

        properties = pika.BasicProperties(
            delivery_mode=pika.DeliveryMode.Persistent,
            content_type="application/json",
            message_id=msg.notification_id,
        )
        channel.basic_publish(
            exchange=EXCHANGE_NAME,
            routing_key="",
            body=msg.to_json().encode("utf-8"),
            properties=properties,
        )
    finally:
        connection.close()

    if not is_resend:
        save_to_history(msg)

    tag = "GỬI LẠI" if is_resend else "GỬI MỚI"
    print(
        f"[{tag}] Đã gửi thông báo {msg.notification_id} | "
        f"SV: {msg.student_id} | Môn: {msg.course_code} | Tín chỉ: {msg.credits}"
    )


def print_history(history: list[dict]) -> None:
    if not history:
        print("Chưa có thông báo nào trong lịch sử.")
        return
    print("\n--- Lịch sử thông báo đã gửi ---")
    for idx, item in enumerate(history, start=1):
        print(
            f"{idx}. [{item['notification_id']}] SV: {item['student_id']} | "
            f"Môn: {item['course_code']} | TC: {item['credits']} | Lúc: {item.get('created_at', '')}"
        )
    print("---------------------------------\n")


def find_by_id(notification_id: str) -> RegistrationMessage | None:
    for item in load_history():
        if item["notification_id"] == notification_id:
            return RegistrationMessage(
                notification_id=item["notification_id"],
                student_id=item["student_id"],
                course_code=item["course_code"],
                credits=int(item["credits"]),
                created_at=item.get("created_at", ""),
            )
    return None


def interactive_loop() -> None:
    print("=== CHƯƠNG TRÌNH ĐĂNG KÝ MÔN HỌC (PRODUCER) ===")
    while True:
        print("\nChọn chức năng:")
        print("  1. Gửi thông báo đăng ký môn mới")
        print("  2. Xem lịch sử thông báo đã gửi")
        print("  3. Gửi lại thông báo cũ")
        print("  0. Thoát")
        choice = input("Nhập lựa chọn (0-3): ").strip()

        if choice == "1":
            student_id = input("Mã sinh viên (vd: SV001): ").strip()
            course_code = input("Mã môn học (vd: INT3306): ").strip()
            credits_raw = input("Số tín chỉ (vd: 3): ").strip()
            custom_id = input("Mã thông báo (Enter để tự tạo): ").strip() or None

            if not student_id or not course_code:
                print("Lỗi: Mã sinh viên và mã môn không được để trống.")
                continue
            try:
                credits = int(credits_raw)
                if credits <= 0:
                    raise ValueError
            except ValueError:
                print("Lỗi: Số tín chỉ phải là số nguyên dương.")
                continue

            msg = RegistrationMessage.create(
                student_id=student_id,
                course_code=course_code,
                credits=credits,
                notification_id=custom_id,
            )
            publish_notification(msg, is_resend=False)

        elif choice == "2":
            print_history(load_history())

        elif choice == "3":
            history = load_history()
            print_history(history)
            if not history:
                continue
            target = input("Nhập số thứ tự hoặc mã thông báo cần gửi lại: ").strip()
            selected: RegistrationMessage | None = None
            if target.isdigit():
                idx = int(target) - 1
                if 0 <= idx < len(history):
                    item = history[idx]
                    selected = RegistrationMessage(
                        notification_id=item["notification_id"],
                        student_id=item["student_id"],
                        course_code=item["course_code"],
                        credits=int(item["credits"]),
                        created_at=item.get("created_at", ""),
                    )
            else:
                selected = find_by_id(target)

            if selected is None:
                print("Không tìm thấy thông báo phù hợp.")
                continue
            publish_notification(selected, is_resend=True)

        elif choice == "0":
            print("Đã thoát.")
            break
        else:
            print("Lựa chọn không hợp lệ.")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Gửi thông báo đăng ký môn học lên RabbitMQ.")
    parser.add_argument("--student", help="Mã sinh viên (vd: SV001)")
    parser.add_argument("--course", help="Mã môn học (vd: INT3306)")
    parser.add_argument("--credits", type=int, help="Số tín chỉ")
    parser.add_argument("--id", dest="notification_id", help="Mã thông báo tùy chọn")
    parser.add_argument("--resend", help="Gửi lại thông báo cũ theo mã thông báo")
    parser.add_argument("--list", action="store_true", help="In lịch sử thông báo đã gửi")
    return parser.parse_args()


def main() -> int:
    args = parse_args()

    if args.list:
        print_history(load_history())
        return 0

    if args.resend:
        msg = find_by_id(args.resend)
        if msg is None:
            print(f"Không tìm thấy thông báo có mã: {args.resend}", file=sys.stderr)
            return 1
        publish_notification(msg, is_resend=True)
        return 0

    if args.student or args.course or args.credits is not None:
        if not (args.student and args.course and args.credits and args.credits > 0):
            print(
                "Khi gửi trực tiếp qua CLI cần đủ --student, --course và --credits > 0.",
                file=sys.stderr,
            )
            return 1
        msg = RegistrationMessage.create(
            student_id=args.student,
            course_code=args.course,
            credits=args.credits,
            notification_id=args.notification_id,
        )
        publish_notification(msg, is_resend=False)
        return 0

    interactive_loop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
