"""Shared RabbitMQ configuration, message schema, and JSON state helpers."""

from __future__ import annotations

import json
import os
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
import uuid

import pika

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", "5672"))
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "guest")
RABBITMQ_PASS = os.getenv("RABBITMQ_PASS", "guest")

EXCHANGE_NAME = "course_registration_exchange"
EXCHANGE_TYPE = "fanout"

EMAIL_QUEUE = "email_queue"
TUITION_QUEUE = "tuition_queue"
SCHEDULE_QUEUE = "schedule_queue"

DATA_DIR = Path(__file__).resolve().parent / "data"


@dataclass(frozen=True)
class RegistrationMessage:
    """Payload representing a single course registration notification."""

    notification_id: str
    student_id: str
    course_code: str
    credits: int
    created_at: str

    @classmethod
    def create(
        cls,
        student_id: str,
        course_code: str,
        credits: int,
        notification_id: str | None = None,
    ) -> "RegistrationMessage":
        return cls(
            notification_id=notification_id or str(uuid.uuid4())[:8],
            student_id=student_id.strip(),
            course_code=course_code.strip().upper(),
            credits=credits,
            created_at=datetime.now(timezone.utc).isoformat(timespec="seconds"),
        )

    def to_json(self) -> str:
        return json.dumps(asdict(self), ensure_ascii=False)

    @classmethod
    def from_bytes(cls, body: bytes) -> "RegistrationMessage":
        data = json.loads(body.decode("utf-8"))
        return cls(
            notification_id=str(data["notification_id"]),
            student_id=str(data["student_id"]),
            course_code=str(data["course_code"]),
            credits=int(data["credits"]),
            created_at=str(data.get("created_at", "")),
        )


def create_connection() -> pika.BlockingConnection:
    """Create a blocking connection to RabbitMQ using environment settings."""
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    parameters = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        credentials=credentials,
        heartbeat=60,
    )
    return pika.BlockingConnection(parameters)


def setup_exchange(channel: pika.adapters.blocking_connection.BlockingChannel) -> None:
    """Declare a durable fanout exchange so all services receive every event."""
    channel.exchange_declare(
        exchange=EXCHANGE_NAME,
        exchange_type=EXCHANGE_TYPE,
        durable=True,
    )


def setup_durable_queue(
    channel: pika.adapters.blocking_connection.BlockingChannel,
    queue_name: str,
) -> None:
    """Declare a durable queue and bind it to the registration fanout exchange."""
    setup_exchange(channel)
    channel.queue_declare(queue=queue_name, durable=True)
    channel.queue_bind(exchange=EXCHANGE_NAME, queue=queue_name)


def load_json_state(filename: str, default: Any) -> Any:
    """Load persisted JSON state from data/ directory."""
    path = DATA_DIR / filename
    if not path.exists():
        return default
    with path.open("r", encoding="utf-8") as f:
        return json.load(f)


def save_json_state(filename: str, state: Any) -> None:
    """Persist JSON state atomically to data/ directory."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    path = DATA_DIR / filename
    tmp_path = DATA_DIR / f"{filename}.tmp"
    with tmp_path.open("w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, indent=2)
    tmp_path.replace(path)
