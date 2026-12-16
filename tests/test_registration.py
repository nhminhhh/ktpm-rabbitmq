"""Unit tests for the course registration RabbitMQ services."""

from __future__ import annotations

from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import common
import email_service
import register_producer
import schedule_service
import tuition_service


class CourseRegistrationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.data_patch = patch.object(common, "DATA_DIR", Path(self.tmp_dir.name))
        self.data_patch.start()

    def tearDown(self) -> None:
        self.data_patch.stop()
        self.tmp_dir.cleanup()

    def test_message_roundtrip_json(self) -> None:
        msg = common.RegistrationMessage.create(
            student_id=" sv001 ",
            course_code=" int3306 ",
            credits=3,
            notification_id="tb-001",
        )
        restored = common.RegistrationMessage.from_bytes(msg.to_json().encode("utf-8"))
        self.assertEqual(restored.notification_id, "tb-001")
        self.assertEqual(restored.student_id, "sv001")
        self.assertEqual(restored.course_code, "INT3306")
        self.assertEqual(restored.credits, 3)

    def test_email_service_deduplicates_by_notification_id(self) -> None:
        processed: list[str] = []
        msg = common.RegistrationMessage.create("SV001", "INT3306", 3, notification_id="tb-1")

        self.assertTrue(email_service.process_message(msg, processed, check_duplicate=True))
        self.assertFalse(email_service.process_message(msg, processed, check_duplicate=True))
        self.assertTrue(email_service.process_message(msg, processed, check_duplicate=False))

    def test_tuition_service_accumulates_and_deduplicates(self) -> None:
        state = {"processed_ids": [], "student_totals": {}}
        m1 = common.RegistrationMessage.create("SV001", "INT3306", 3, notification_id="tb-1")
        m2 = common.RegistrationMessage.create("SV001", "INT3307", 2, notification_id="tb-2")

        total1 = tuition_service.process_message(m1, state, unit_price=500000, check_duplicate=True)
        self.assertEqual(total1, 1_500_000)

        # Duplicate resend must not double-charge
        total_dup = tuition_service.process_message(m1, state, unit_price=500000, check_duplicate=True)
        self.assertEqual(total_dup, 1_500_000)

        total2 = tuition_service.process_message(m2, state, unit_price=500000, check_duplicate=True)
        self.assertEqual(total2, 2_500_000)

    def test_schedule_service_adds_courses_and_deduplicates(self) -> None:
        state = {"processed_ids": [], "schedules": {}}
        m1 = common.RegistrationMessage.create("SV001", "INT3306", 3, notification_id="tb-1")
        m2 = common.RegistrationMessage.create("SV001", "INT3307", 4, notification_id="tb-2")

        courses = schedule_service.process_message(m1, state, check_duplicate=True)
        self.assertEqual([c["course_code"] for c in courses], ["INT3306"])

        # Duplicate resend must not add the same registration twice
        courses_dup = schedule_service.process_message(m1, state, check_duplicate=True)
        self.assertEqual(len(courses_dup), 1)

        courses_after = schedule_service.process_message(m2, state, check_duplicate=True)
        self.assertEqual([c["course_code"] for c in courses_after], ["INT3306", "INT3307"])

    def test_producer_history_save_and_lookup(self) -> None:
        msg = common.RegistrationMessage.create("SV002", "MAT1001", 4, notification_id="tb-99")
        register_producer.save_to_history(msg)
        register_producer.save_to_history(msg)

        history = register_producer.load_history()
        self.assertEqual(len(history), 1)
        found = register_producer.find_by_id("tb-99")
        self.assertIsNotNone(found)
        assert found is not None
        self.assertEqual(found.student_id, "SV002")
        self.assertEqual(found.course_code, "MAT1001")


if __name__ == "__main__":
    unittest.main()
