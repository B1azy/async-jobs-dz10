"""PostgreSQL integration test for duplicate result event delivery."""

import os
import unittest
import uuid
from datetime import datetime, timezone

from app import db


@unittest.skipUnless(os.getenv("RUN_DB_TESTS") == "1", "set RUN_DB_TESTS=1 to run PostgreSQL tests")
class ServiceAIdempotencyTests(unittest.TestCase):
    def setUp(self):
        self.job_id = f"test-{uuid.uuid4()}"
        self.event_id = f"event-{uuid.uuid4()}"
        with db.connect() as conn:
            conn.execute(
                "INSERT INTO jobs (id, topic, status, created_at) VALUES (%s, %s, 'ACCEPTED', %s)",
                (self.job_id, "Тест идемпотентности", datetime.now(timezone.utc)),
            )

    def tearDown(self):
        with db.connect() as conn:
            conn.execute("DELETE FROM processed_events WHERE event_id = %s", (self.event_id,))
            conn.execute("DELETE FROM outbox WHERE payload ->> 'id' = %s", (self.job_id,))
            conn.execute("DELETE FROM jobs WHERE id = %s", (self.job_id,))

    def test_same_job_completed_event_is_applied_once(self):
        event = {
            "eventId": self.event_id,
            "eventType": "JobCompleted",
            "id": self.job_id,
            "result": "Первый результат",
            "completedAt": datetime.now(timezone.utc).isoformat(),
        }
        self.assertTrue(db.apply_result_event_once(event, producer="test-service-a"))

        duplicate = {**event, "result": "Подменённый результат"}
        self.assertFalse(db.apply_result_event_once(duplicate, producer="test-service-a"))

        job = db.get_job(self.job_id)
        self.assertEqual(job["status"], "DONE")
        self.assertEqual(job["result"], "Первый результат")


    def test_job_failed_after_result_requests_invalidation_first(self):
        with db.connect() as conn:
            conn.execute(
                """INSERT INTO job_results (job_id, result, status, completed_at)
                   VALUES (%s, 'Готовый результат', 'VALID', %s)""",
                (self.job_id, datetime.now(timezone.utc)),
            )
        event = {
            "eventId": self.event_id,
            "eventType": "JobFailed",
            "id": self.job_id,
            "reason": "Ошибка после создания результата",
        }
        self.assertTrue(db.apply_result_event_once(event, producer="test-service-a"))
        with db.connect() as conn:
            command = conn.execute(
                """SELECT event_type FROM outbox
                   WHERE producer = 'test-service-a' AND payload ->> 'id' = %s""",
                (self.job_id,),
            ).fetchone()
        self.assertEqual(command["event_type"], "InvalidateResult")

    def test_job_failed_before_result_requests_reservation_release(self):
        event = {
            "eventId": self.event_id,
            "eventType": "JobFailed",
            "id": self.job_id,
            "reason": "Ошибка до создания результата",
        }
        self.assertTrue(db.apply_result_event_once(event, producer="test-service-a"))
        with db.connect() as conn:
            command = conn.execute(
                """SELECT event_type FROM outbox
                   WHERE producer = 'test-service-a' AND payload ->> 'id' = %s""",
                (self.job_id,),
            ).fetchone()
        self.assertEqual(command["event_type"], "ReleaseReservation")


if __name__ == "__main__":
    unittest.main()
