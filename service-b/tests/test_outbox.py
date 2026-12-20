"""PostgreSQL integration tests for durable idempotency and outbox retry."""

import os
import unittest
import uuid
from datetime import datetime, timezone

from app import db
from app.outbox import publish_pending_rows
from psycopg.types.json import Jsonb


@unittest.skipUnless(os.getenv("RUN_DB_TESTS") == "1", "set RUN_DB_TESTS=1 to run PostgreSQL tests")
class ServiceBOutboxTests(unittest.TestCase):
    def setUp(self):
        self.job_id = f"test-{uuid.uuid4()}"
        with db.connect() as conn:
            conn.execute(
                "INSERT INTO jobs (id, topic, status, created_at) VALUES (%s, %s, 'ACCEPTED', %s)",
                (self.job_id, "Тест outbox", datetime.now(timezone.utc)),
            )

    def tearDown(self):
        with db.connect() as conn:
            conn.execute("DELETE FROM outbox WHERE payload ->> 'id' = %s", (self.job_id,))
            conn.execute("DELETE FROM jobs WHERE id = %s", (self.job_id,))

    def test_result_and_outbox_are_written_once(self):
        completed_at = datetime.now(timezone.utc)
        self.assertTrue(db.save_result_and_outbox(self.job_id, "Готово", completed_at, producer="test-service-b"))
        self.assertFalse(db.save_result_and_outbox(self.job_id, "Дубль", completed_at, producer="test-service-b"))

        with db.connect() as conn:
            result_count = conn.execute(
                "SELECT COUNT(*) AS n FROM job_results WHERE job_id = %s", (self.job_id,)
            ).fetchone()["n"]
            event_count = conn.execute(
                """SELECT COUNT(*) AS n FROM outbox
                   WHERE producer = 'test-service-b' AND event_type = 'JobCompleted'
                     AND payload ->> 'id' = %s""",
                (self.job_id,),
            ).fetchone()["n"]
        self.assertEqual(result_count, 1)
        self.assertEqual(event_count, 1)


    def test_reservation_and_compensation_are_idempotent(self):
        self.assertTrue(db.reserve_job_once(self.job_id, producer="test-service-b"))
        self.assertFalse(db.reserve_job_once(self.job_id, producer="test-service-b"))

        self.assertTrue(db.release_reservation_and_outbox(self.job_id, producer="test-service-b"))
        self.assertFalse(db.release_reservation_and_outbox(self.job_id, producer="test-service-b"))

        with db.connect() as conn:
            reservation = conn.execute(
                "SELECT status FROM reservations WHERE job_id = %s", (self.job_id,)
            ).fetchone()
            event_count = conn.execute(
                """SELECT COUNT(*) AS n FROM outbox
                   WHERE producer = 'test-service-b' AND event_type IN ('ResourcesReserved', 'ReservationReleased')
                     AND payload ->> 'id' = %s""",
                (self.job_id,),
            ).fetchone()["n"]
        self.assertEqual(reservation["status"], "RELEASED")
        self.assertEqual(event_count, 2)

    def test_result_invalidation_compensation_is_idempotent(self):
        db.reserve_job_once(self.job_id, producer="test-service-b")
        db.save_result_and_outbox(
            self.job_id,
            "Результат для компенсации",
            datetime.now(timezone.utc),
            producer="test-service-b",
        )
        self.assertTrue(db.invalidate_result_and_outbox(self.job_id, producer="test-service-b"))
        self.assertFalse(db.invalidate_result_and_outbox(self.job_id, producer="test-service-b"))

        with db.connect() as conn:
            result = conn.execute(
                "SELECT status FROM job_results WHERE job_id = %s", (self.job_id,)
            ).fetchone()
            event_count = conn.execute(
                """SELECT COUNT(*) AS n FROM outbox
                   WHERE producer = 'test-service-b' AND event_type = 'JobResultInvalidated'
                     AND payload ->> 'id' = %s""",
                (self.job_id,),
            ).fetchone()["n"]
        self.assertEqual(result["status"], "INVALIDATED")
        self.assertEqual(event_count, 1)

    def test_crash_after_publish_before_mark_causes_safe_republish(self):
        outbox_id = f"test-outbox-{uuid.uuid4()}"
        payload = {
            "eventId": outbox_id,
            "eventType": "TestEvent",
            "id": self.job_id,
        }
        with db.connect() as conn:
            conn.execute(
                """INSERT INTO outbox (id, producer, event_type, destination, payload)
                   VALUES (%s, 'test-outbox', 'TestEvent', 'results', %s)""",
                (outbox_id, Jsonb(payload)),
            )

        # The first fake publisher succeeds, but the simulated process crashes
        # before mark_published. On restart the same DB row is read and published again.
        published_ids = []
        first_read = [row for row in db.get_pending_outbox("test-outbox") if row["id"] == outbox_id]
        self.assertEqual(len(first_read), 1)

        def fake_publish(row):
            published_ids.append(row["id"])

        def crash_before_mark(_outbox_id):
            raise RuntimeError("simulated relay crash after broker publish")

        with self.assertRaises(RuntimeError):
            publish_pending_rows(first_read, fake_publish, crash_before_mark)

        second_read_after_restart = [row for row in db.get_pending_outbox("test-outbox") if row["id"] == outbox_id]
        self.assertEqual(len(second_read_after_restart), 1)
        publish_pending_rows(second_read_after_restart, fake_publish, db.mark_outbox_published)
        self.assertEqual(published_ids, [outbox_id, outbox_id])

        third_read = [row for row in db.get_pending_outbox("test-outbox") if row["id"] == outbox_id]
        self.assertEqual(len(third_read), 0)
        with db.connect() as conn:
            conn.execute("DELETE FROM outbox WHERE id = %s", (outbox_id,))


if __name__ == "__main__":
    unittest.main()
