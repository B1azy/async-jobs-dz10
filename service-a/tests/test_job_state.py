import unittest

from app.job_state import apply_job_completed, jobs, jobs_lock


class JobStateTests(unittest.TestCase):
    def setUp(self):
        with jobs_lock:
            jobs.clear()
            jobs["job-123"] = {
                "id": "job-123",
                "topic": "Тестовая задача",
                "status": "ACCEPTED",
                "result": None,
                "createdAt": "2026-12-20T10:00:00+00:00",
                "completedAt": None,
            }

    def test_duplicate_completion_does_not_change_done_job(self):
        event = {
            "eventId": "event-123",
            "eventType": "JobCompleted",
            "id": "job-123",
            "result": "Готово",
            "completedAt": "2026-12-20T10:00:03+00:00",
        }
        self.assertTrue(apply_job_completed(event))
        with jobs_lock:
            first_state = dict(jobs["job-123"])

        duplicate = {**event, "result": "Другое значение"}
        self.assertFalse(apply_job_completed(duplicate))
        with jobs_lock:
            self.assertEqual(jobs["job-123"], first_state)


if __name__ == "__main__":
    unittest.main()
