"""In-memory job state and idempotent application of completion events."""

from __future__ import annotations

import logging
import threading
from datetime import datetime, timezone
from typing import Any

logger = logging.getLogger(__name__)

jobs: dict[str, dict[str, Any]] = {}
jobs_lock = threading.RLock()


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def apply_job_completed(event: dict[str, Any]) -> bool:
    """Apply JobCompleted once; return True only for the first application."""
    job_id = str(event.get("id", ""))
    with jobs_lock:
        job = jobs.get(job_id)
        if job is None:
            logger.warning("Получен результат для неизвестной задачи: %s", job_id)
            # Неизвестный job не должен бесконечно возвращаться в очередь.
            return False

        # Повторный JobCompleted не перезаписывает результат и время завершения.
        if job["status"] == "DONE":
            logger.info("Повторный JobCompleted проигнорирован: jobId=%s", job_id)
            return False

        job["status"] = "DONE"
        job["result"] = event.get("result")
        job["completedAt"] = event.get("completedAt") or utc_now()
        job["completedEventId"] = event.get("eventId")
        logger.info("Задача завершена: jobId=%s", job_id)
        return True
