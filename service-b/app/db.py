"""PostgreSQL repository for Service B (reservations, results and outbox)."""

from __future__ import annotations

import os
import uuid
from datetime import datetime, timezone
from typing import Any

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://app:app@localhost:5432/async_jobs",
)


def connect() -> psycopg.Connection:
    return psycopg.connect(DATABASE_URL, row_factory=dict_row)


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def has_completed_result(job_id: str) -> bool:
    with connect() as conn:
        row = conn.execute(
            "SELECT job_id FROM job_results WHERE job_id = %s",
            (job_id,),
        ).fetchone()
    return row is not None


def has_failed_job(job_id: str) -> bool:
    with connect() as conn:
        row = conn.execute(
            "SELECT job_id FROM job_failures WHERE job_id = %s",
            (job_id,),
        ).fetchone()
    return row is not None


def save_failure_and_outbox(job_id: str, reason: str, producer: str = "service-b") -> bool:
    """Persist failure fact and JobFailed event atomically."""
    event_id = str(uuid.uuid4())
    event = {
        "eventId": event_id,
        "eventType": "JobFailed",
        "id": job_id,
        "reason": reason,
        "failedAt": utc_now(),
    }
    with connect() as conn:
        with conn.transaction():
            inserted = conn.execute(
                """
                INSERT INTO job_failures (job_id, reason)
                VALUES (%s, %s)
                ON CONFLICT (job_id) DO NOTHING
                RETURNING job_id
                """,
                (job_id, reason),
            ).fetchone()
            if inserted is None:
                return False
            conn.execute(
                """
                INSERT INTO outbox (id, producer, event_type, destination, payload)
                VALUES (%s, %s, %s, 'results', %s)
                """,
                (event_id, producer, event["eventType"], Jsonb(event)),
            )
    return True


def has_reservation(job_id: str) -> bool:
    with connect() as conn:
        row = conn.execute(
            "SELECT job_id FROM reservations WHERE job_id = %s AND status = 'RESERVED'",
            (job_id,),
        ).fetchone()
    return row is not None


def reserve_job_once(job_id: str, producer: str = "service-b") -> bool:
    """Create a reservation and ResourcesReserved outbox event atomically."""
    event_id = str(uuid.uuid4())
    event = {
        "eventId": event_id,
        "eventType": "ResourcesReserved",
        "id": job_id,
        "reservedAt": utc_now(),
    }
    with connect() as conn:
        with conn.transaction():
            inserted = conn.execute(
                """
                INSERT INTO reservations (job_id, status)
                VALUES (%s, 'RESERVED')
                ON CONFLICT (job_id) DO NOTHING
                RETURNING job_id
                """,
                (job_id,),
            ).fetchone()
            if inserted is None:
                return False
            conn.execute(
                """
                INSERT INTO outbox (id, producer, event_type, destination, payload)
                VALUES (%s, %s, %s, 'results', %s)
                """,
                (event_id, producer, event["eventType"], Jsonb(event)),
            )
    return True


def save_result_and_outbox(
    job_id: str,
    result: str,
    completed_at: datetime,
    producer: str = "service-b",
) -> bool:
    """Write completed fact and JobCompleted outbox row in one transaction.

    UNIQUE(job_id) makes processing idempotent after a task is redelivered.
    """
    event_id = str(uuid.uuid4())
    event = {
        "eventId": event_id,
        "eventType": "JobCompleted",
        "id": job_id,
        "result": result,
        "completedAt": completed_at.isoformat(),
    }
    with connect() as conn:
        with conn.transaction():
            inserted = conn.execute(
                """
                INSERT INTO job_results (job_id, result, status, completed_at)
                VALUES (%s, %s, 'VALID', %s)
                ON CONFLICT (job_id) DO NOTHING
                RETURNING job_id
                """,
                (job_id, result, completed_at),
            ).fetchone()
            if inserted is None:
                return False
            conn.execute(
                """
                INSERT INTO outbox (id, producer, event_type, destination, payload)
                VALUES (%s, %s, %s, 'results', %s)
                """,
                (event_id, producer, event["eventType"], Jsonb(event)),
            )
    return True


def release_reservation_and_outbox(job_id: str, producer: str = "service-b") -> bool:
    """Saga compensation: release a previously reserved resource."""
    event_id = str(uuid.uuid4())
    event = {
        "eventId": event_id,
        "eventType": "ReservationReleased",
        "id": job_id,
        "releasedAt": utc_now(),
    }
    with connect() as conn:
        with conn.transaction():
            updated = conn.execute(
                """
                UPDATE reservations
                SET status = 'RELEASED', released_at = NOW()
                WHERE job_id = %s AND status = 'RESERVED'
                RETURNING job_id
                """,
                (job_id,),
            ).fetchone()
            if updated is None:
                return False
            conn.execute(
                """
                INSERT INTO outbox (id, producer, event_type, destination, payload)
                VALUES (%s, %s, %s, 'results', %s)
                """,
                (event_id, producer, event["eventType"], Jsonb(event)),
            )
    return True


def invalidate_result_and_outbox(job_id: str, producer: str = "service-b") -> bool:
    """Saga compensation for the produced result/artifact."""
    event_id = str(uuid.uuid4())
    event = {
        "eventId": event_id,
        "eventType": "JobResultInvalidated",
        "id": job_id,
        "invalidatedAt": utc_now(),
    }
    with connect() as conn:
        with conn.transaction():
            updated = conn.execute(
                """
                UPDATE job_results
                SET status = 'INVALIDATED'
                WHERE job_id = %s AND status = 'VALID'
                RETURNING job_id
                """,
                (job_id,),
            ).fetchone()
            if updated is None:
                return False
            conn.execute(
                """
                INSERT INTO outbox (id, producer, event_type, destination, payload)
                VALUES (%s, %s, %s, 'results', %s)
                """,
                (event_id, producer, event["eventType"], Jsonb(event)),
            )
    return True


def get_pending_outbox(producer: str, limit: int = 50) -> list[dict[str, Any]]:
    with connect() as conn:
        rows = conn.execute(
            """
            SELECT id, event_type, destination, payload
            FROM outbox
            WHERE producer = %s AND published_at IS NULL
            ORDER BY created_at, id
            LIMIT %s
            """,
            (producer, limit),
        ).fetchall()
    return [dict(row) for row in rows]


def mark_outbox_published(outbox_id: str) -> None:
    with connect() as conn:
        conn.execute(
            """
            UPDATE outbox SET published_at = NOW()
            WHERE id = %s AND published_at IS NULL
            """,
            (outbox_id,),
        )
