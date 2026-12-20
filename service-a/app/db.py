"""PostgreSQL repository for Service A (jobs, processed events and outbox)."""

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


def create_job_with_outbox(job: dict[str, Any], event: dict[str, Any]) -> None:
    """Persist job and JobAccepted outbox record atomically."""
    with connect() as conn:
        with conn.transaction():
            conn.execute(
                """
                INSERT INTO jobs (id, topic, status, result, created_at, completed_at)
                VALUES (%s, %s, 'ACCEPTED', NULL, %s, NULL)
                """,
                (job["id"], job["topic"], job["createdAt"]),
            )
            conn.execute(
                """
                INSERT INTO outbox (id, producer, event_type, destination, payload)
                VALUES (%s, %s, %s, 'tasks', %s)
                """,
                (event["eventId"], event["eventType"], Jsonb(event)),
            )


def get_job(job_id: str) -> dict[str, Any] | None:
    with connect() as conn:
        row = conn.execute(
            """
            SELECT id, topic, status, result,
                   created_at AS "createdAt", completed_at AS "completedAt"
            FROM jobs WHERE id = %s
            """,
            (job_id,),
        ).fetchone()
    return dict(row) if row else None


def parse_timestamp(value: Any) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if not isinstance(value, str) or not value:
        return datetime.now(timezone.utc)
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def apply_result_event_once(event: dict[str, Any], producer: str = "service-a") -> bool:
    """Persist event id and apply status transition in one transaction.

    Returns True only for the first delivery. Duplicate event IDs are ignored
    by the unique key in processed_events.
    """
    event_id = str(event.get("eventId") or "")
    event_type = str(event.get("eventType") or "")
    job_id = str(event.get("id") or "")
    if not event_id or not job_id:
        raise ValueError("У события должны быть eventId и id")

    with connect() as conn:
        with conn.transaction():
            inserted = conn.execute(
                """
                INSERT INTO processed_events (consumer_name, event_id)
                VALUES ('service-a', %s)
                ON CONFLICT (consumer_name, event_id) DO NOTHING
                RETURNING event_id
                """,
                (event_id,),
            ).fetchone()
            if inserted is None:
                return False

            if event_type == "ResourcesReserved":
                conn.execute(
                    """
                    UPDATE jobs SET status = 'RESERVED'
                    WHERE id = %s AND status = 'ACCEPTED'
                    """,
                    (job_id,),
                )
                # Orchestrator starts the next saga step through its own outbox.
                job_row = conn.execute(
                    "SELECT topic FROM jobs WHERE id = %s",
                    (job_id,),
                ).fetchone()
                command = {
                    "eventId": str(uuid.uuid4()),
                    "eventType": "ExecuteJob",
                    "id": job_id,
                    "topic": job_row["topic"] if job_row else "Без темы",
                }
                conn.execute(
                    """
                    INSERT INTO outbox (id, producer, event_type, destination, payload)
                    VALUES (%s, %s, %s, 'tasks', %s)
                    """,
                    (command["eventId"], producer, command["eventType"], Jsonb(command)),
                )
            elif event_type == "JobCompleted":
                conn.execute(
                    """
                    UPDATE jobs
                    SET status = 'DONE', result = %s, completed_at = %s
                    WHERE id = %s AND status NOT IN ('DONE', 'COMPENSATING', 'CANCELLED')
                    """,
                    (event.get("result"), parse_timestamp(event.get("completedAt")), job_id),
                )
            elif event_type == "JobFailed":
                conn.execute(
                    """
                    UPDATE jobs SET status = 'COMPENSATING'
                    WHERE id = %s AND status <> 'CANCELLED'
                    """,
                    (job_id,),
                )
                # Compensate in reverse order. If a result was already created,
                # invalidate it first; otherwise release the reservation directly.
                result_row = conn.execute(
                    "SELECT job_id FROM job_results WHERE job_id = %s AND status = 'VALID'",
                    (job_id,),
                ).fetchone()
                command_type = "InvalidateResult" if result_row else "ReleaseReservation"
                command = {
                    "eventId": str(uuid.uuid4()),
                    "eventType": command_type,
                    "id": job_id,
                }
                conn.execute(
                    """
                    INSERT INTO outbox (id, producer, event_type, destination, payload)
                    VALUES (%s, %s, %s, 'tasks', %s)
                    """,
                    (command["eventId"], producer, command_type, Jsonb(command)),
                )
            elif event_type == "JobResultInvalidated":
                conn.execute(
                    "UPDATE jobs SET status = 'COMPENSATING', result = NULL WHERE id = %s",
                    (job_id,),
                )
                command = {
                    "eventId": str(uuid.uuid4()),
                    "eventType": "ReleaseReservation",
                    "id": job_id,
                }
                conn.execute(
                    """
                    INSERT INTO outbox (id, producer, event_type, destination, payload)
                    VALUES (%s, %s, %s, 'tasks', %s)
                    """,
                    (command["eventId"], producer, command["eventType"], Jsonb(command)),
                )
            elif event_type == "ReservationReleased":
                conn.execute(
                    """
                    UPDATE jobs SET status = 'CANCELLED', result = NULL
                    WHERE id = %s
                    """,
                    (job_id,),
                )
            else:
                # Record unknown facts too, so poison/unknown events don't loop.
                return True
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

