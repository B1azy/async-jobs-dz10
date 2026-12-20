from __future__ import annotations

import json
import logging
import os
import threading
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any

import pika
from fastapi import FastAPI, HTTPException, status
from pydantic import BaseModel, Field

from app import db

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s [service-a] %(message)s",
)
logger = logging.getLogger(__name__)

TASKS_QUEUE = "tasks"
RESULTS_QUEUE = "results"
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", "5672"))
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "app")
RABBITMQ_PASSWORD = os.getenv("RABBITMQ_PASSWORD", "app")

stop_threads = threading.Event()
consumer_thread: threading.Thread | None = None
relay_thread: threading.Thread | None = None


class JobCreate(BaseModel):
    topic: str = Field(min_length=1, max_length=500, examples=["Подготовить отчёт по продажам"])


def rabbitmq_parameters() -> pika.ConnectionParameters:
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASSWORD)
    return pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        credentials=credentials,
        heartbeat=30,
        blocked_connection_timeout=30,
        connection_attempts=3,
        retry_delay=1,
    )


def declare_queues(channel: pika.adapters.blocking_connection.BlockingChannel) -> None:
    channel.queue_declare(queue=TASKS_QUEUE, durable=True)
    channel.queue_declare(queue=RESULTS_QUEUE, durable=True)


def publish_outbox_row(channel: pika.adapters.blocking_connection.BlockingChannel, row: dict[str, Any]) -> None:
    payload = row["payload"]
    published = channel.basic_publish(
        exchange="",
        routing_key=row["destination"],
        body=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        properties=pika.BasicProperties(
            content_type="application/json",
            delivery_mode=pika.DeliveryMode.Persistent,
            message_id=row["id"],
            type=row["event_type"],
        ),
        mandatory=True,
    )
    if published is False:
        raise RuntimeError(f"RabbitMQ не подтвердил outbox-событие {row['id']}")


def run_outbox_relay() -> None:
    """At-least-once relay. If it crashes after publish before UPDATE, it republishes."""
    while not stop_threads.is_set():
        connection: pika.BlockingConnection | None = None
        try:
            rows = db.get_pending_outbox("service-a")
            if not rows:
                stop_threads.wait(0.25)
                continue

            connection = pika.BlockingConnection(rabbitmq_parameters())
            channel = connection.channel()
            declare_queues(channel)
            channel.confirm_delivery()
            for row in rows:
                publish_outbox_row(channel, row)
                # Deliberately after broker confirmation. A crash before this write
                # leaves the row pending and causes safe redelivery.
                db.mark_outbox_published(row["id"])
                logger.info("Outbox опубликован: event=%s id=%s", row["event_type"], row["id"])
        except Exception:
            if not stop_threads.is_set():
                logger.exception("Ошибка outbox relay сервиса A; повтор через 2 сек.")
                stop_threads.wait(2)
        finally:
            if connection is not None and connection.is_open:
                try:
                    connection.close()
                except Exception:
                    logger.exception("Ошибка закрытия соединения relay")


def consume_results() -> None:
    """Consume facts from B; unique processed_events key protects from duplicates."""
    while not stop_threads.is_set():
        connection: pika.BlockingConnection | None = None
        try:
            connection = pika.BlockingConnection(rabbitmq_parameters())
            channel = connection.channel()
            declare_queues(channel)
            channel.basic_qos(prefetch_count=10)

            def on_message(ch, method, properties, body: bytes) -> None:
                try:
                    event = json.loads(body.decode("utf-8"))
                    if not isinstance(event, dict):
                        raise ValueError("Событие должно быть JSON-объектом")
                    event_type = event.get("eventType")
                    if event_type not in {
                        "ResourcesReserved", "JobCompleted", "JobFailed",
                        "ReservationReleased", "JobResultInvalidated",
                    }:
                        logger.warning("Неизвестный тип события: %s", event_type)
                        ch.basic_ack(delivery_tag=method.delivery_tag)
                        return
                    applied = db.apply_result_event_once(event)
                    if not applied:
                        logger.info("Дубликат события проигнорирован: eventId=%s", event.get("eventId"))
                    else:
                        logger.info("Применено событие %s для jobId=%s", event_type, event.get("id"))
                    ch.basic_ack(delivery_tag=method.delivery_tag)
                except (json.JSONDecodeError, UnicodeDecodeError, TypeError, ValueError):
                    logger.exception("Некорректное сообщение в results; отклоняем без requeue")
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
                except Exception:
                    logger.exception("Ошибка обработки results; возвращаем сообщение в очередь")
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)

            channel.basic_consume(queue=RESULTS_QUEUE, on_message_callback=on_message, auto_ack=False)
            logger.info("Ожидаю события из очереди '%s'", RESULTS_QUEUE)
            channel.start_consuming()
        except Exception:
            if not stop_threads.is_set():
                logger.exception("Consumer results потерял соединение; повтор через 3 сек.")
                stop_threads.wait(3)
        finally:
            if connection is not None and connection.is_open:
                try:
                    connection.close()
                except Exception:
                    logger.exception("Ошибка закрытия соединения consumer")


@asynccontextmanager
async def lifespan(_: FastAPI):
    global consumer_thread, relay_thread
    stop_threads.clear()
    consumer_thread = threading.Thread(target=consume_results, name="results-consumer", daemon=True)
    relay_thread = threading.Thread(target=run_outbox_relay, name="outbox-relay-a", daemon=True)
    consumer_thread.start()
    relay_thread.start()
    yield
    stop_threads.set()
    if consumer_thread is not None:
        consumer_thread.join(timeout=5)
    if relay_thread is not None:
        relay_thread.join(timeout=5)


app = FastAPI(
    title="Service A — Job API",
    description="Принимает задачи, записывает их и outbox-событие в PostgreSQL, затем публикует через RabbitMQ.",
    version="2.0.0",
    lifespan=lifespan,
)


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/jobs", status_code=status.HTTP_202_ACCEPTED)
def create_job(payload: JobCreate) -> dict[str, str]:
    job_id = str(uuid.uuid4())
    created_at_dt = datetime.now(timezone.utc)
    created_at = created_at_dt.isoformat()
    event = {
        "eventId": str(uuid.uuid4()),
        "eventType": "JobAccepted",
        "id": job_id,
        "topic": payload.topic,
        "createdAt": created_at,
    }
    job = {"id": job_id, "topic": payload.topic, "createdAt": created_at_dt}

    try:
        # Job + outbox row commit atomically. HTTP does not wait for B.
        db.create_job_with_outbox(job, event)
    except Exception as exc:
        logger.exception("Не удалось сохранить задачу и outbox: jobId=%s", job_id)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Хранилище задач временно недоступно. Повторите запрос.",
        ) from exc

    logger.info("Задача принята и записана в outbox: jobId=%s", job_id)
    return {"id": job_id, "status": "ACCEPTED"}


@app.get("/jobs/{job_id}")
def get_job(job_id: str) -> dict[str, Any]:
    try:
        job = db.get_job(job_id)
    except Exception as exc:
        logger.exception("Ошибка чтения задачи %s", job_id)
        raise HTTPException(status_code=503, detail="Хранилище задач временно недоступно") from exc
    if job is None:
        raise HTTPException(status_code=404, detail="Задача не найдена")
    return job
