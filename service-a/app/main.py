from __future__ import annotations

import json
import logging
import os
import threading
import uuid
from contextlib import asynccontextmanager
from typing import Any

import pika
from fastapi import FastAPI, HTTPException, status
from pydantic import BaseModel, Field

from app.job_state import apply_job_completed, jobs, jobs_lock, utc_now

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

# Для ДЗ-10 хранилище намеренно находится в памяти процесса.
stop_consumer = threading.Event()
consumer_thread: threading.Thread | None = None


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


def publish_task(message: dict[str, Any]) -> None:
    """Публикует persistent-сообщение и ждёт подтверждения RabbitMQ."""
    connection = pika.BlockingConnection(rabbitmq_parameters())
    try:
        channel = connection.channel()
        declare_queues(channel)
        channel.confirm_delivery()
        published = channel.basic_publish(
            exchange="",
            routing_key=TASKS_QUEUE,
            body=json.dumps(message, ensure_ascii=False).encode("utf-8"),
            properties=pika.BasicProperties(
                content_type="application/json",
                delivery_mode=pika.DeliveryMode.Persistent,
                message_id=message["eventId"],
                type=message["eventType"],
            ),
            mandatory=True,
        )
        if published is False:
            raise RuntimeError("RabbitMQ не подтвердил публикацию задачи")
    finally:
        if connection.is_open:
            connection.close()



def consume_results() -> None:
    """Фоновый consumer с ручным ACK и переподключением к RabbitMQ."""
    while not stop_consumer.is_set():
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
                    if event.get("eventType") != "JobCompleted":
                        logger.warning("Неизвестный тип события: %s", event.get("eventType"))
                        ch.basic_ack(delivery_tag=method.delivery_tag)
                        return
                    apply_job_completed(event)
                    # Сначала изменяем локальное состояние, затем подтверждаем сообщение.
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
            if not stop_consumer.is_set():
                logger.exception("Consumer results потерял соединение; повтор через 3 сек.")
                stop_consumer.wait(3)
        finally:
            if connection is not None and connection.is_open:
                try:
                    connection.close()
                except Exception:
                    logger.exception("Ошибка закрытия соединения RabbitMQ")


@asynccontextmanager
async def lifespan(_: FastAPI):
    global consumer_thread
    stop_consumer.clear()
    consumer_thread = threading.Thread(target=consume_results, name="results-consumer", daemon=True)
    consumer_thread.start()
    yield
    stop_consumer.set()
    if consumer_thread is not None:
        consumer_thread.join(timeout=5)


app = FastAPI(
    title="Service A — Job API",
    description="Принимает задачи, отправляет их в RabbitMQ и отдаёт статус обработки.",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/jobs", status_code=status.HTTP_202_ACCEPTED)
def create_job(payload: JobCreate) -> dict[str, str]:
    job_id = str(uuid.uuid4())
    created_at = utc_now()
    event = {
        "eventId": job_id,
        "eventType": "JobAccepted",
        "id": job_id,
        "topic": payload.topic,
        "createdAt": created_at,
    }

    with jobs_lock:
        jobs[job_id] = {
            "id": job_id,
            "topic": payload.topic,
            "status": "ACCEPTED",
            "result": None,
            "createdAt": created_at,
            "completedAt": None,
        }

    try:
        publish_task(event)
    except Exception as exc:
        with jobs_lock:
            jobs.pop(job_id, None)
        logger.exception("Не удалось опубликовать задачу %s", job_id)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Очередь задач временно недоступна. Повторите запрос.",
        ) from exc

    logger.info("Задача принята: jobId=%s", job_id)
    return {"id": job_id, "status": "ACCEPTED"}


@app.get("/jobs/{job_id}")
def get_job(job_id: str) -> dict[str, Any]:
    with jobs_lock:
        job = jobs.get(job_id)
        if job is None:
            raise HTTPException(status_code=404, detail="Задача не найдена")
        return dict(job)
