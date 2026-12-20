from __future__ import annotations

import json
import logging
import os
import random
import signal
import threading
import time
import uuid
from datetime import datetime, timezone
from typing import Any

import pika

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s [service-b] %(message)s",
)
logger = logging.getLogger(__name__)

TASKS_QUEUE = "tasks"
RESULTS_QUEUE = "results"
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", "5672"))
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "app")
RABBITMQ_PASSWORD = os.getenv("RABBITMQ_PASSWORD", "app")
MIN_PROCESSING_SECONDS = float(os.getenv("MIN_PROCESSING_SECONDS", "2.0"))
MAX_PROCESSING_SECONDS = float(os.getenv("MAX_PROCESSING_SECONDS", "3.0"))

shutdown = threading.Event()


processed_jobs: dict[str, dict[str, Any]] = {}


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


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


def process_task(task: dict[str, Any]) -> dict[str, Any]:
    """Выполняет задачу; повтор в рамках жизни процесса использует сохранённый результат."""
    job_id = str(task["id"])
    cached_event = processed_jobs.get(job_id)
    if cached_event is not None:
        logger.warning("Повторная доставка jobId=%s: использую сохранённый результат", job_id)
        return cached_event

    topic = str(task.get("topic", "Без темы"))
    delay = random.uniform(MIN_PROCESSING_SECONDS, MAX_PROCESSING_SECONDS)
    logger.info("Начинаю задачу jobId=%s, тема=%r; задержка %.2f сек.", job_id, topic, delay)
    time.sleep(delay)

    result_event = {
        "eventId": str(uuid.uuid4()),
        "eventType": "JobCompleted",
        "id": job_id,
        "result": f"Задача «{topic}» успешно обработана сервисом B",
        "completedAt": utc_now(),
    }
    processed_jobs[job_id] = result_event
    logger.info("Задача обработана: jobId=%s", job_id)
    return result_event


def publish_result(channel: pika.adapters.blocking_connection.BlockingChannel, event: dict[str, Any]) -> None:
    published = channel.basic_publish(
        exchange="",
        routing_key=RESULTS_QUEUE,
        body=json.dumps(event, ensure_ascii=False).encode("utf-8"),
        properties=pika.BasicProperties(
            content_type="application/json",
            delivery_mode=pika.DeliveryMode.Persistent,
            message_id=event["eventId"],
            type=event["eventType"],
        ),
        mandatory=True,
    )
    if published is False:
        raise RuntimeError("RabbitMQ не подтвердил публикацию JobCompleted")


def run_worker() -> None:
    while not shutdown.is_set():
        connection: pika.BlockingConnection | None = None
        try:
            connection = pika.BlockingConnection(rabbitmq_parameters())
            channel = connection.channel()
            declare_queues(channel)
            channel.confirm_delivery()
            channel.basic_qos(prefetch_count=1)

            def on_message(ch, method, properties, body: bytes) -> None:
                try:
                    task = json.loads(body.decode("utf-8"))
                    if not isinstance(task, dict):
                        raise ValueError("Сообщение должно быть JSON-объектом")
                    if task.get("eventType") != "JobAccepted":
                        logger.warning("Неизвестный тип сообщения: %s", task.get("eventType"))
                        ch.basic_ack(delivery_tag=method.delivery_tag)
                        return
                    if not task.get("id") or "topic" not in task:
                        raise ValueError("В сообщении отсутствуют id или topic")

                    result_event = process_task(task)
                    # Сначала подтверждаем публикацию результата, затем ACK исходной задачи.
                    publish_result(ch, result_event)
                    ch.basic_ack(delivery_tag=method.delivery_tag)
                    logger.info("JobCompleted отправлен в '%s'; исходная задача ACK", RESULTS_QUEUE)
                except (json.JSONDecodeError, UnicodeDecodeError, ValueError, KeyError):
                    logger.exception("Некорректная задача; отклоняем без повторной доставки")
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
                except Exception:
                    logger.exception("Ошибка обработки/публикации; задача возвращается в очередь")
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)

            channel.basic_consume(queue=TASKS_QUEUE, on_message_callback=on_message, auto_ack=False)
            logger.info("Worker запущен, слушаю очередь '%s'", TASKS_QUEUE)
            channel.start_consuming()
        except Exception:
            if not shutdown.is_set():
                logger.exception("Соединение с RabbitMQ потеряно; повтор через 3 сек.")
                shutdown.wait(3)
        finally:
            if connection is not None and connection.is_open:
                try:
                    connection.close()
                except Exception:
                    logger.exception("Ошибка закрытия соединения RabbitMQ")


def handle_shutdown(signum, frame) -> None:
    logger.info("Получен сигнал %s, останавливаю worker", signum)
    shutdown.set()


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, handle_shutdown)
    signal.signal(signal.SIGINT, handle_shutdown)
    run_worker()
