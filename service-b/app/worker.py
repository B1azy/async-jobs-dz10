from __future__ import annotations

import json
import logging
import os
import random
import signal
import threading
import time
from datetime import datetime, timezone
from typing import Any

import pika

from app import db
from app.outbox import publish_pending_rows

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
FAIL_TOPIC_CONTAINS = os.getenv("FAIL_TOPIC_CONTAINS", "").strip()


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
    published = channel.basic_publish(
        exchange="",
        routing_key=row["destination"],
        body=json.dumps(row["payload"], ensure_ascii=False).encode("utf-8"),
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
    """Publish pending outbox rows; a crash before mark causes safe redelivery."""
    while not shutdown.is_set():
        connection: pika.BlockingConnection | None = None
        try:
            rows = db.get_pending_outbox("service-b")
            if not rows:
                shutdown.wait(0.25)
                continue

            connection = pika.BlockingConnection(rabbitmq_parameters())
            channel = connection.channel()
            declare_queues(channel)
            channel.confirm_delivery()
            publish_pending_rows(
                rows,
                lambda row: publish_outbox_row(channel, row),
                db.mark_outbox_published,
            )
            for row in rows:
                logger.info("Outbox опубликован: event=%s id=%s", row["event_type"], row["id"])
        except Exception:
            if not shutdown.is_set():
                logger.exception("Ошибка outbox relay сервиса B; повтор через 2 сек.")
                shutdown.wait(2)
        finally:
            if connection is not None and connection.is_open:
                try:
                    connection.close()
                except Exception:
                    logger.exception("Ошибка закрытия соединения relay")


def process_task(task: dict[str, Any]) -> None:
    """Execute a previously reserved job and persist result+outbox atomically."""
    job_id = str(task["id"])
    if db.has_completed_result(job_id):
        logger.info("Повторная задача %s уже завершена в PostgreSQL; обработка пропущена", job_id)
        return
    if db.has_failed_job(job_id):
        logger.info("Задача %s уже завершилась ошибкой; повторная обработка пропущена", job_id)
        return

    if not db.has_reservation(job_id):
        raise RuntimeError(f"Для jobId={job_id} ещё не зарезервирован ресурс")

    topic = str(task.get("topic", "Без темы"))
    if FAIL_TOPIC_CONTAINS and FAIL_TOPIC_CONTAINS in topic:
        reason = f"Тема содержит тестовый маркер ошибки: {FAIL_TOPIC_CONTAINS}"
        db.save_failure_and_outbox(job_id, reason)
        logger.error("Тестовая ошибка сохранена и отправлена в outbox: jobId=%s", job_id)
        return

    delay = random.uniform(MIN_PROCESSING_SECONDS, MAX_PROCESSING_SECONDS)
    logger.info("Начинаю задачу jobId=%s, тема=%r; задержка %.2f сек.", job_id, topic, delay)
    time.sleep(delay)

    result = f"Задача «{topic}» успешно обработана сервисом B"
    saved = db.save_result_and_outbox(job_id, result, datetime.now(timezone.utc))
    if saved:
        logger.info("Результат и JobCompleted outbox сохранены одной транзакцией: jobId=%s", job_id)
    else:
        logger.info("Результат jobId=%s уже существует; повторная запись пропущена", job_id)


def handle_compensation(task: dict[str, Any]) -> None:
    job_id = str(task["id"])
    event_type = task.get("eventType")
    if event_type == "ReleaseReservation":
        changed = db.release_reservation_and_outbox(job_id)
        logger.info("Компенсация ReleaseReservation jobId=%s changed=%s", job_id, changed)
    elif event_type == "InvalidateResult":
        changed = db.invalidate_result_and_outbox(job_id)
        logger.info("Компенсация InvalidateResult jobId=%s changed=%s", job_id, changed)


def run_worker() -> None:
    relay_thread = threading.Thread(target=run_outbox_relay, name="outbox-relay-b", daemon=True)
    relay_thread.start()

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
                    event_type = task.get("eventType")
                    if not task.get("id"):
                        raise ValueError("В сообщении отсутствует id")

                    if event_type == "JobAccepted":
                        if "topic" not in task:
                            raise ValueError("В JobAccepted отсутствует topic")
                        created = db.reserve_job_once(str(task["id"]))
                        logger.info(
                            "Резервирование ресурса для jobId=%s created=%s",
                            task["id"], created,
                        )
                        ch.basic_ack(delivery_tag=method.delivery_tag)
                    elif event_type == "ExecuteJob":
                        process_task(task)
                        ch.basic_ack(delivery_tag=method.delivery_tag)
                        logger.info("ExecuteJob подтверждён ACK: jobId=%s", task["id"])
                    elif event_type in {"ReleaseReservation", "InvalidateResult"}:
                        handle_compensation(task)
                        ch.basic_ack(delivery_tag=method.delivery_tag)
                    else:
                        logger.warning("Неизвестный тип команды: %s", event_type)
                        ch.basic_ack(delivery_tag=method.delivery_tag)
                except (json.JSONDecodeError, UnicodeDecodeError, ValueError, KeyError):
                    logger.exception("Некорректная задача; отклоняем без повторной доставки")
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
                except Exception:
                    logger.exception("Ошибка обработки; задача возвращается в очередь")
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

    relay_thread.join(timeout=5)


def handle_shutdown(signum, frame) -> None:
    logger.info("Получен сигнал %s, останавливаю worker", signum)
    shutdown.set()


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, handle_shutdown)
    signal.signal(signal.SIGINT, handle_shutdown)
    run_worker()
