"""Small, testable outbox relay batch primitive."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from typing import Any


def publish_pending_rows(
    rows: Iterable[dict[str, Any]],
    publish: Callable[[dict[str, Any]], None],
    mark_published: Callable[[str], None],
) -> None:
    """Publish each row first, mark it only after publisher confirmation.

    If the process crashes after publish() but before mark_published(), the row
    remains pending and will be published again. That is at-least-once delivery.
    """
    for row in rows:
        publish(row)
        mark_published(row["id"])
