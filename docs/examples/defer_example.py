"""Deferral tokens: ``context.defer(...)`` / ``context.defer_until(...)`` (step_170 §1-§2).

Run against a local RabbitMQ 4.4+ broker::

    PYTHONPATH=. .venv/bin/python docs/examples/defer_example.py

``context.defer(token, delay)`` requeues the delivery, holds it back for ``delay``
and parks it under a deferral token: the ``modified`` outcome carries
``x-opt-delivery-time`` (now plus ``delay``) and ``x-opt-deferral-token``. The
token is readable on the redelivered message as its ``x-opt-deferral-token``
annotation, so a handler can tell *why* a message came back.
``context.defer_until(token, when)`` does the same with an absolute ``datetime``.

Deferral tokens need **RabbitMQ 4.4+** and a **quorum queue**. The client checks
the broker version itself and raises ``ValidationError`` on an older (or unknown)
one, before anything is settled, so the message can still be accepted instead —
the handler below shows that fallback.

This script declares a quorum queue, publishes one message, defers it on the
first delivery and accepts it on the second, then reports the token and the
measured gap between the two deliveries.
"""

from __future__ import annotations

import logging
import time
import uuid

from rabbitmq_amqp_python_client import (
    Connection,
    ConnectionParameters,
    Context,
    Message,
    QueueType,
    ValidationError,
)
from rabbitmq_amqp_python_client.constants import DEFERRAL_TOKEN_ANNOTATION

#: How long the first delivery is deferred, in milliseconds and in seconds.
DEFER_MS = 3_000
DEFER_SECONDS = DEFER_MS / 1_000

#: The token the message is parked under.
TOKEN = "order-4711-awaiting-payment"

#: How long the example waits for a delivery it expects.
TIMEOUT_SECONDS = 15.0

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(name)s: %(message)s")
logger = logging.getLogger("example")


def defer() -> None:
    """Show one message deferred under a token, then redelivered with that token."""
    connection = Connection(ConnectionParameters(container_id=f"example-defer-{uuid.uuid4().hex[:8]}"))
    name = f"example-defer-{uuid.uuid4().hex[:8]}"
    try:
        connection.management().queue(name).type(QueueType.QUORUM).declare()
        logger.info("declared quorum queue %r", name)

        arrived_at: list[float] = []
        tokens: list[object] = []
        refused: list[ValidationError] = []

        def on_message(context: Context, message: Message) -> None:
            arrived_at.append(time.monotonic())
            annotations = message.message_annotations.value if message.message_annotations else {}
            tokens.append(annotations.get(DEFERRAL_TOKEN_ANNOTATION))
            if len(arrived_at) == 1:
                logger.info("first delivery %r; deferring it %dms under %r", message.body_as_string(), DEFER_MS, TOKEN)
                try:
                    context.defer(TOKEN, DEFER_MS)
                except ValidationError as error:
                    # E.g. a broker older than 4.4: refused locally, so the message is still settleable.
                    logger.error("defer refused (%s); accepting instead", error)
                    refused.append(error)
                    context.accept()
            else:
                logger.info("redelivery %r arrived with token %r; accepting", message.body_as_string(), tokens[-1])
                context.accept()

        consumer = connection.consumer_builder().queue(name).message_handler(on_message).initial_credits(1).build()
        try:
            publisher = connection.publisher_builder().queue(name).build()
            try:
                publisher.publish(Message("park-me"), timeout=TIMEOUT_SECONDS)
            finally:
                publisher.close()

            deadline = time.monotonic() + TIMEOUT_SECONDS
            while len(arrived_at) < 2 and not refused and time.monotonic() < deadline:
                time.sleep(0.05)
            if refused:
                return
            if len(arrived_at) < 2:
                raise TimeoutError(f"the redelivery never arrived within {TIMEOUT_SECONDS:g}s")

            elapsed = arrived_at[1] - arrived_at[0]
            logger.info("redelivered after %.2fs (requested %.2fs), token %r", elapsed, DEFER_SECONDS, tokens[1])
            assert tokens[1] == TOKEN, f"expected the deferral token on the redelivery, got {tokens[1]!r}"
            assert elapsed >= DEFER_SECONDS * 0.5, f"defer should have held the redelivery back, took {elapsed:.2f}s"
        finally:
            consumer.close()

        connection.management().queue(name).delete()
        logger.info("deleted the queue %r", name)
    finally:
        connection.close()


if __name__ == "__main__":
    defer()
