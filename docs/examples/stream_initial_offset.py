"""Stream initial offset (step_160).

Run against a local RabbitMQ 4.4+ broker::

    PYTHONPATH=. .venv/bin/python docs/examples/stream_initial_offset.py

A stream is declared with ``initial_offset(1_000)``, so the first message
published to it gets offset ``1000`` instead of ``0``. The messages are then read
back from ``offset(FIRST)`` and the offset of each one is printed.

The ``x-stream-initial-offset`` argument needs RabbitMQ 4.4+. An older broker
would silently ignore it, so ``declare()`` refuses a non-zero offset against a
broker older than 4.4 (or of unknown version) instead of sending it.
"""

from __future__ import annotations

import logging
import queue
import uuid

from rabbitmq_amqp_python_client import (
    Connection,
    ConnectionParameters,
    Context,
    Message,
    StreamOffsetSpecification,
    Symbol,
)
from rabbitmq_amqp_python_client.constants import STREAM_OFFSET_ANNOTATION

#: The offset the first message of the stream gets.
INITIAL_OFFSET = 1_000

#: Messages published and read back.
MESSAGE_COUNT = 3

#: How long the example waits for the deliveries.
TIMEOUT_SECONDS = 15.0

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(name)s: %(message)s")
logger = logging.getLogger("example")


def stream_initial_offset() -> None:
    """Declare a stream starting at ``INITIAL_OFFSET`` and read its offsets back."""
    connection = Connection(ConnectionParameters(container_id=f"example-offset-{uuid.uuid4().hex[:8]}"))
    name = f"example-initial-offset-{uuid.uuid4().hex[:8]}"
    try:
        info = connection.management().queue(name).stream().initial_offset(INITIAL_OFFSET).queue().declare()
        logger.info("declared the stream %r with arguments %s", name, info.arguments)

        publisher = connection.publisher_builder().queue(name).build()
        try:
            for index in range(MESSAGE_COUNT):
                publisher.publish(Message(f"message-{index}"), timeout=TIMEOUT_SECONDS)
        finally:
            publisher.close()

        received: queue.Queue[tuple[str, int]] = queue.Queue()

        def on_message(context: Context, message: Message) -> None:
            # Every stream delivery carries its offset as an annotation.
            annotations = message.message_annotations
            offset = annotations.value[Symbol(STREAM_OFFSET_ANNOTATION)] if annotations is not None else -1
            received.put((message.body_as_string(), int(offset)))
            context.accept()

        consumer = (
            connection.consumer_builder()
            .queue(name)
            .message_handler(on_message)
            .stream()
            .offset(StreamOffsetSpecification.FIRST)
            .builder()
            .build()
        )
        try:
            deliveries = [received.get(timeout=TIMEOUT_SECONDS) for _ in range(MESSAGE_COUNT)]
        finally:
            consumer.close()
        for body, offset in deliveries:
            logger.info("%s has offset %d", body, offset)
        seen = [offset for _, offset in deliveries]
        assert seen == [INITIAL_OFFSET + index for index in range(MESSAGE_COUNT)], seen

        connection.management().queue(name).delete()
        logger.info("deleted the stream %r", name)
    finally:
        connection.close()


if __name__ == "__main__":
    stream_initial_offset()
