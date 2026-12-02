"""Deferring a message with ``context.defer(...)`` (deferral token, step_170).

Requires RabbitMQ 4.4+ and a quorum queue. Run against a local broker::

    PYTHONPATH=. .venv/bin/python docs/examples/defer_example.py

``defer`` sets ``x-opt-delivery-time`` (now + delay) and ``x-opt-deferral-token``
on the requeued message, which comes back after the delay carrying the token.
Invalid arguments (empty or > 256 bytes token, delay <= 0) raise
``ValidationError`` before the message is settled; so does a broker older than 4.4.
"""

from __future__ import annotations

import logging
import threading
from datetime import timedelta

from rabbitmq_amqp_python_client import (
    Connection,
    ConnectionParameters,
    Context,
    Message,
    QueueType,
    ValidationError,
)
from rabbitmq_amqp_python_client.constants import DEFERRAL_TOKEN_ANNOTATION

QUEUE_NAME = "qq-defer-queue"
DEFERRAL_TOKEN = "order-42"
DELAY = timedelta(seconds=5)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(name)s: %(message)s")
logger = logging.getLogger("example")


def main() -> None:
    """Publish one message, defer it on the first delivery, accept it on the redelivery."""
    connection = Connection(ConnectionParameters(container_id="qq-defer-example"))
    try:
        connection.management().queue(QUEUE_NAME).type(QueueType.QUORUM).declare()

        publisher = connection.publisher_builder().queue(QUEUE_NAME).build()
        publisher.publish(Message("process me later"))

        done = threading.Event()
        deliveries = 0

        def on_message(context: Context, message: Message) -> None:
            nonlocal deliveries
            deliveries += 1
            if deliveries == 1:
                # Not ready yet: park the message under a token and get it back in DELAY.
                logger.info("received %r, deferring it for %ss", message.body_as_string(), DELAY.total_seconds())
                try:
                    context.defer(DEFERRAL_TOKEN, DELAY)
                    # The absolute-time form is equivalent:
                    # context.defer_until(DEFERRAL_TOKEN, datetime.now(timezone.utc) + DELAY)
                except ValidationError as error:
                    logger.error("%s", error)
                    context.accept()
                    done.set()
            else:
                annotations = message.message_annotations.value if message.message_annotations else {}
                logger.info(
                    "redelivered %r, token: %s", message.body_as_string(), annotations.get(DEFERRAL_TOKEN_ANNOTATION)
                )
                context.accept()
                done.set()

        consumer = connection.consumer_builder().queue(QUEUE_NAME).message_handler(on_message).build()
        done.wait(DELAY.total_seconds() + 30)

        publisher.close()
        consumer.close()
        connection.management().queue(QUEUE_NAME).delete()
    finally:
        connection.close()


if __name__ == "__main__":
    main()
