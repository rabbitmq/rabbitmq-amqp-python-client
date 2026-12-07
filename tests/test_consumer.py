import time
from datetime import datetime
from typing import Optional, Union
from unittest.mock import Mock

import pytest

from rabbitmq_amqp_python_client import (
    AddressHelper,
    AMQPMessagingHandler,
    ArgumentOutOfRangeException,
    Connection,
    Environment,
    Event,
    Message,
    OffsetSpecification,
    QuorumQueueSpecification,
    StreamConsumerOptions,
    StreamSpecification,
)
from rabbitmq_amqp_python_client.consumer import Consumer
from rabbitmq_amqp_python_client.qpid.proton import symbol
from rabbitmq_amqp_python_client.utils import Converter

from .conftest import (
    ConsumerTestException,
    MyMessageHandlerAccept,
    MyMessageHandlerDiscard,
    MyMessageHandlerNoack,
    MyMessageHandlerRequeue,
    MyMessageHandlerRequeueWithInvalidAnnotations,
)
from .utils import (
    cleanup_dead_lettering,
    publish_messages,
    setup_dead_lettering,
)


def test_update_connection_creates_one_receiver() -> None:
    consumer = Consumer.__new__(Consumer)
    consumer._consumer_options = None
    consumer._handler = Mock()
    consumer._credit = 10
    consumer._addr = "/queues/test"
    consumer._receiver = Mock()
    consumer._conn = Mock()

    new_connection = Mock()
    consumer._update_connection(new_connection)

    new_connection.create_receiver.assert_called_once()


@pytest.mark.parametrize(
    "received_offset, expected_spec",
    [(None, "next"), (0, 0), (42, 42)],
)
def test_update_connection_stream_resumes_from_last_offset(
    received_offset: Optional[int], expected_spec: Union[str, int]
) -> None:
    handler = AMQPMessagingHandler()
    if received_offset is not None:
        event = Mock()
        event.message.annotations = {"x-stream-offset": received_offset}
        handler.on_message(event)

    options = StreamConsumerOptions(offset_specification=OffsetSpecification.next)
    consumer = Consumer.__new__(Consumer)
    consumer._consumer_options = options
    consumer._handler = handler
    consumer._credit = None
    consumer._addr = "/queues/test"

    new_connection = Mock()
    consumer._update_connection(new_connection)

    new_connection.create_receiver.assert_called_once()
    spec = options.filter_set()[symbol("rabbitmq:stream-offset-spec")]
    assert spec.value == expected_spec


def test_consumer_invalid_destination(connection: Connection) -> None:

    queue_name = "test-queue-sync-invalid-accept"
    raised = False
    consumer = None
    try:
        consumer = connection.consumer("/invalid-destination/" + queue_name)
    except ArgumentOutOfRangeException:
        raised = True
    except Exception:
        raised = False

    if consumer is not None:
        consumer.close()

    assert raised is True


def test_consumer_async_queue_accept(
    connection: Connection, environment: Environment
) -> None:

    messages_to_send = 1000

    queue_name = "test-queue-async-accept"

    management = connection.management()

    management.declare_queue(QuorumQueueSpecification(name=queue_name))

    addr_queue = AddressHelper.queue_address(queue_name)

    publish_messages(connection, messages_to_send, queue_name)

    # we closed the connection so we need to open a new one
    connection_consumer = environment.connection()
    connection_consumer.dial()
    consumer = connection_consumer.consumer(
        addr_queue, message_handler=MyMessageHandlerAccept()
    )

    try:
        consumer.run()
    # ack to terminate the consumer
    except ConsumerTestException:
        pass

    consumer.close()

    message_count = management.purge_queue(queue_name)

    management.delete_queue(queue_name)

    management.close()

    assert message_count == 0


def test_consumer_async_queue_no_ack(
    connection: Connection, environment: Environment
) -> None:

    messages_to_send = 1000

    queue_name = "test-queue-async-no-ack"

    management = connection.management()

    management.declare_queue(QuorumQueueSpecification(name=queue_name))

    addr_queue = AddressHelper.queue_address(queue_name)

    publish_messages(connection, messages_to_send, queue_name)

    # we closed the connection so we need to open a new one
    connection_consumer = environment.connection()
    connection_consumer.dial()

    consumer = connection_consumer.consumer(
        addr_queue, message_handler=MyMessageHandlerNoack()
    )

    try:
        consumer.run()
    # ack to terminate the consumer
    except ConsumerTestException:
        pass

    consumer.close()

    message_count = management.purge_queue(queue_name)

    management.delete_queue(queue_name)

    management.close()

    assert message_count > 0


def test_consumer_async_queue_with_discard(
    connection: Connection, environment: Environment
) -> None:
    messages_to_send = 1000

    queue_dead_lettering = "queue-dead-letter"
    queue_name = "test-queue-async-discard"
    exchange_dead_lettering = "exchange-dead-letter"
    binding_key = "key-dead-letter"

    management = connection.management()

    # configuring dead lettering
    bind_path = setup_dead_lettering(management)
    addr_queue = AddressHelper.queue_address(queue_name)

    management.declare_queue(
        QuorumQueueSpecification(
            name=queue_name,
            dead_letter_exchange=exchange_dead_lettering,
            dead_letter_routing_key=binding_key,
        )
    )

    publish_messages(connection, messages_to_send, queue_name)

    # we closed the connection so we need to open a new one
    connection_consumer = environment.connection()
    connection_consumer.dial()

    consumer = connection_consumer.consumer(
        addr_queue, message_handler=MyMessageHandlerDiscard()
    )

    try:
        consumer.run()
    # ack to terminate the consumer
    except ConsumerTestException:
        pass

    consumer.close()

    message_count = management.purge_queue(queue_name)

    management.delete_queue(queue_name)

    message_count_dead_lettering = management.purge_queue(queue_dead_lettering)

    cleanup_dead_lettering(management, bind_path)

    management.close()

    assert message_count == 0
    # check dead letter queue
    assert message_count_dead_lettering == messages_to_send


def test_consumer_async_queue_with_requeue(
    connection: Connection, environment: Environment
) -> None:
    messages_to_send = 1000

    queue_name = "test-queue-async-requeue"

    management = connection.management()

    management.declare_queue(QuorumQueueSpecification(name=queue_name))

    addr_queue = AddressHelper.queue_address(queue_name)

    publish_messages(connection, messages_to_send, queue_name)

    # we closed the connection so we need to open a new one
    connection_consumer = environment.connection()
    connection_consumer.dial()

    consumer = connection_consumer.consumer(
        addr_queue, message_handler=MyMessageHandlerRequeue()
    )

    try:
        consumer.run()
    # ack to terminate the consumer
    except ConsumerTestException:
        pass

    consumer.close()

    message_count = management.purge_queue(queue_name)

    management.delete_queue(queue_name)
    management.close()

    assert message_count > 0


def test_consumer_async_queue_with_requeue_with_invalid_annotations(
    connection: Connection,
    environment: Environment,
) -> None:
    messages_to_send = 1000
    test_failure = True

    queue_name = "test-queue-async-requeue"

    management = connection.management()

    management.declare_queue(QuorumQueueSpecification(name=queue_name))

    addr_queue = AddressHelper.queue_address(queue_name)

    publish_messages(connection, messages_to_send, queue_name)

    # we closed the connection so we need to open a new one
    connection_consumer = environment.connection()
    connection_consumer.dial()

    try:
        consumer = connection_consumer.consumer(
            addr_queue, message_handler=MyMessageHandlerRequeueWithInvalidAnnotations()
        )

        consumer.run()
    # ack to terminate the consumer
    except ConsumerTestException:
        pass

    except ArgumentOutOfRangeException:
        test_failure = False

    consumer.close()

    management.delete_queue(queue_name)
    management.close()

    assert test_failure is False


class MyMessageHandlerDatetimeOffset(AMQPMessagingHandler):
    def __init__(self, expected_prefix: str, expected_count: int):
        super().__init__()
        self._received = 0
        self._expected_prefix = expected_prefix
        self._expected_count = expected_count

    def on_message(self, event: Event):
        message_body = Converter.bytes_to_string(event.message.body)
        # Verify that we only receive messages with the expected prefix
        assert message_body.startswith(self._expected_prefix), (
            f"Expected message to start with '{self._expected_prefix}', "
            f"but got '{message_body}'"
        )
        self.delivery_context.accept(event)
        self._received = self._received + 1
        if self._received == self._expected_count:
            raise ConsumerTestException("consumed")


def test_stream_consumer_offset_datetime(
    connection: Connection, environment: Environment
) -> None:
    """
    Test that StreamConsumerOptions with offset_specification=datetime.now()
    only consumes messages published after the specified datetime.
    """
    consumer = None
    stream_name = "test-stream-consumer-datetime-offset"
    messages_before = 10
    messages_after = 10

    queue_specification = StreamSpecification(name=stream_name)
    management = connection.management()
    management.declare_queue(queue_specification)

    addr_queue = AddressHelper.queue_address(stream_name)

    # Publish first set of messages
    publisher = connection.publisher(addr_queue)
    for i in range(messages_before):
        publisher.publish(
            Message(
                body=Converter.string_to_bytes(f"Before datetime: {i}"),
            )
        )
    publisher.close()

    # Wait a bit to ensure timestamp difference
    time.sleep(2)

    # Capture the datetime - consumer should only receive messages after this
    starting_from_here = datetime.now()

    # Wait a tiny bit to ensure messages are published after the datetime
    time.sleep(0.1)

    # Publish second set of messages after the datetime
    publisher = connection.publisher(addr_queue)
    for i in range(messages_after):
        publisher.publish(
            Message(
                body=Converter.string_to_bytes(f"After datetime: {i}"),
            )
        )
    publisher.close()

    try:
        connection_consumer = environment.connection()
        connection_consumer.dial()
        consumer = connection_consumer.consumer(
            addr_queue,
            message_handler=MyMessageHandlerDatetimeOffset(
                expected_prefix="After datetime:", expected_count=messages_after
            ),
            consumer_options=StreamConsumerOptions(
                offset_specification=starting_from_here
            ),
        )

        consumer.run()
    except ConsumerTestException:
        pass
    finally:
        if consumer is not None:
            consumer.close()
        management.delete_queue(stream_name)
        management.close()


def test_stream_consumer_offset_datetime_mixed_messages(
    connection: Connection, environment: Environment
) -> None:
    """
    Test that StreamConsumerOptions with offset_specification=datetime.now()
    correctly filters messages when messages are published both before and after.
    """
    consumer = None
    stream_name = "test-stream-consumer-datetime-offset-mixed"
    messages_before = 5
    messages_after = 5

    queue_specification = StreamSpecification(name=stream_name)
    management = connection.management()
    management.declare_queue(queue_specification)

    addr_queue = AddressHelper.queue_address(stream_name)

    # Publish first batch
    publisher = connection.publisher(addr_queue)
    for i in range(messages_before):
        publisher.publish(
            Message(
                body=Converter.string_to_bytes(f"Batch1: {i}"),
            )
        )
    publisher.close()

    # Wait and capture datetime
    time.sleep(2)
    starting_from_here = datetime.now()
    time.sleep(0.1)

    # Publish second batch after datetime
    publisher = connection.publisher(addr_queue)
    for i in range(messages_after):
        publisher.publish(
            Message(
                body=Converter.string_to_bytes(f"Batch2: {i}"),
            )
        )
    publisher.close()

    # Publish a third batch after the datetime (should be consumed)
    time.sleep(0.1)
    publisher = connection.publisher(addr_queue)
    for i in range(3):
        publisher.publish(
            Message(
                body=Converter.string_to_bytes(f"Batch3: {i}"),
            )
        )
    publisher.close()

    try:
        connection_consumer = environment.connection()
        connection_consumer.dial()
        consumer = connection_consumer.consumer(
            addr_queue,
            message_handler=MyMessageHandlerDatetimeOffset(
                expected_prefix="Batch", expected_count=messages_after + 3
            ),
            consumer_options=StreamConsumerOptions(
                offset_specification=starting_from_here
            ),
        )

        consumer.run()
    except ConsumerTestException:
        pass
    finally:
        if consumer is not None:
            consumer.close()
        management.delete_queue(stream_name)
        management.close()
