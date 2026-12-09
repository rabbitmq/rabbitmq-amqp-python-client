from unittest.mock import MagicMock, patch

from rabbitmq_amqp_python_client import (
    AsyncConnection,
    Connection,
    Publisher,
)

URI = "amqp://guest:guest@localhost:5672/"


def test_closed_links_are_not_recreated_on_reconnection() -> None:
    connection = Connection(URI)
    connection._conn = MagicMock()
    publisher = connection.publisher("/queues/q")
    consumer = connection.consumer("/queues/q")

    # a mocked sender has no real link state to inspect
    with patch.object(Publisher, "_is_sender_closed", return_value=False):
        publisher.close()
    consumer.close()

    assert connection.active_producers == 0
    assert connection.active_consumers == 0

    connection._conn = MagicMock()
    with patch.object(connection, "_create_connection"):
        connection._open_connections(reconnect_handlers=True)

    connection._conn.create_sender.assert_not_called()
    connection._conn.create_receiver.assert_not_called()


async def test_closed_async_links_are_not_recreated_on_reconnection() -> None:
    connection = AsyncConnection(URI)
    sync_connection = connection._connection
    sync_connection._conn = MagicMock()
    publisher = await connection.publisher("/queues/q")
    consumer = await connection.consumer("/queues/q")

    with patch.object(Publisher, "_is_sender_closed", return_value=False):
        await publisher.close()
    await consumer.close()

    assert sync_connection.active_producers == 0
    assert sync_connection.active_consumers == 0

    sync_connection._conn = MagicMock()
    with patch.object(sync_connection, "_create_connection"):
        sync_connection._open_connections(reconnect_handlers=True)

    sync_connection._conn.create_sender.assert_not_called()
    sync_connection._conn.create_receiver.assert_not_called()
