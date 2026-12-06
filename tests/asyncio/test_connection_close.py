from unittest.mock import AsyncMock, MagicMock

import pytest

from rabbitmq_amqp_python_client import AsyncConnection


async def test_async_connection_close_closes_transport_after_link_failure() -> None:
    connection = AsyncConnection(uri="amqp://guest:guest@localhost:5672/")
    sync_connection = MagicMock()
    connection._connection = sync_connection
    publisher = MagicMock()
    publisher.close = AsyncMock(side_effect=TimeoutError("publisher close timed out"))
    connection._async_publishers.append(publisher)
    remove_callback = MagicMock()
    connection._set_remove_callback(remove_callback)

    with pytest.raises(TimeoutError, match="publisher close timed out"):
        await connection.close()

    sync_connection.close.assert_called_once_with()
    remove_callback.assert_called_once_with(connection)


async def test_async_connection_close_keeps_link_error_if_transport_fails() -> None:
    connection = AsyncConnection(uri="amqp://guest:guest@localhost:5672/")
    sync_connection = MagicMock()
    sync_connection.close.side_effect = RuntimeError("transport close failed")
    connection._connection = sync_connection
    consumer = MagicMock()
    consumer.close = AsyncMock(side_effect=TimeoutError("consumer close timed out"))
    connection._async_consumers.append(consumer)

    with pytest.raises(TimeoutError, match="consumer close timed out"):
        await connection.close()

    sync_connection.close.assert_called_once_with()
