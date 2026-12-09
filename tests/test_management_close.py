from unittest.mock import MagicMock

import pytest

from rabbitmq_amqp_python_client import Connection
from rabbitmq_amqp_python_client.asyncio import (
    AsyncConnection,
)


def test_management_close_unregisters_and_recreates_on_next_call() -> None:
    connection = Connection(uri="amqp://guest:guest@localhost:5672/")
    connection._conn = MagicMock()

    first = connection.management()
    assert connection._managements == [first]
    assert first._sender is not None
    assert first._receiver is not None

    first.close()

    assert first._sender is None
    assert first._receiver is None
    assert connection._managements == []

    second = connection.management()
    assert second is not first
    assert second._sender is not None
    assert second._receiver is not None
    assert connection._managements == [second]


def test_management_close_clears_state_when_sender_close_fails() -> None:
    connection = Connection(uri="amqp://guest:guest@localhost:5672/")
    transport = MagicMock()
    transport.create_sender.return_value.close.side_effect = RuntimeError(
        "sender close failed"
    )
    connection._conn = transport

    management = connection.management()

    with pytest.raises(RuntimeError, match="sender close failed"):
        management.close()

    assert management._sender is None
    assert connection._managements == []


@pytest.mark.asyncio
async def test_async_management_close_unregisters_from_underlying_connection() -> None:
    async_connection = AsyncConnection(uri="amqp://guest:guest@localhost:5672/")
    async_connection._connection._conn = MagicMock()

    async with await async_connection.management() as first:
        assert async_connection._async_managements == [first]
        assert async_connection._connection._managements == [first._management]

    assert async_connection._async_managements == []
    assert async_connection._connection._managements == []
    assert first._management._sender is None
    assert first._management._receiver is None

    async with await async_connection.management() as second:
        assert second is not first
        assert async_connection._async_managements == [second]
        assert async_connection._connection._managements == [second._management]

    assert async_connection._async_managements == []
    assert async_connection._connection._managements == []
