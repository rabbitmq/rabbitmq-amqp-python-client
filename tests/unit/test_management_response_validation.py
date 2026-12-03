"""Public API: a malformed management reply must raise ``ProtocolError``.

The caller in this file only uses the documented surface — ``Connection``,
``connection.management()``, ``management.queue_info()`` and
``management.queue(...).declare()/purge()`` — so everything below happens
inside the client: frame decode, link pair, correlation engine, response
validation and ``QueueInfo`` parsing.

On ``v2_main`` the response fields are converted with ``int()``, ``.items()``
and ``tuple()`` straight from the decoded body, so the test fails with the
built-in the parser raised (``ValueError``, ``AttributeError`` or
``TypeError``). With the fix every field is validated first and the caller sees
``ProtocolError``, which is part of the ``AMQPError`` hierarchy.

A conforming broker never returns these bodies, so the scripted peer plays the
reply; the client side is untouched.
"""

from __future__ import annotations

import itertools
import threading

import pytest

from rabbitmq_amqp_python_client import AMQPError, ProtocolError
from rabbitmq_amqp_python_client.wire import AmqpValue, Message, Properties, Transfer

#: Session-local handle the client's receiver half is attached with.
RECEIVER_HANDLE = 1

#: Broker-sent delivery-ids; only monotonicity matters.
_delivery_ids = itertools.count(100_000)


def _response(message_id, subject, body):
    """Build a management response echoing ``message_id``."""
    return Message(
        body=AmqpValue(body),
        properties=Properties(subject=subject, correlation_id=message_id),
    )


def _serve_one(broker, subject, body):
    """Answer the next request the client sent with ``subject``/``body``."""
    channel, transfer, payload = broker.wait_for(Transfer)
    assert transfer.settled, "management requests must be pre-settled"
    request = Message.decode(payload)
    broker.send_transfer(
        channel,
        RECEIVER_HANDLE,
        _response(request.properties.message_id, subject, body).encode(),
        delivery_id=next(_delivery_ids),
        settled=True,
    )
    return request


class _Outcome:
    """The result of a call made on a worker thread, re-raised by ``result()``."""

    def __init__(self, call):
        self._value = None
        self._error = None
        self._thread = threading.Thread(target=self._run, args=(call,), daemon=True)
        self._thread.start()

    def _run(self, call):
        try:
            self._value = call()
        except BaseException as error:  # re-raised on the test thread by result()
            self._error = error

    def result(self, timeout=5.0):
        self._thread.join(timeout)
        assert not self._thread.is_alive(), "the management call never returned"
        if self._error is not None:
            raise self._error
        return self._value


def _in_background(call):
    """Run ``call`` on a worker thread so the test can answer its request."""
    return _Outcome(call)


class TestPublicApiResponseValidation:
    """``connection.management()`` never leaks a built-in on a malformed reply."""

    @pytest.mark.parametrize(
        ("body", "field"),
        [
            ({"message_count": "abc"}, "message_count"),
            ({"consumer_count": "abc"}, "consumer_count"),
            ({"arguments": "not-a-map"}, "arguments"),
            ({"replicas": 7}, "replicas"),
        ],
    )
    def test_queue_info(self, connect, body, field):
        broker, connection = connect(broker_kwargs={"initial_credit": 10})
        management = connection.management()

        called = _in_background(lambda: management.queue_info("orders"))
        _serve_one(broker, "200", {"name": "orders", **body})

        with pytest.raises(ProtocolError, match=field) as failure:
            called.result()

        assert isinstance(failure.value, AMQPError)

    def test_queue_declare(self, connect):
        broker, connection = connect(broker_kwargs={"initial_credit": 10})
        management = connection.management()

        called = _in_background(lambda: management.queue("orders").declare())
        _serve_one(broker, "200", {"name": "orders", "message_count": "abc"})

        with pytest.raises(ProtocolError, match="message_count") as failure:
            called.result()

        assert isinstance(failure.value, AMQPError)

    def test_queue_purge(self, connect):
        broker, connection = connect(broker_kwargs={"initial_credit": 10})
        management = connection.management()

        called = _in_background(lambda: management.queue("orders").purge())
        _serve_one(broker, "200", {"message_count": "abc"})

        with pytest.raises(ProtocolError, match="message_count") as failure:
            called.result()

        assert isinstance(failure.value, AMQPError)

    def test_the_link_pair_stays_usable_after_a_malformed_reply(self, connect):
        broker, connection = connect(broker_kwargs={"initial_credit": 10})
        management = connection.management()

        broken = _in_background(lambda: management.queue_info("orders"))
        _serve_one(broker, "200", {"name": "orders", "message_count": "abc"})
        with pytest.raises(ProtocolError, match="message_count"):
            broken.result()

        # A reply the caller could not parse must not poison the link pair.
        healthy = _in_background(lambda: management.queue_info("orders"))
        _serve_one(broker, "200", {"name": "orders", "message_count": 7})
        assert healthy.result().message_count == 7
