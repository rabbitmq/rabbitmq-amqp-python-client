import logging
from typing import Optional

from .amqp_consumer_handler import AMQPMessagingHandler
from .entities import (
    AbcConsumerOptions,
    ConsumerOptions,
    QuorumConsumerOptions,
    StreamConsumerOptions,
)
from .options import (
    DynamicReceiverOption,
    ReceiverOptionPreSettled,
    ReceiverOptionUnsettled,
    ReceiverOptionUnsettledWithFilters,
)
from .qpid.proton._flow_properties import SAC_CALLBACK_KEY
from .qpid.proton.utils import (
    BlockingConnection,
    BlockingReceiver,
)

logger = logging.getLogger(__name__)


class Consumer:
    """
    A consumer class for receiving messages from RabbitMQ via AMQP 1.0 protocol.

    This class handles the consumption of messages from a specified address in RabbitMQ.
    It supports both standard message consumption and stream-based consumption with
    optional filtering capabilities.

    Attributes:
        _receiver (Optional[BlockingReceiver]): The receiver for consuming messages
        _conn (BlockingConnection): The underlying connection to RabbitMQ
        _addr (str): The address to consume from
        _handler (Optional[MessagingHandler]): Optional message handling callback
        _consumer_options (Optional[StreamConsumerOptions]): Configuration for stream consumption
        _credit (Optional[int]): Flow control credit value
    """

    def __init__(
        self,
        conn: BlockingConnection,
        addr: Optional[str] = None,
        handler: Optional[AMQPMessagingHandler] = None,
        consumer_options: Optional[AbcConsumerOptions] = None,
        credit: Optional[int] = None,
    ):
        """
        Initialize a new Consumer instance.

        Args:
            conn: The blocking connection to use for consuming
            addr: The address to consume from
            handler: Optional message handler for processing received messages
            consumer_options: Optional configuration for stream-based consumption
            credit: Optional credit value for flow control
        """
        self._receiver: Optional[BlockingReceiver] = None
        self._conn = conn
        self._addr = addr
        self._handler = handler
        self._consumer_options = consumer_options
        self._credit = credit
        self._consumers: list[Consumer] = []
        self._open()

    def _open(self) -> None:
        if self._receiver is None:
            logger.debug("Creating Receiver")
            self._register_sac_callback()
            self._receiver = self._create_receiver(self._addr)

    def _update_connection(self, conn: BlockingConnection) -> None:
        addr = ""
        if self._addr is not None:
            addr = self._addr
        credit = 10
        if self._credit is not None:
            credit = self._credit

        self._conn = conn
        if self._consumer_options is None:
            logger.debug("creating new receiver without stream")

            self._receiver = self._conn.create_receiver(
                addr,
                options=ReceiverOptionUnsettled(addr),
                handler=self._handler,
                credit=self._credit,
            )
        elif isinstance(self._consumer_options, StreamConsumerOptions):
            logger.debug("creating new stream receiver")
            # resume from the last received offset; if nothing was received
            # yet, keep the offset specification given by the user
            if (
                isinstance(self._handler, AMQPMessagingHandler)
                and self._handler._offset_received
            ):
                self._consumer_options._offset(self._handler.offset)
            self._receiver = self._conn.create_receiver(
                addr,
                options=ReceiverOptionUnsettledWithFilters(
                    addr, self._consumer_options
                ),
                handler=self._handler,
            )
        elif isinstance(
            self._consumer_options, (QuorumConsumerOptions, ConsumerOptions)
        ):
            self._register_sac_callback()
            self._receiver = self._create_receiver_from_cq_consumer_options(
                addr, credit
            )

    def _set_consumers_list(self, consumers: []) -> None:  # type: ignore
        self._consumers = consumers

    def close(self) -> None:
        """
        Close the consumer connection.

        Closes the receiver if it exists and cleans up resources.
        """
        logger.debug("Closing the receiver")
        self._unregister_sac_callback()
        if self._receiver is not None:
            self._receiver.close()  # type: ignore[no-untyped-call]
            if self in self._consumers:
                self._consumers.remove(self)

    def _register_sac_callback(self) -> None:
        """Register the SAC callback on the transport for QuorumConsumerOptions."""
        if not isinstance(self._consumer_options, QuorumConsumerOptions):
            return
        cb = self._consumer_options.sac_state_handler
        if cb is None:
            return
        try:
            conn = self._conn.conn
            if conn is None:
                return
            transport = conn.transport
            if transport is not None:
                setattr(transport, SAC_CALLBACK_KEY, cb)
                logger.debug("Registered SAC callback on transport")
        except Exception as exc:
            logger.debug("Could not register SAC callback: %s", exc)

    def _unregister_sac_callback(self) -> None:
        """Remove the SAC callback from the transport, if one was registered."""
        try:
            conn = self._conn.conn
            if conn is None:
                return
            transport = conn.transport
            if transport is not None and hasattr(transport, SAC_CALLBACK_KEY):
                delattr(transport, SAC_CALLBACK_KEY)
                logger.debug("Unregistered SAC callback from transport")
        except Exception as exc:
            logger.debug("Could not unregister SAC callback: %s", exc)

    def run(self) -> None:
        """
        Run the consumer in continuous mode.

        Starts the consumer's container to process messages continuously.
        """
        logger.debug("Running the consumer: starting to consume")
        if self._receiver is not None:
            self._receiver.container.run()

    def stop(self) -> None:
        """
        Stop the consumer's continuous processing.

        Stops the consumer's container, halting message processing.
        This should be called to cleanly stop a consumer that was started with run().
        """
        logger.debug("Stopping the consumer: starting to consume")
        if self._receiver is not None:
            self._receiver.container.stop_events()
            self._receiver.container.stop()

    def _create_receiver(self, addr: Optional[str] = None) -> BlockingReceiver:
        credit = 10
        if self._credit is not None:
            credit = self._credit

        if self._consumer_options is not None:
            logger.debug(
                "Creating the receiver, with options: %s",
                type(self._consumer_options).__name__,
            )
        else:
            logger.debug("Creating the receiver, without options")

        # we assume the default is for quorum and classic queues with
        # Unsettled mode
        if self._consumer_options is None:
            return self._conn.create_receiver(
                addr,
                options=ReceiverOptionUnsettled(addr),
                handler=self._handler,
                credit=credit,
            )

        if isinstance(self._consumer_options, StreamConsumerOptions):
            return self._conn.create_receiver(
                addr,
                options=ReceiverOptionUnsettledWithFilters(
                    addr, self._consumer_options
                ),
                handler=self._handler,
            )

        if isinstance(self._consumer_options, QuorumConsumerOptions):
            return self._create_receiver_from_cq_consumer_options(addr, credit)

        if isinstance(self._consumer_options, ConsumerOptions):
            return self._create_receiver_from_cq_consumer_options(addr, credit)

        raise Exception(
            "Receiver is not initialized. No valid consumer options provided."
        )

    def _create_receiver_from_cq_consumer_options(
        self, addr: Optional[str], credit: int
    ) -> BlockingReceiver:

        if self._consumer_options is None:
            raise Exception(
                "Consumer options must be provided for CQ receiver creation."
            )

        if self._consumer_options.pre_settled():
            logger.debug("Creating receiver with pre-settled deliveries")
            return self._conn.create_receiver(
                addr,
                options=ReceiverOptionPreSettled(addr),
                handler=self._handler,
                credit=credit,
            )

        if self._consumer_options.direct_reply_to():
            logger.debug("Creating receiver for direct-reply-to queue")
            return self._conn.create_receiver(
                addr,
                options=DynamicReceiverOption(),
                handler=self._handler,
                credit=credit,
            )

        logger.debug("Creating receiver for CQ queue with default unsettled deliveries")
        return self._conn.create_receiver(
            addr,
            options=ReceiverOptionUnsettled(addr),
            handler=self._handler,
            credit=credit,
        )

    @property
    def address(self) -> Optional[str]:
        if self._receiver is not None:
            return self._receiver.link.remote_source.address
        else:
            raise Exception("Receiver is not initialized")

    @property
    def handler(self) -> Optional[AMQPMessagingHandler]:
        return self._handler
