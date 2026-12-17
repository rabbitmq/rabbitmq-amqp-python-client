import logging
import random
import time
from datetime import timedelta
from typing import (
    Annotated,
    Any,
    Callable,
    Mapping,
    Optional,
    TypeVar,
    Union,
    cast,
)

import typing_extensions
from packaging import version

from .address_helper import validate_address
from .amqp_consumer_handler import AMQPMessagingHandler
from .consumer import Consumer
from .entities import (
    AbcConsumerOptions,
    OAuth2Options,
    RecoveryConfiguration,
)
from .exceptions import (
    ArgumentOutOfRangeException,
    ValidationCodeException,
)
from .management import Management
from .publisher import Publisher
from .qpid.proton._exceptions import ConnectionException
from .qpid.proton._transport import SSLDomain
from .qpid.proton.utils import BlockingConnection
from .ssl_configuration import (
    CurrentUserStore,
    FriendlyName,
    LocalMachineStore,
    PKCS12Store,
    PosixSslConfigurationContext,
    Unambiguous,
    WinSslConfigurationContext,
)

logger = logging.getLogger(__name__)

MT = TypeVar("MT")
CB = Annotated[Callable[[MT], None], "Message callback type"]


class Connection:
    """
    Main connection class for interacting with RabbitMQ via AMQP 1.0 protocol.

    This class manages the connection to RabbitMQ and provides factory methods for
    creating publishers, consumers, and management interfaces. It supports both
    single-node and multi-node configurations, as well as SSL/TLS connections.

    """

    def __init__(
        self,
        # single-node mode
        uri: Optional[str] = None,
        # multi-node mode
        uris: Optional[list[str]] = None,
        ssl_context: Union[
            PosixSslConfigurationContext, WinSslConfigurationContext, None
        ] = None,
        oauth2_options: Optional[OAuth2Options] = None,
        recovery_configuration: RecoveryConfiguration = RecoveryConfiguration(),
    ):
        """
         Initialize a new Connection instance.

         Args:
             uri: Single node connection URI
             uris: List of URIs for multi-node setup
             ssl_context: SSL configuration for secure connections
             reconnect: Ability to automatically reconnect in case of disconnections from the server

        Raises:
             ValueError: If neither uri nor uris is provided
        """
        if uri is not None and uris is not None:
            raise ValueError(
                "Cannot specify both 'uri' and 'uris'. Choose one connection mode."
            )
        if uri is None and uris is None:
            raise ValueError("Must specify either 'uri' or 'uris' for connection.")
        self._addr: Optional[str] = uri
        self._addrs: Optional[list[str]] = uris
        self._conn: BlockingConnection
        self._conf_ssl_context: Union[
            PosixSslConfigurationContext, WinSslConfigurationContext, None
        ] = ssl_context
        self._managements: list[Management] = []
        self._recovery_configuration: RecoveryConfiguration = recovery_configuration
        self._ssl_domain: Optional[SSLDomain] = None
        self._connections = []  # type: ignore
        self._index: int = -1
        self._publishers: list[Publisher] = []
        self._consumers: list[Consumer] = []
        self._oauth2_options = oauth2_options

        # Some recovery_configuration validation
        if recovery_configuration.back_off_reconnect_interval < timedelta(seconds=1):
            raise ValidationCodeException(
                "back_off_reconnect_interval must be > 1 second"
            )

        if recovery_configuration.MaxReconnectAttempts < 1:
            raise ValidationCodeException("MaxReconnectAttempts must be at least 1")

    def _set_environment_connection_list(self, connections: []):  # type: ignore
        self._connections = connections

    def _open_connections(self, reconnect_handlers: bool = False) -> None:

        logger.debug("inside connection._open_connections creating connection")

        self._create_connection()

        if reconnect_handlers is True:
            logger.debug("reconnecting managements, publishers and consumers handlers")
            for i, management in enumerate(self._managements):
                # Update the broken connection and sender in the management
                self._managements[i]._update_connection(self._conn)

            for i, publisher in enumerate(self._publishers):
                # Update the broken connection and sender in the publisher
                self._publishers[i]._update_connection(self._conn)

            for i, consumer in enumerate(self._consumers):
                # Update the broken connection and sender in the consumer
                self._consumers[i]._update_connection(self._conn)

    def _create_connection(self) -> None:

        self._user = None
        self._password = None
        self._mechs = None

        if self._oauth2_options is not None:
            # To investigate: normally in case of oauth user should be "" but the internal library gives error
            self._user = "no"
            self._password = self._oauth2_options.token
            self._mechs = "PLAIN"

        if self._recovery_configuration.active_recovery is False:
            self._conn = BlockingConnection(
                url=self._addr,
                urls=self._addrs,
                oauth2_options=self._oauth2_options,
                ssl_domain=self._ssl_domain,
                allowed_mechs=self._mechs,
                user=self._user,
                password=self._password,
            )
        else:
            self._conn = BlockingConnection(
                url=self._addr,
                urls=self._addrs,
                oauth2_options=self._oauth2_options,
                ssl_domain=self._ssl_domain,
                on_disconnection_handler=self._on_disconnection,
                allowed_mechs=self._mechs,
                user=self._user,
                password=self._password,
            )

        self._validate_server_properties()

    def _validate_server_properties(self) -> None:
        """
        Validate the server properties returned in the connection handshake.

        Checks that the server is RabbitMQ and the version is >= 4.0.0.

        Raises:
            ValidationCodeException: If server is not RabbitMQ or version < 4.0.0
        """
        if self._conn is None or self._conn.conn is None:
            raise ValidationCodeException("Connection not established")

        remote_props = self._conn.conn.remote_properties
        if remote_props is None:
            raise ValidationCodeException("No remote properties received from server")

        props = cast(Mapping[str, Any], remote_props)
        # Check if server is RabbitMQ
        product = props.get("product")
        if product != "RabbitMQ":
            raise ValidationCodeException(
                f"Connection to non-RabbitMQ server detected. "
                f"Expected 'RabbitMQ', got '{product}'"
            )

        # Check server version is >= 4.0.0
        server_version = props.get("version")
        if server_version is None:
            raise ValidationCodeException("Server version not provided")

        try:
            if version.parse(str(server_version)) < version.parse("4.0.0"):
                raise ValidationCodeException(
                    f"The AMQP client library requires RabbitMQ 4.0.0 or higher. "
                    f"Server version: {server_version}"
                )
        except Exception as e:
            raise ValidationCodeException(
                f"Failed to parse server version '{server_version}': {e}"
            )

        logger.debug(f"Connected to RabbitMQ server version {server_version}")

    def _is_server_version_gte(self, target_version: str) -> bool:
        """
        Check if the server version is greater than or equal to version.

        This is an internal method that can be used to conditionally enable
        features that require RabbitMQ version or higher.

        Returns:
            bool: True if server version >= version, False otherwise

        Raises:
            ValidationCodeException: If connection is not established or
                                   remote properties are not available
        """
        if self._conn is None or self._conn.conn is None:
            raise ValidationCodeException("Connection not established")

        remote_props = self._conn.conn.remote_properties
        if remote_props is None:
            raise ValidationCodeException("No remote properties received from server")

        props = cast(Mapping[str, Any], remote_props)
        server_version = props.get("version")
        if server_version is None:
            raise ValidationCodeException("Server version not provided")

        try:
            srv = version.parse(str(server_version))
            trg = version.parse(target_version)
            # compare the version even if it contains pre-release or build metadata
            return (
                version.parse("{}.{}.{}".format(srv.major, srv.minor, srv.micro)) >= trg
            )
        except Exception as e:
            raise ValidationCodeException(
                f"Failed to parse server version '{server_version}': {e}"
            )

    def dial(self) -> None:
        """
        Establish a connection to the AMQP server.

        Configures SSL if specified and establishes the connection using the
        provided URI(s). Also initializes the management interface.
        """
        logger.debug("Establishing a connection to the amqp server")
        if self._conf_ssl_context is not None:
            logger.debug("Enabling SSL")

            self._ssl_domain = SSLDomain(SSLDomain.MODE_CLIENT)
            assert self._ssl_domain

            if isinstance(self._conf_ssl_context, PosixSslConfigurationContext):
                ca_cert = self._conf_ssl_context.ca_cert
            elif isinstance(self._conf_ssl_context, WinSslConfigurationContext):
                ca_cert = self._win_store_to_cert(self._conf_ssl_context.ca_store)
            else:
                typing_extensions.assert_never(self._conf_ssl_context)
            self._ssl_domain.set_trusted_ca_db(ca_cert)
            self._ssl_domain.set_peer_authentication(
                SSLDomain.VERIFY_PEER_NAME, ca_cert
            )

            # for mutual authentication
            if self._conf_ssl_context.client_cert is not None:
                logger.debug("Enabling mutual authentication as well")

                if isinstance(self._conf_ssl_context, PosixSslConfigurationContext):
                    client_cert = self._conf_ssl_context.client_cert.client_cert
                    client_key = self._conf_ssl_context.client_cert.client_key
                    password = self._conf_ssl_context.client_cert.password
                elif isinstance(self._conf_ssl_context, WinSslConfigurationContext):
                    client_cert = self._win_store_to_cert(
                        self._conf_ssl_context.client_cert.store
                    )
                    disambiguation_method = (
                        self._conf_ssl_context.client_cert.disambiguation_method
                    )
                    if isinstance(disambiguation_method, Unambiguous):
                        client_key = None
                    elif isinstance(disambiguation_method, FriendlyName):
                        client_key = disambiguation_method.name
                    else:
                        typing_extensions.assert_never(disambiguation_method)

                    password = self._conf_ssl_context.client_cert.password
                else:
                    typing_extensions.assert_never(self._conf_ssl_context)

                self._ssl_domain.set_credentials(
                    client_cert,
                    client_key or "",
                    password,
                )

        self._open_connections()
        logger.debug("Connection to the server established")

    def _win_store_to_cert(
        self, store: Union[LocalMachineStore, CurrentUserStore, PKCS12Store]
    ) -> str:
        if isinstance(store, LocalMachineStore):
            ca_cert = f"lmss:{store.name}"
        elif isinstance(store, CurrentUserStore):
            ca_cert = f"ss:{store.name}"
        elif isinstance(store, PKCS12Store):
            ca_cert = store.path
        else:
            typing_extensions.assert_never(store)
        return ca_cert

    def management(self) -> Management:
        """
        Get the management interface for this connection.

        Returns:
            Management: The management interface for performing administrative tasks
        """
        if len(self._managements) == 0:
            management = Management(self._conn)
            management.open()
            management._set_managements_list(self._managements)
            self._managements.append(management)

        return self._managements[0]

    # closes the connection to the AMQP 1.0 server.
    def close(self) -> None:
        """
        Close the connection to the AMQP 1.0 server.

        Closes the underlying connection and removes it from the connection list.
        """
        logger.debug("Closing connection")
        link_close_failed = False
        try:
            try:
                for publisher in self._publishers[:]:
                    publisher.close()
                for consumer in self._consumers[:]:
                    consumer.close()
            except BaseException:
                link_close_failed = True
                raise
            finally:
                # _conn is only set once dial() has connected.
                if hasattr(self, "_conn"):
                    try:
                        self._conn.close()
                    except Exception:
                        if not link_close_failed:
                            raise
                        logger.exception(
                            "Error closing transport after link close failed"
                        )
        except Exception as e:
            logger.error(f"Error closing connection: {e}")
            raise

        finally:
            if self in self._connections:
                self._connections.remove(self)

    def publisher(self, destination: str = "") -> Publisher:
        """
        Create a new publisher instance.

        Args:
            destination: Optional default destination for published messages

        Returns:
            Publisher: A new publisher instance

        Raises:
            ArgumentOutOfRangeException: If destination address format is invalid
        """
        if destination != "":
            if not validate_address(destination):
                raise ArgumentOutOfRangeException(
                    "destination address must start with /queues or /exchanges"
                )
        publisher = Publisher(self._conn, destination)
        publisher._set_publishers_list(self._publishers)
        self._publishers.append(publisher)
        return publisher

    def consumer(
        self,
        destination: Optional[str] = None,
        message_handler: Optional[AMQPMessagingHandler] = None,
        consumer_options: Optional[AbcConsumerOptions] = None,
        credit: Optional[int] = None,
    ) -> Consumer:
        """
        Create a new consumer instance.

        Args:
            destination: Optional The address to consume from
            message_handler: Optional handler for processing messages
            consumer_options: Optional configuration for queue consumption. Each queue has its own consumer options.
            credit: Optional credit value for flow control

        Returns:
            Consumer: A new consumer instance

        Raises:
            ArgumentOutOfRangeException: If destination address format is invalid.
            Only applies if not using Direct Reply-to.
            The server will provide the queue name in that case.
        """
        if destination is not None and not validate_address(destination):
            raise ArgumentOutOfRangeException(
                "destination address must start with /queues or /exchanges"
            )
        if consumer_options is not None:
            consumer_options.validate(
                {
                    "4.0.0": self._is_server_version_gte("4.0.0"),
                    "4.1.0": self._is_server_version_gte("4.1.0"),
                    "4.2.0": self._is_server_version_gte("4.2.0"),
                    "4.3.0": self._is_server_version_gte("4.3.0"),
                }
            )
        consumer = Consumer(
            self._conn, destination, message_handler, consumer_options, credit
        )
        self._consumers.append(consumer)
        return consumer

    def _on_disconnection(self, *_args: Any) -> None:

        logger.debug("_on_disconnection: disconnection detected")
        if self in self._connections:
            self._connections.remove(self)

        base_delay = self._recovery_configuration.back_off_reconnect_interval
        max_delay = timedelta(minutes=1)
        closed_connection = self._conn

        for attempt in range(self._recovery_configuration.MaxReconnectAttempts):

            logger.debug("attempting a reconnection")
            jitter = timedelta(milliseconds=random.randint(0, 500))
            delay = base_delay + jitter

            if delay > max_delay:
                delay = max_delay

            time.sleep(delay.total_seconds())

            try:
                self._open_connections(reconnect_handlers=True)
                self._connections.append(self)

            except ConnectionException as e:
                base_delay *= 2
                logger.error(
                    "Reconnection attempt failed",
                    "attempt",
                    attempt,
                    "error",
                    str(e),
                )
                # maximum attempts reached without establishing a connection
                if attempt == self._recovery_configuration.MaxReconnectAttempts - 1:
                    logger.error("Not able to reconnect")
                    raise ConnectionException
                else:
                    continue

            # connection established
            else:
                logger.debug("reconnected successful")
                # the broker closed the previous connection and nothing else will close its socket
                closed_connection.release_socket()
                return

    @property
    def active_producers(self) -> int:
        """Returns the number of active publishers"""
        return len(self._publishers)

    @property
    def active_consumers(self) -> int:
        """Returns the number of active consumers"""
        return len(self._consumers)

    def refresh_token(self, token: str) -> None:
        """
        Refresh the oauth token

        Args:
            token: the oauth token to refresh

        Raises:
            ValidationCodeException: If oauth is not enabled
        """

        if self._oauth2_options is None:
            raise ValidationCodeException("the connection is not oauth enabled")

        management = self.management()
        management.refresh_token(token)

        # update credentials (for reconnection)
        self._user = "no"
        self._password = self._oauth2_options.token
