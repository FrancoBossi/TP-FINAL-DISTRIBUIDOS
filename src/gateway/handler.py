import logging
import socket
from collections.abc import Callable
from dataclasses import dataclass, field
from functools import partial
from select import select
from threading import Event
from time import monotonic

from common.execution_id import execution_deadline, new_execution_id
from common.message_identity import build_message_id, build_sequenced_message_id
from common.message_protocol.external import (
    QUERY_IDS,
    apply_socket_deadline,
    recv_msg,
    send_msg,
    validate_result,
)
from common.message_protocol.message import (
    AckMessage,
    ArticleMessage,
    ErrorMessage,
    ExecutionCompletedMessage,
    ExecutionFailedMessage,
    ExecutionStartedMessage,
    InputEndMessage,
    Message,
    QueryEndMessage,
    ResultMessage,
    RoutedArticleMessage,
    RoutedInputEndMessage,
)
from gateway.messaging import Acknowledgement, GatewayMessaging

LOG_BATCH_SIZE = 1000
logger = logging.getLogger(__name__)


class UploadDisconnected(EOFError):
    def __init__(self, published: int) -> None:
        super().__init__("Client disconnected after the article was published")
        self.published = published


def routed_input_end(
    execution_id: str,
    reply_queue: str,
    article_count: int,
) -> RoutedInputEndMessage:
    return RoutedInputEndMessage(
        execution_id=execution_id,
        reply_queue=reply_queue,
        message_id=build_message_id(
            execution_id=execution_id,
            producer_id="gateway",
            operation="input_end",
            identity={"article_count": article_count},
        ),
    )


def forward_message(
    client_socket: socket.socket,
    messaging: GatewayMessaging,
    execution_id: str,
    published: int,
    deadline: float | None = None,
) -> tuple[int, bool]:
    input_finished = False
    message = recv_msg(client_socket, deadline=deadline)

    match message:
        case ArticleMessage(article=dict() as article):
            routed = RoutedArticleMessage(
                article=article,
                execution_id=execution_id,
                reply_queue=messaging.result_queue_name,
                message_id=build_sequenced_message_id(
                    execution_id=execution_id,
                    producer_id="gateway",
                    operation="article",
                    first=published,
                ),
            )
        case ArticleMessage():
            raise ValueError("ARTICLE requires an article object")
        case InputEndMessage():
            routed = routed_input_end(
                execution_id,
                messaging.result_queue_name,
                published,
            )
            input_finished = True
        case _:
            raise ValueError("Expected ARTICLE or INPUT_END")

    messaging.publish(routed)

    if not input_finished:
        published += 1

    logger.debug(
        "Execution %s: published %s",
        execution_id,
        routed.type,
    )
    try:
        send_msg(client_socket, AckMessage(), deadline=deadline)
    except TimeoutError:
        raise
    except OSError as error:
        if not input_finished:
            raise UploadDisconnected(published) from error

    if input_finished:
        logger.info(
            "Execution %s: upload complete; %d articles and INPUT_END published",
            execution_id,
            published,
        )
    elif published % LOG_BATCH_SIZE == 0:
        logger.info(
            "Execution %s: %d articles published",
            execution_id,
            published,
        )

    return published, input_finished


def send_error_message(
    client_socket: socket.socket,
    error: Exception,
    execution_id: str,
) -> None:
    try:
        send_msg(client_socket, ErrorMessage(message=str(error)))
    except OSError:
        logger.debug(
            "Execution %s: could not send error to client",
            execution_id,
        )


@dataclass
class ResultForwardingState:
    discard: bool = False
    completed: set[int] = field(default_factory=set)


def validate_execution_result(
    message: Message, execution_id: str, completed: set[int]
) -> int:
    if not isinstance(message, (ResultMessage, QueryEndMessage)):
        raise ValueError("Expected RESULT or QUERY_END")
    if message.execution_id != execution_id:
        raise ValueError("Result belongs to a different execution")
    return validate_result(message, completed)


def deliver_result(
    client_socket: socket.socket,
    message: Message,
    execution_id: str,
    state: ResultForwardingState,
    deadline: float | None = None,
) -> None:
    if state.discard:
        return
    try:
        send_msg(client_socket, message, deadline=deadline)
        if not isinstance(recv_msg(client_socket, deadline=deadline), AckMessage):
            raise ValueError("Expected ACK for result")
    except TimeoutError:
        raise
    except (EOFError, OSError):
        state.discard = True
        logger.info("Execution %s: discarding remaining results", execution_id)


def on_result(
    message: Message,
    ack: Acknowledgement,
    nack: Acknowledgement,
    *,
    client_socket: socket.socket,
    messaging: GatewayMessaging,
    execution_id: str,
    state: ResultForwardingState,
    deadline: float | None = None,
) -> None:
    try:
        query_id = validate_execution_result(message, execution_id, state.completed)
        deliver_result(client_socket, message, execution_id, state, deadline)
    except Exception:
        nack()
        messaging.stop_consuming_results()
        raise

    ack()

    if isinstance(message, QueryEndMessage):
        state.completed.add(query_id)
        logger.info(
            "Execution %s: query %d complete (%d/5)",
            execution_id,
            query_id,
            len(state.completed),
        )

    if state.completed == QUERY_IDS:
        messaging.stop_consuming_results()


def forward_results(
    client_socket: socket.socket,
    messaging: GatewayMessaging,
    execution_id: str,
    deadline: float | None = None,
) -> bool:
    state = ResultForwardingState()

    logger.info(
        "Execution %s: waiting for results on queue %s",
        execution_id,
        messaging.result_queue_name,
    )

    callback = partial(
        on_result,
        client_socket=client_socket,
        messaging=messaging,
        execution_id=execution_id,
        state=state,
        deadline=deadline,
    )

    def check_client() -> None:
        if state.discard:
            messaging.stop_consuming_results()
            return
        apply_socket_deadline(client_socket, deadline)
        readable, _, _ = select([client_socket], [], [], 0)
        if readable:
            try:
                pending = client_socket.recv(1, socket.MSG_PEEK)
            except TimeoutError:
                raise
            except OSError:
                pending = b""
            if pending:
                raise ValueError("Unexpected client data while waiting for results")
            state.discard = True
            messaging.stop_consuming_results()

    messaging.start_consuming_results(callback, on_idle=check_client)

    if state.discard:
        return False
    if state.completed != QUERY_IDS:
        raise EOFError("Results ended before all queries completed")
    return True


def handle_client(
    client_socket: socket.socket,
    messaging_factory: Callable[[str], GatewayMessaging],
    stop_event: Event,
    timeout_seconds: float | None = None,
) -> None:
    deadline = None if timeout_seconds is None else monotonic() + timeout_seconds
    execution_id = new_execution_id(timeout_seconds)
    messaging = None
    published = 0
    input_finished = False
    terminal_cause = "gateway_shutdown"
    completed = False

    logger.info("Execution %s: starting upload", execution_id)

    try:
        messaging = messaging_factory(execution_id)
        if deadline is not None:
            messaging.publish_started(
                ExecutionStartedMessage(
                    execution_id=execution_id,
                    message_id=build_message_id(
                        execution_id=execution_id,
                        producer_id="gateway",
                        operation=ExecutionStartedMessage.type,
                        identity={},
                    ),
                    expires_at=execution_deadline(execution_id),
                )
            )
        logger.debug(
            "Execution %s: messaging connections ready",
            execution_id,
        )

        try:
            while not input_finished:
                if stop_event.is_set():
                    return
                published, input_finished = forward_message(
                    client_socket,
                    messaging,
                    execution_id,
                    published,
                    deadline,
                )
        except TimeoutError:
            raise
        except UploadDisconnected as error:
            published = error.published
            terminal_cause = "client_disconnected"
            messaging.publish(
                routed_input_end(
                    execution_id,
                    messaging.result_queue_name,
                    published,
                )
            )
            logger.info(
                "Execution %s: client disconnected; finishing input",
                execution_id,
            )
            return
        except (EOFError, OSError):
            if stop_event.is_set():
                return
            terminal_cause = "client_disconnected"
            messaging.publish(
                routed_input_end(
                    execution_id,
                    messaging.result_queue_name,
                    published,
                )
            )
            logger.info(
                "Execution %s: client disconnected; finishing input",
                execution_id,
            )
            return

        if not stop_event.is_set():
            completed = forward_results(
                client_socket, messaging, execution_id, deadline
            )
            terminal_cause = (
                "all_queries_acknowledged" if completed else "client_disconnected"
            )
    except Exception as error:
        terminal_cause = (
            "timeout" if isinstance(error, TimeoutError) else "gateway_error"
        )
        logger.exception(
            "Execution %s: failed after %d articles published",
            execution_id,
            published,
        )
        if deadline is not None:
            client_socket.settimeout(0.25)
        send_error_message(
            client_socket,
            error,
            execution_id,
        )
        raise
    finally:
        if messaging is not None:
            message_class = (
                ExecutionCompletedMessage if completed else ExecutionFailedMessage
            )
            try:
                messaging.publish_terminal(
                    message_class(
                        execution_id=execution_id,
                        message_id=build_message_id(
                            execution_id=execution_id,
                            producer_id="gateway",
                            operation=message_class.type,
                            identity={"cause": terminal_cause},
                        ),
                        cause=terminal_cause,
                    )
                )
            except Exception:
                logger.exception(
                    "Execution %s: terminal publication failed", execution_id
                )
                if completed:
                    raise
            finally:
                messaging.close()
            logger.debug(
                "Execution %s: messaging connections closed",
                execution_id,
            )
