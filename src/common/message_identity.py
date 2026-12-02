import hashlib
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

MESSAGE_ID_VERSION = "m1"
SEQUENCED_MESSAGE_ID_VERSION = "m2"
RESULT_ID_VERSION = "r1"
_SEQUENCED_MESSAGE_ID = re.compile(
    rf"^{SEQUENCED_MESSAGE_ID_VERSION}:([0-9a-f]{{64}}):([0-9a-f]{{16}}):([0-9a-f]{{16}})$"
)


@dataclass(frozen=True)
class MessageSequence:
    stream: str
    first: int
    last: int

    def __post_init__(self) -> None:
        if not self.stream or self.first < 0 or self.last < self.first:
            raise ValueError("invalid message sequence")


def _require_nonempty_string(value: str, field: str) -> None:
    if not isinstance(value, str) or not value:
        raise ValueError(f"{field} must be a nonempty string")


def _canonical_digest(domain: str, fields: Mapping[str, Any]) -> str:
    if not isinstance(fields, Mapping):
        raise ValueError("identity fields must be a mapping")
    if any(not isinstance(key, str) for key in fields):
        raise ValueError("identity field names must be strings")

    try:
        canonical = json.dumps(
            fields,
            ensure_ascii=False,
            allow_nan=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    except (TypeError, ValueError) as error:
        raise ValueError("identity fields must contain valid JSON values") from error

    digest = hashlib.sha256(canonical).hexdigest()
    return f"{domain}:{digest}"


def build_message_id(
    *,
    execution_id: str,
    producer_id: str,
    operation: str,
    identity: Mapping[str, Any],
) -> str:
    """Build the stable ID of one logical internal message."""
    _require_nonempty_string(execution_id, "execution_id")
    _require_nonempty_string(producer_id, "producer_id")
    _require_nonempty_string(operation, "operation")

    return _canonical_digest(
        MESSAGE_ID_VERSION,
        {
            "execution_id": execution_id,
            "identity": dict(identity),
            "operation": operation,
            "producer_id": producer_id,
        },
    )


def build_sequenced_message_id(
    *,
    execution_id: str,
    producer_id: str,
    operation: str,
    first: int,
    last: int | None = None,
    identity: Mapping[str, Any] | None = None,
) -> str:
    """Identify one contiguous portion of a logical message stream.

    The digest identifies the stream and the numeric suffix identifies the
    covered input range. Receivers can therefore replace an unbounded set of
    IDs with a cumulative frontier plus a bounded out-of-order window.
    """
    _require_nonempty_string(execution_id, "execution_id")
    _require_nonempty_string(producer_id, "producer_id")
    _require_nonempty_string(operation, "operation")
    if type(first) is not int or first < 0:
        raise ValueError("first must be a nonnegative integer")
    last = first if last is None else last
    if type(last) is not int or last < first:
        raise ValueError("last must be an integer greater than or equal to first")
    stream_id = _canonical_digest(
        SEQUENCED_MESSAGE_ID_VERSION,
        {
            "execution_id": execution_id,
            "identity": {} if identity is None else dict(identity),
            "operation": operation,
            "producer_id": producer_id,
        },
    ).split(":", 1)[1]
    if last >= 2**64:
        raise ValueError("sequenced message range exceeds 64 bits")
    return f"{SEQUENCED_MESSAGE_ID_VERSION}:{stream_id}:{first:016x}:{last:016x}"


def parse_message_sequence(message_id: str) -> MessageSequence | None:
    if not isinstance(message_id, str):
        return None
    match = _SEQUENCED_MESSAGE_ID.fullmatch(message_id)
    if match is None:
        return None
    first, last = int(match[2], 16), int(match[3], 16)
    if last < first:
        raise ValueError("sequenced message ID has an inverted range")
    return MessageSequence(match[1], first, last)


def build_result_id(
    *,
    execution_id: str,
    query_id: int,
    result_kind: str,
    identity: Mapping[str, Any],
) -> str:
    """Build the stable ID of one client-observable result or query end."""
    _require_nonempty_string(execution_id, "execution_id")
    if type(query_id) is not int or not 1 <= query_id <= 5:
        raise ValueError("query_id must be an integer from 1 through 5")
    _require_nonempty_string(result_kind, "result_kind")

    return _canonical_digest(
        RESULT_ID_VERSION,
        {
            "execution_id": execution_id,
            "identity": dict(identity),
            "query_id": query_id,
            "result_kind": result_kind,
        },
    )


def derive_message_id(
    *,
    execution_id: str,
    input_message_id: str,
    producer_id: str,
    operation: str,
    identity: Mapping[str, Any] | None = None,
) -> str:
    """Derive one deterministic output ID from an input message."""
    _require_nonempty_string(input_message_id, "input_message_id")
    input_sequence = parse_message_sequence(input_message_id)
    if input_sequence is not None:
        return build_sequenced_message_id(
            execution_id=execution_id,
            producer_id=producer_id,
            operation=operation,
            first=input_sequence.first,
            last=input_sequence.last,
            identity=identity,
        )

    output_identity = {"input_message_id": input_message_id}
    if identity is not None:
        output_identity.update(identity)
    return build_message_id(
        execution_id=execution_id,
        producer_id=producer_id,
        operation=operation,
        identity=output_identity,
    )


def build_control_message_id(
    *,
    execution_id: str,
    stage: str,
    partition_id: int,
    operation: str = "partition_end",
) -> str:
    """Build a control ID from its meaning, independent of arrival order."""
    if type(partition_id) is not int or partition_id < 0:
        raise ValueError("partition_id must be a nonnegative integer")
    return build_message_id(
        execution_id=execution_id,
        producer_id=stage,
        operation=operation,
        identity={"partition_id": partition_id},
    )


def build_result_message_ids(
    *,
    execution_id: str,
    query_id: int,
    result_kind: str,
    identity: Mapping[str, Any],
    producer_id: str,
) -> tuple[str, str]:
    """Return the client-visible result ID and its internal message ID."""
    result_id = build_result_id(
        execution_id=execution_id,
        query_id=query_id,
        result_kind=result_kind,
        identity=identity,
    )
    message_id = build_message_id(
        execution_id=execution_id,
        producer_id=producer_id,
        operation=result_kind,
        identity={"result_id": result_id},
    )
    return result_id, message_id
