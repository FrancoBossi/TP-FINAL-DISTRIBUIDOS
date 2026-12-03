import json
import os
import re
from collections.abc import Iterable, Mapping
from copy import deepcopy
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from common.message_identity import MessageSequence, parse_message_sequence
from common.message_protocol.message import Message

_SAFE_PATH_PART = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")


class PersistenceCorruptionError(RuntimeError):
    """The durable state exists but is not a valid state object."""


class InboxCapacityError(RuntimeError):
    """The fixed receive window cannot accept more out-of-order work."""


def fsync_directory(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


@dataclass(frozen=True)
class PendingOutput:
    destination: str
    message_id: str
    body: str

    @classmethod
    def from_message(cls, destination: str, message: Message) -> "PendingOutput":
        message_id = getattr(message, "message_id", None)
        if not isinstance(message_id, str) or not message_id:
            raise ValueError("outbox message requires a nonempty message_id")
        if not isinstance(destination, str) or not destination:
            raise ValueError("outbox destination must be a nonempty string")
        return cls(
            destination=destination,
            message_id=message_id,
            body=message.serialize().decode("utf-8"),
        )

    def deserialize_message(self) -> Message:
        message = Message.deserialize(self.body.encode("utf-8"))
        if getattr(message, "message_id", None) != self.message_id:
            raise PersistenceCorruptionError(
                "outbox message_id does not match its serialized body"
            )
        return message

    @property
    def key(self) -> tuple[str, str]:
        return self.destination, self.message_id

    def to_record(self) -> dict[str, str]:
        return {
            "destination": self.destination,
            "message_id": self.message_id,
            "body": self.body,
        }

    @classmethod
    def from_record(cls, record: Any) -> "PendingOutput":
        if not isinstance(record, dict) or set(record) != {
            "destination",
            "message_id",
            "body",
        }:
            raise PersistenceCorruptionError("invalid durable outbox entry")
        if any(
            not isinstance(record[field], str) or not record[field] for field in record
        ):
            raise PersistenceCorruptionError("invalid durable outbox entry")
        output = cls(**record)
        output.deserialize_message()
        return output


def _validate_object_keys(value: Any) -> None:
    if isinstance(value, Mapping):
        if any(not isinstance(key, str) for key in value):
            raise ValueError("state object keys must be strings")
        for item in value.values():
            _validate_object_keys(item)
    elif isinstance(value, (list, tuple)):
        for item in value:
            _validate_object_keys(item)


def _validate_path_part(value: str, field: str) -> str:
    if not isinstance(value, str) or not _SAFE_PATH_PART.fullmatch(value):
        raise ValueError(f"{field} contains unsupported path characters")
    return value


class PersistenceLayout:
    """Build isolated state paths for one component partition."""

    def __init__(self, root: str | Path, component: str, partition_id: int) -> None:
        if type(partition_id) is not int or partition_id < 0:
            raise ValueError("partition_id must be a nonnegative integer")
        self.root = Path(root)
        self.component = _validate_path_part(component, "component")
        self.partition_id = partition_id

    def state_path(self, execution_id: str) -> Path:
        execution_id = _validate_path_part(execution_id, "execution_id")
        return (
            self.root
            / self.component
            / f"partition-{self.partition_id}"
            / "executions"
            / execution_id
            / "state.json"
        )

    @property
    def executions_path(self) -> Path:
        return (
            self.root / self.component / f"partition-{self.partition_id}" / "executions"
        )

    def execution_ids(self) -> tuple[str, ...]:
        if not self.executions_path.exists():
            return ()
        execution_ids = []
        for entry in self.executions_path.iterdir():
            if not entry.is_dir() or not any(
                (entry / filename).is_file() for filename in ("state.json", "state.wal")
            ):
                continue
            try:
                execution_ids.append(_validate_path_part(entry.name, "execution_id"))
            except ValueError as error:
                raise PersistenceCorruptionError(
                    f"Invalid execution state directory {entry}"
                ) from error
        return tuple(sorted(execution_ids))


class AtomicJsonStore:
    """Persist one JSON object through fsync and atomic replacement."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self._temporary_path = self.path.with_name(f".{self.path.name}.tmp")

    def load(self) -> dict[str, Any] | None:
        self._discard_incomplete_write()
        if not self.path.exists():
            return None

        try:
            with self.path.open("r", encoding="utf-8") as state_file:
                state = json.load(state_file)
        except (OSError, UnicodeError, json.JSONDecodeError) as error:
            raise PersistenceCorruptionError(
                f"Cannot read durable state from {self.path}"
            ) from error

        if not isinstance(state, dict):
            raise PersistenceCorruptionError(
                f"Durable state in {self.path} must be a JSON object"
            )
        return state

    def save(self, state: Mapping[str, Any]) -> None:
        if not isinstance(state, Mapping):
            raise ValueError("state must be a mapping")
        _validate_object_keys(state)
        try:
            encoded = json.dumps(
                dict(state),
                ensure_ascii=False,
                allow_nan=False,
                sort_keys=True,
                separators=(",", ":"),
            )
        except (TypeError, ValueError) as error:
            raise ValueError("state must contain valid JSON values") from error

        self.path.parent.mkdir(parents=True, exist_ok=True)
        try:
            with self._temporary_path.open("w", encoding="utf-8") as temporary:
                temporary.write(encoded)
                temporary.write("\n")
                temporary.flush()
                os.fsync(temporary.fileno())

            os.replace(self._temporary_path, self.path)
            fsync_directory(self.path.parent)
        except BaseException:
            self._temporary_path.unlink(missing_ok=True)
            raise

    def _discard_incomplete_write(self) -> None:
        if not self._temporary_path.exists():
            return
        try:
            self._temporary_path.unlink()
        except OSError as error:
            raise PersistenceCorruptionError(
                f"Cannot discard incomplete state write {self._temporary_path}"
            ) from error


class DurableExecutionStore:
    """Persist inbox, component state and pending outputs through a WAL."""

    VERSION = 2
    MAX_LEGACY_IDS = 64
    MAX_STREAMS = 16
    MAX_PENDING_RANGES = 64
    CHECKPOINT_INTERVAL = 256

    def __init__(self, store: AtomicJsonStore) -> None:
        self._store = store
        loaded = store.load()
        snapshot_sequence = 0
        if loaded is not None:
            snapshot_sequence = loaded.pop("_wal_sequence", 0)
            if type(snapshot_sequence) is not int or snapshot_sequence < 0:
                raise PersistenceCorruptionError("invalid snapshot WAL sequence")
        self._document = (
            self._empty_document() if loaded is None else self._migrate_document(loaded)
        )
        self._validate_document(self._document)
        self._wal_path = store.path.with_suffix(".wal")
        self._sequence = snapshot_sequence
        self._records_since_checkpoint = 0
        self._recover_wal(snapshot_sequence)

    @classmethod
    def _empty_document(cls) -> dict[str, Any]:
        return {
            "version": cls.VERSION,
            "inbox": {"ids": [], "streams": {}},
            "state": {},
            "outbox": [],
        }

    def has_applied(self, message_id: str) -> bool:
        self._validate_message_id(message_id)
        sequence = parse_message_sequence(message_id)
        if sequence is None:
            return message_id in self._document["inbox"]["ids"]
        stream = self._document["inbox"]["streams"].get(sequence.stream)
        return False if stream is None else self._sequence_was_applied(stream, sequence)

    @property
    def state(self) -> dict[str, Any]:
        return deepcopy(self._document["state"])

    @property
    def pending_outputs(self) -> tuple[PendingOutput, ...]:
        return tuple(
            PendingOutput.from_record(record) for record in self._document["outbox"]
        )

    def apply(
        self,
        message_id: str,
        state: Mapping[str, Any],
        outputs: Iterable[PendingOutput],
    ) -> bool:
        """Commit one input once; return False when it is already in the inbox."""
        return self.apply_many((message_id,), state, outputs)

    def apply_many(
        self,
        message_ids: Iterable[str],
        state: Mapping[str, Any],
        outputs: Iterable[PendingOutput],
    ) -> bool:
        """Atomically apply several input identities with one state transition."""
        message_ids = tuple(dict.fromkeys(message_ids))
        if not message_ids:
            raise ValueError("at least one message_id is required")
        for message_id in message_ids:
            self._validate_message_id(message_id)
        applied = [self.has_applied(message_id) for message_id in message_ids]
        if all(applied):
            return False
        if any(applied):
            raise PersistenceCorruptionError(
                "atomic input group is only partially present in the inbox"
            )
        if not isinstance(state, Mapping):
            raise ValueError("component state must be a mapping")
        _validate_object_keys(state)

        new_outputs = tuple(outputs)
        self._validate_new_outputs(new_outputs)
        next_document = deepcopy(self._document)
        for message_id in message_ids:
            self._record_inbox(next_document["inbox"], message_id)
        next_document["state"] = deepcopy(dict(state))
        existing_outputs = {
            PendingOutput.from_record(record).key: record
            for record in next_document["outbox"]
        }
        appended_outputs: list[dict[str, str]] = []
        for output in new_outputs:
            existing = existing_outputs.get(output.key)
            if existing is not None:
                if existing != output.to_record():
                    raise ValueError("outbox identity conflicts with another body")
                continue
            record = output.to_record()
            next_document["outbox"].append(record)
            existing_outputs[output.key] = record
            appended_outputs.append(record)

        state_set, state_delete = self._state_delta(
            self._document["state"], next_document["state"]
        )
        self._append_event(
            {
                "operation": "apply",
                "message_ids": list(message_ids),
                "state_set": state_set,
                "state_delete": state_delete,
                "outputs": appended_outputs,
            }
        )
        self._document = next_document
        self._checkpoint_if_needed()
        return True

    def confirm(self, output: PendingOutput) -> bool:
        """Durably remove one broker-confirmed output from the outbox."""
        return self.confirm_many((output,))

    def confirm_many(self, outputs: Iterable[PendingOutput]) -> bool:
        """Durably remove broker-confirmed outputs with one WAL record."""
        confirmed = {output.key for output in outputs}
        if not confirmed:
            return False
        records = self._document["outbox"]
        remaining = [
            record
            for record in records
            if PendingOutput.from_record(record).key not in confirmed
        ]
        if len(remaining) == len(records):
            return False

        next_document = deepcopy(self._document)
        next_document["outbox"] = remaining
        self._append_event(
            {
                "operation": "confirm",
                "keys": [list(key) for key in sorted(confirmed)],
            }
        )
        self._document = next_document
        self._checkpoint_if_needed()
        return True

    def compact_inbox(self, retained_message_ids: Iterable[str]) -> bool:
        """Compact legacy identities; sequenced streams compact cumulatively."""
        retained = tuple(dict.fromkeys(retained_message_ids))
        for message_id in retained:
            self._validate_message_id(message_id)
            if parse_message_sequence(message_id) is not None:
                raise ValueError("sequenced IDs are compacted by their frontier")
        current = self._document["inbox"]["ids"]
        if any(message_id not in current for message_id in retained):
            raise ValueError("cannot retain a message absent from the durable inbox")
        if current == list(retained):
            return False

        next_document = deepcopy(self._document)
        next_document["inbox"]["ids"] = list(retained)
        self._append_event(
            {"operation": "compact_inbox", "retained_ids": list(retained)}
        )
        self._document = next_document
        self._checkpoint_if_needed()
        return True

    @classmethod
    def _state_delta(
        cls, current: Mapping[str, Any], updated: Mapping[str, Any]
    ) -> tuple[list[dict[str, Any]], list[list[str]]]:
        state_set: list[dict[str, Any]] = []
        state_delete: list[list[str]] = []

        def compare(
            previous: Any, value: Any, path: list[str], previous_exists: bool
        ) -> None:
            if (
                previous_exists
                and isinstance(previous, Mapping)
                and isinstance(value, Mapping)
            ):
                for key in previous.keys() - value.keys():
                    state_delete.append([*path, key])
                for key, item in value.items():
                    compare(previous.get(key), item, [*path, key], key in previous)
            elif not previous_exists or previous != value:
                state_set.append({"path": path, "value": deepcopy(value)})

        for key in current.keys() - updated.keys():
            state_delete.append([key])
        for key, value in updated.items():
            compare(current.get(key), value, [key], key in current)
        return state_set, state_delete

    def _append_event(self, event: dict[str, Any]) -> None:
        record = {"sequence": self._sequence + 1, **event}
        try:
            encoded = (
                json.dumps(
                    record,
                    ensure_ascii=False,
                    allow_nan=False,
                    sort_keys=True,
                    separators=(",", ":"),
                ).encode("utf-8")
                + b"\n"
            )
        except (TypeError, ValueError) as error:
            raise ValueError("WAL record must contain valid JSON values") from error

        self._wal_path.parent.mkdir(parents=True, exist_ok=True)
        with self._wal_path.open("a+b", buffering=0) as wal:
            wal.seek(0, os.SEEK_END)
            offset = wal.tell()
            try:
                if wal.write(encoded) != len(encoded):
                    raise OSError("incomplete WAL write")
                os.fsync(wal.fileno())
                if offset == 0:
                    fsync_directory(self._wal_path.parent)
            except BaseException:
                wal.truncate(offset)
                os.fsync(wal.fileno())
                raise

        self._sequence += 1
        self._records_since_checkpoint += 1

    def _checkpoint_if_needed(self) -> None:
        if self._records_since_checkpoint < self.CHECKPOINT_INTERVAL:
            return

        snapshot = deepcopy(self._document)
        snapshot["_wal_sequence"] = self._sequence
        self._store.save(snapshot)
        self._records_since_checkpoint = 0
        self._wal_path.unlink(missing_ok=True)
        fsync_directory(self._wal_path.parent)

    def _recover_wal(self, snapshot_sequence: int) -> None:
        if not self._wal_path.exists():
            return

        previous_sequence: int | None = None
        with self._wal_path.open("r+b") as wal:
            while True:
                offset = wal.tell()
                line = wal.readline()
                if not line:
                    break
                if not line.endswith(b"\n"):
                    wal.truncate(offset)
                    os.fsync(wal.fileno())
                    break
                try:
                    record = json.loads(line)
                except (UnicodeError, json.JSONDecodeError) as error:
                    raise PersistenceCorruptionError(
                        f"Invalid complete WAL record in {self._wal_path}"
                    ) from error
                sequence = record.get("sequence") if isinstance(record, dict) else None
                if type(sequence) is not int or sequence < 1:
                    raise PersistenceCorruptionError("invalid WAL sequence")
                if previous_sequence is None:
                    if sequence not in (1, snapshot_sequence + 1):
                        raise PersistenceCorruptionError(
                            "WAL starts with a sequence gap"
                        )
                elif sequence != previous_sequence + 1:
                    raise PersistenceCorruptionError("WAL contains a sequence gap")
                previous_sequence = sequence
                if sequence <= snapshot_sequence:
                    continue
                if sequence != self._sequence + 1:
                    raise PersistenceCorruptionError("WAL does not follow its snapshot")
                self._apply_wal_record(record)
                self._sequence = sequence
                self._records_since_checkpoint += 1

        self._validate_document(self._document)

    def _apply_wal_record(self, record: Any) -> None:
        operation = record.get("operation")
        if operation == "apply" and set(record) == {
            "sequence",
            "operation",
            "message_ids",
            "state_set",
            "state_delete",
            "outputs",
        }:
            self._replay_apply(record)
        elif operation == "confirm" and set(record) == {
            "sequence",
            "operation",
            "keys",
        }:
            keys = record["keys"]
            if not isinstance(keys, list) or any(
                not isinstance(key, list)
                or len(key) != 2
                or any(not isinstance(part, str) or not part for part in key)
                for key in keys
            ):
                raise PersistenceCorruptionError("invalid WAL confirmation")
            confirmed = {tuple(key) for key in keys}
            self._document["outbox"] = [
                item
                for item in self._document["outbox"]
                if PendingOutput.from_record(item).key not in confirmed
            ]
        elif operation == "compact_inbox" and set(record) == {
            "sequence",
            "operation",
            "retained_ids",
        }:
            retained = record["retained_ids"]
            if (
                not isinstance(retained, list)
                or any(not isinstance(item, str) or not item for item in retained)
                or any(item not in self._document["inbox"]["ids"] for item in retained)
            ):
                raise PersistenceCorruptionError("invalid WAL inbox compaction")
            self._document["inbox"]["ids"] = retained
        else:
            raise PersistenceCorruptionError("invalid WAL operation")

    def _replay_apply(self, record: dict[str, Any]) -> None:
        message_ids = record["message_ids"]
        state_set = record["state_set"]
        state_delete = record["state_delete"]
        output_records = record["outputs"]
        if (
            not isinstance(message_ids, list)
            or not message_ids
            or any(not isinstance(item, str) or not item for item in message_ids)
            or len(set(message_ids)) != len(message_ids)
            or not isinstance(state_set, list)
            or not isinstance(state_delete, list)
            or not isinstance(output_records, list)
        ):
            raise PersistenceCorruptionError("invalid WAL apply operation")
        for message_id in message_ids:
            if self.has_applied(message_id):
                raise PersistenceCorruptionError("WAL reapplies an inbox identity")
            self._record_inbox(self._document["inbox"], message_id)

        for path in state_delete:
            self._validate_state_path(path)
            parent = self._document["state"]
            for part in path[:-1]:
                parent = parent.get(part)
                if not isinstance(parent, dict):
                    raise PersistenceCorruptionError("invalid WAL state deletion path")
            parent.pop(path[-1], None)
        for item in state_set:
            if not isinstance(item, dict) or set(item) != {"path", "value"}:
                raise PersistenceCorruptionError("invalid WAL state update")
            path = item["path"]
            self._validate_state_path(path)
            parent = self._document["state"]
            for part in path[:-1]:
                child = parent.setdefault(part, {})
                if not isinstance(child, dict):
                    raise PersistenceCorruptionError("invalid WAL state update path")
                parent = child
            parent[path[-1]] = item["value"]
        _validate_object_keys(self._document["state"])

        outputs = tuple(PendingOutput.from_record(item) for item in output_records)
        self._validate_new_outputs(outputs)
        existing = {
            PendingOutput.from_record(item).key for item in self._document["outbox"]
        }
        for output in outputs:
            if output.key in existing:
                raise PersistenceCorruptionError("duplicate output in WAL")
            self._document["outbox"].append(output.to_record())
            existing.add(output.key)

    @staticmethod
    def _validate_state_path(path: Any) -> None:
        if (
            not isinstance(path, list)
            or not path
            or any(not isinstance(part, str) for part in path)
        ):
            raise PersistenceCorruptionError("invalid WAL state path")

    @classmethod
    def _record_inbox(cls, inbox: dict[str, Any], message_id: str) -> None:
        sequence = parse_message_sequence(message_id)
        if sequence is None:
            ids = inbox["ids"]
            if message_id in ids:
                return
            if len(ids) >= cls.MAX_LEGACY_IDS:
                raise InboxCapacityError("legacy inbox capacity was exhausted")
            ids.append(message_id)
            return

        streams = inbox["streams"]
        stream = streams.get(sequence.stream)
        if stream is None:
            if len(streams) >= cls.MAX_STREAMS:
                raise InboxCapacityError(
                    "sequenced inbox stream capacity was exhausted"
                )
            stream = {"through": -1, "pending": []}
            streams[sequence.stream] = stream
        if cls._sequence_was_applied(stream, sequence):
            return
        cls._validate_non_overlapping(stream, sequence)
        if sequence.first == stream["through"] + 1:
            stream["through"] = sequence.last
            cls._merge_pending(stream)
            return
        if len(stream["pending"]) >= cls.MAX_PENDING_RANGES:
            raise InboxCapacityError("sequenced inbox receive window is full")
        stream["pending"].append([sequence.first, sequence.last])
        stream["pending"].sort(key=lambda item: item[0])

    @staticmethod
    def _sequence_was_applied(
        stream: Mapping[str, Any], sequence: MessageSequence
    ) -> bool:
        if sequence.last <= stream["through"]:
            return True
        return [sequence.first, sequence.last] in stream["pending"]

    @staticmethod
    def _validate_non_overlapping(
        stream: Mapping[str, Any], sequence: MessageSequence
    ) -> None:
        if sequence.first <= stream["through"] < sequence.last:
            raise PersistenceCorruptionError(
                "message range overlaps the inbox frontier"
            )
        for first, last in stream["pending"]:
            if not (sequence.last < first or sequence.first > last):
                raise PersistenceCorruptionError("message ranges overlap in the inbox")

    @staticmethod
    def _merge_pending(stream: dict[str, Any]) -> None:
        pending = stream["pending"]
        while pending and pending[0][0] == stream["through"] + 1:
            _, last = pending.pop(0)
            stream["through"] = last

    @classmethod
    def _migrate_document(cls, document: Any) -> Any:
        if not isinstance(document, dict) or document.get("version") != 1:
            return document
        legacy_ids = document.get("inbox")
        if not isinstance(legacy_ids, list) or len(legacy_ids) > cls.MAX_LEGACY_IDS:
            raise PersistenceCorruptionError(
                "legacy inbox cannot be migrated into the bounded representation"
            )
        migrated = deepcopy(document)
        migrated["version"] = cls.VERSION
        migrated["inbox"] = {"ids": legacy_ids, "streams": {}}
        return migrated

    @staticmethod
    def _validate_message_id(message_id: str) -> None:
        if not isinstance(message_id, str) or not message_id:
            raise ValueError("message_id must be a nonempty string")

    @staticmethod
    def _validate_new_outputs(outputs: tuple[PendingOutput, ...]) -> None:
        seen: dict[tuple[str, str], PendingOutput] = {}
        for output in outputs:
            if not isinstance(output, PendingOutput):
                raise ValueError("outputs must contain PendingOutput values")
            output.deserialize_message()
            previous = seen.get(output.key)
            if previous is not None and previous != output:
                raise ValueError("outbox identity conflicts with another body")
            seen[output.key] = output

    @classmethod
    def _validate_document(cls, document: Any) -> None:
        if not isinstance(document, dict) or set(document) != {
            "version",
            "inbox",
            "state",
            "outbox",
        }:
            raise PersistenceCorruptionError("invalid durable execution state")
        if document["version"] != cls.VERSION:
            raise PersistenceCorruptionError("unsupported durable state version")
        inbox = document["inbox"]
        if not isinstance(inbox, dict) or set(inbox) != {"ids", "streams"}:
            raise PersistenceCorruptionError("invalid durable inbox")
        ids = inbox["ids"]
        if not isinstance(ids, list) or any(
            not isinstance(message_id, str) or not message_id for message_id in ids
        ):
            raise PersistenceCorruptionError("invalid durable inbox")
        if len(ids) > cls.MAX_LEGACY_IDS or len(set(ids)) != len(ids):
            raise PersistenceCorruptionError("durable inbox contains duplicates")
        streams = inbox["streams"]
        if not isinstance(streams, dict) or len(streams) > cls.MAX_STREAMS:
            raise PersistenceCorruptionError("invalid durable inbox streams")
        for stream_id, stream in streams.items():
            cls._validate_stream(stream_id, stream)
        if not isinstance(document["state"], dict):
            raise PersistenceCorruptionError("invalid durable component state")
        if not isinstance(document["outbox"], list):
            raise PersistenceCorruptionError("invalid durable outbox")

        outputs = [PendingOutput.from_record(record) for record in document["outbox"]]
        keys = [output.key for output in outputs]
        if len(set(keys)) != len(keys):
            raise PersistenceCorruptionError("durable outbox contains duplicates")

    @classmethod
    def _validate_stream(cls, stream_id: Any, stream: Any) -> None:
        if not isinstance(stream_id, str) or not re.fullmatch(
            r"[0-9a-f]{64}", stream_id
        ):
            raise PersistenceCorruptionError("invalid sequenced inbox stream ID")
        if not isinstance(stream, dict) or set(stream) != {"through", "pending"}:
            raise PersistenceCorruptionError("invalid sequenced inbox stream")
        through, pending = stream["through"], stream["pending"]
        if type(through) is not int or through < -1:
            raise PersistenceCorruptionError("invalid sequenced inbox frontier")
        if not isinstance(pending, list) or len(pending) > cls.MAX_PENDING_RANGES:
            raise PersistenceCorruptionError("invalid sequenced inbox window")
        previous = through
        for item in pending:
            if (
                not isinstance(item, list)
                or len(item) != 2
                or any(type(value) is not int for value in item)
                or item[0] <= previous + 1
                or item[1] < item[0]
            ):
                raise PersistenceCorruptionError("invalid sequenced inbox range")
            previous = item[1]
