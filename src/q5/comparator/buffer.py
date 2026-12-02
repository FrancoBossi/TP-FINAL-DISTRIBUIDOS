import hashlib
import json
import os
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import Any, BinaryIO

from common.persistence import PersistenceCorruptionError, fsync_directory


class CandidateBuffer:
    def __init__(self, directory: str | Path) -> None:
        self._directory = Path(directory)
        self._directory.mkdir(parents=True, exist_ok=True)

    def append(
        self,
        execution_id: str,
        articles: Iterable[dict[str, Any]],
    ) -> None:
        path = self._path_for(execution_id)

        with path.open("ab") as file:
            self._write_articles(file, articles)

    def append_durable(
        self,
        execution_id: str,
        articles: Iterable[dict[str, Any]],
        committed_offset: int,
    ) -> int:
        path = self._path_for(execution_id)
        self.recover(execution_id, committed_offset)
        with path.open("ab") as file:
            self._write_articles(file, articles)
            file.flush()
            os.fsync(file.fileno())
            offset = file.tell()

        # A retry can find a file created by an interrupted first append.
        if committed_offset == 0:
            for directory in (path.parent, path.parent.parent):
                fsync_directory(directory)
        return offset

    @staticmethod
    def _write_articles(file: BinaryIO, articles: Iterable[dict[str, Any]]) -> None:
        for article in articles:
            line = json.dumps(article, ensure_ascii=False, allow_nan=False)
            file.write(line.encode("utf-8") + b"\n")

    def recover(self, execution_id: str, committed_offset: int) -> None:
        path = self._path_for(execution_id)
        try:
            file = path.open("r+b")
        except FileNotFoundError as error:
            if committed_offset:
                raise PersistenceCorruptionError(
                    "missing committed Q5 candidates"
                ) from error
            return
        with file:
            size = self._check_boundary(file, committed_offset)
            if size > committed_offset:
                file.truncate(committed_offset)
                os.fsync(file.fileno())

    @staticmethod
    def _check_boundary(file: BinaryIO, committed_offset: int) -> int:
        size = file.seek(0, os.SEEK_END)
        if size < committed_offset:
            raise PersistenceCorruptionError("truncated committed Q5 candidates")
        if committed_offset:
            file.seek(committed_offset - 1)
            if file.read(1) != b"\n":
                raise PersistenceCorruptionError("invalid Q5 candidate commit boundary")
        return size

    def iterate(
        self, execution_id: str, *, committed_offset: int | None = None
    ) -> Iterator[dict[str, Any]]:
        path = self._path_for(execution_id)

        try:
            file = path.open("rb")
        except FileNotFoundError as error:
            if committed_offset:
                raise PersistenceCorruptionError(
                    "missing committed Q5 candidates"
                ) from error
            return

        with file:
            if committed_offset is not None:
                self._check_boundary(file, committed_offset)
                file.seek(0)
            while committed_offset is None or file.tell() < committed_offset:
                line = file.readline()
                if not line:
                    break
                try:
                    article = json.loads(line)
                    if not isinstance(article, dict):
                        raise ValueError("Expected a Q5 candidate object")
                except ValueError as error:
                    if committed_offset is None:
                        raise
                    raise PersistenceCorruptionError(
                        "invalid committed Q5 candidate"
                    ) from error
                yield article

    def clear(self, execution_id: str) -> None:
        self._path_for(execution_id).unlink(missing_ok=True)

    def _path_for(self, execution_id: str) -> Path:
        digest = hashlib.sha256(execution_id.encode("utf-8")).hexdigest()
        return self._directory / f"{digest}.jsonl"
