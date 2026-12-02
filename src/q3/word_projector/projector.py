import json
from collections.abc import Iterator

from common.message_identity import derive_message_id
from common.message_protocol.message import (
    Q3WordPresenceBatchMessage,
    TokenizedArticleBatchMessage,
)
from common.partition_router import PartitionRouter


def project_batch(
    message: TokenizedArticleBatchMessage,
    router: PartitionRouter,
) -> dict[str, Q3WordPresenceBatchMessage]:
    # Emit one range for every destination, including empty batches. This keeps
    # each partition's sequence space contiguous so its inbox can advance a
    # cumulative frontier instead of retaining every message ID.
    batches = {
        queue: Q3WordPresenceBatchMessage(
            presences=[],
            execution_id=message.execution_id,
            reply_queue=message.reply_queue,
            message_id=derive_message_id(
                execution_id=message.execution_id,
                input_message_id=message.message_id,
                producer_id="q3_word_projector",
                operation="word_presence_batch",
                identity={"destination": queue},
            ),
        )
        for queue in (
            f"{router.queue_prefix}.{partition}"
            for partition in range(router.partition_count)
        )
    }
    for presence in _iter_presences(message):
        queue = _queue_for_word(router, message.execution_id, presence["word"])
        _append_presence(batches, queue, presence, message)
    return batches


def _iter_presences(message: TokenizedArticleBatchMessage) -> Iterator[dict[str, str]]:
    for article in message.articles:
        language = article["language"]
        if language not in ("en", "fr"):
            continue
        for word in sorted(set(article["words"])):
            yield {"word": word, "language": language}


def _queue_for_word(router: PartitionRouter, execution_id: str, word: str) -> str:
    key = json.dumps([execution_id, word], ensure_ascii=False)
    return router.queue_for(key)


def _append_presence(
    batches: dict[str, Q3WordPresenceBatchMessage],
    queue: str,
    presence: dict[str, str],
    message: TokenizedArticleBatchMessage,
) -> None:
    batches[queue].presences.append(presence)
