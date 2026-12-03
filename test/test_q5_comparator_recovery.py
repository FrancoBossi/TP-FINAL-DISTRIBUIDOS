import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from common.message_protocol.message import (
    ExecutionCleanupMessage,
    PartitionEndMessage,
    Q5AverageMessage,
    Q5CandidateBatchMessage,
    QueryPartitionEndMessage,
    ResultMessage,
)
from common.persistence import (
    PersistenceCorruptionError,
    PersistenceLayout,
)
from q5.comparator.buffer import CandidateBuffer
from q5.comparator.controller import Q5ComparatorController


class TestQ5ComparatorRecovery(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name)
        self.layout = PersistenceLayout(root / "state", "q5_comparator", 0)
        self.candidate_directory = root / "candidates"
        self.buffer = CandidateBuffer(self.candidate_directory)

    def _controller(self, messaging):
        return Q5ComparatorController(
            messaging,
            self.buffer,
            partition_id=0,
            date_router_partition_count=1,
            persistence_layout=self.layout,
        )

    def test_cleanup_removes_candidate_file_and_discards_late_batch(self):
        message = Q5CandidateBatchMessage(
            [{"article_id": "a", "url": "https://a", "word_count": 5}],
            "execution-1",
            "results.execution-1",
            "candidate-batch",
        )
        controller = self._controller(Mock())
        controller.process_message(message, Mock(), Mock())
        self.assertTrue(list(self.buffer.iterate(message.execution_id)))

        ack, nack = Mock(), Mock()
        controller.process_message(
            ExecutionCleanupMessage(
                message.execution_id, "cleanup", "client_disconnected"
            ),
            ack,
            nack,
        )
        messaging = Mock()
        restarted = self._controller(messaging)
        restarted.start()
        restarted.process_message(message, ack, nack)

        self.assertFalse(self.layout.state_path(message.execution_id).parent.exists())
        self.assertEqual(list(self.buffer.iterate(message.execution_id)), [])
        self.assertEqual(ack.call_count, 2)
        nack.assert_not_called()
        messaging.publish.assert_not_called()

    def test_restart_restores_candidates_and_final_before_average(self):
        controller = self._controller(Mock())
        controller.process_message(
            Q5CandidateBatchMessage(
                [{"article_id": "a", "url": "https://a", "word_count": 5}],
                "execution-1",
                "results.execution-1",
                "candidate-batch",
            ),
            Mock(),
            Mock(),
        )
        controller.process_message(
            PartitionEndMessage(
                "q5_date_router",
                0,
                "execution-1",
                "results.execution-1",
                "date-router-end",
            ),
            Mock(),
            Mock(),
        )

        recovered_messaging = Mock()
        self._controller(recovered_messaging).process_message(
            Q5AverageMessage(
                3,
                "execution-1",
                "results.execution-1",
                "average",
            ),
            Mock(),
            Mock(),
        )

        published = [
            call.args[0] for call in recovered_messaging.publish.call_args_list
        ]
        self.assertEqual(len(published), 2)
        self.assertIsInstance(published[0], ResultMessage)
        self.assertIsInstance(published[1], QueryPartitionEndMessage)
        self.assertEqual(list(self.buffer.iterate("execution-1")), [])

    def test_retries_discard_uncommitted_batch_and_deduplicate_committed_batch(self):
        message = Q5CandidateBatchMessage(
            [{"article_id": "a", "url": "https://a/é", "word_count": 5}],
            "execution-1",
            "results.execution-1",
            "candidate-batch",
        )
        controller = self._controller(Mock())
        ack, nack = Mock(), Mock()
        with patch(
            "common.persistence.DurableExecutionStore._append_event",
            side_effect=OSError("commit failed"),
        ):
            with self.assertRaises(OSError):
                controller.process_message(message, ack, nack)
        ack.assert_not_called()
        nack.assert_called_once()
        self.assertEqual(
            list(self.buffer.iterate(message.execution_id)), message.articles
        )

        controller.process_message(message, ack, nack)
        controller.process_message(message, ack, nack)

        self.assertEqual(ack.call_count, 2)
        self.assertEqual(
            list(self.buffer.iterate(message.execution_id)), message.articles
        )

    def test_restart_truncates_partial_line_beyond_committed_offset(self):
        message = Q5CandidateBatchMessage(
            [{"article_id": "a", "url": "https://a/é", "word_count": 5}],
            "execution-1",
            "results.execution-1",
            "candidate-batch",
        )
        self._controller(Mock()).process_message(message, Mock(), Mock())
        path = next(self.candidate_directory.glob("*.jsonl"))
        committed_data = path.read_bytes()
        with path.open("ab") as file:
            file.write(b'{"url":"\xc3')

        messaging = Mock()
        restarted = self._controller(messaging)
        restarted.start()
        self.assertEqual(path.read_bytes(), committed_data)
        restarted.process_message(
            Q5AverageMessage(3, "execution-1", "results.execution-1", "average"),
            Mock(),
            Mock(),
        )
        messaging.publish.assert_called_once()
        self.assertFalse(path.exists())

    def test_retry_recovers_after_wal_directory_sync_failure(self):
        message = Q5CandidateBatchMessage(
            [{"article_id": "a", "url": "https://a", "word_count": 5}],
            "execution-1",
            "results.execution-1",
            "candidate-batch",
        )
        controller = self._controller(Mock())
        with patch(
            "common.persistence.fsync_directory", side_effect=OSError("sync failed")
        ):
            with self.assertRaises(OSError):
                controller.process_message(message, Mock(), Mock())
        wal_path = self.layout.state_path(message.execution_id).with_suffix(".wal")
        self.assertTrue(wal_path.exists())
        self.assertEqual(b"", wal_path.read_bytes())

        ack = Mock()
        controller.process_message(message, ack, Mock())
        ack.assert_called_once()
        self.assertEqual(
            list(self.buffer.iterate(message.execution_id)), message.articles
        )

    def test_restart_reports_missing_committed_bytes(self):
        message = Q5CandidateBatchMessage(
            [{"article_id": "a", "url": "https://a", "word_count": 5}],
            "execution-1",
            "results.execution-1",
            "candidate-batch",
        )
        self._controller(Mock()).process_message(message, Mock(), Mock())
        next(self.candidate_directory.glob("*.jsonl")).write_bytes(b"")

        with self.assertRaises(PersistenceCorruptionError):
            self._controller(Mock()).start()

    def test_distinct_articles_with_the_same_url_share_result_id(self):
        messaging = Mock()
        controller = self._controller(messaging)
        controller.process_message(
            Q5AverageMessage(
                3,
                "execution-1",
                "results.execution-1",
                "average",
            ),
            Mock(),
            Mock(),
        )
        for article_id, word_count in (("article-a", 5), ("article-b", 7)):
            controller.process_message(
                Q5CandidateBatchMessage(
                    [
                        {
                            "article_id": article_id,
                            "url": "https://same-url",
                            "word_count": word_count,
                        }
                    ],
                    "execution-1",
                    "results.execution-1",
                    f"candidate-batch-{article_id}",
                ),
                Mock(),
                Mock(),
            )

        published = [call.args[0] for call in messaging.publish.call_args_list]
        self.assertEqual(len(published), 2)
        self.assertEqual(published[0].result_id, published[1].result_id)


if __name__ == "__main__":
    unittest.main()
