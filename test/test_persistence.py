import json
import os
import stat
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from common.message_identity import build_sequenced_message_id
from common.message_protocol.message import PartitionEndMessage
from common.persistence import (
    AtomicJsonStore,
    DurableExecutionStore,
    InboxCapacityError,
    PendingOutput,
    PersistenceCorruptionError,
    PersistenceLayout,
)


class PersistenceLayoutTest(unittest.TestCase):
    def test_isolates_component_partition_and_execution(self):
        layout = PersistenceLayout("/state", "input_batcher", 2)

        self.assertEqual(
            Path(
                "/state/input_batcher/partition-2/executions/execution-123/state.json"
            ),
            layout.state_path("execution-123"),
        )

    def test_rejects_path_traversal_and_invalid_partitions(self):
        for component in ("", "../worker", "worker/name"):
            with self.subTest(component=component), self.assertRaises(ValueError):
                PersistenceLayout("/state", component, 0)
        for partition_id in (-1, True):
            with self.subTest(partition_id=partition_id), self.assertRaises(ValueError):
                PersistenceLayout("/state", "worker", partition_id)

        layout = PersistenceLayout("/state", "worker", 0)
        for execution_id in ("", "../execution", "execution/name"):
            with self.subTest(execution_id=execution_id), self.assertRaises(ValueError):
                layout.state_path(execution_id)

    def test_discovers_only_committed_execution_states_in_stable_order(self):
        layout = PersistenceLayout(self._temp_root(), "worker", 0)
        for execution_id in ("execution-b", "execution-a"):
            AtomicJsonStore(layout.state_path(execution_id)).save({"committed": True})
        wal_only = layout.state_path("execution-wal-only")
        wal_only.parent.mkdir(parents=True)
        wal_only.with_suffix(".wal").write_text("", encoding="utf-8")
        incomplete = layout.executions_path / "execution-incomplete"
        incomplete.mkdir(parents=True)
        (incomplete / ".state.json.tmp").write_text("{}", encoding="utf-8")

        self.assertEqual(
            ("execution-a", "execution-b", "execution-wal-only"),
            layout.execution_ids(),
        )

    def _temp_root(self) -> Path:
        temporary_directory = tempfile.TemporaryDirectory()
        self.addCleanup(temporary_directory.cleanup)
        return Path(temporary_directory.name)


class AtomicJsonStoreTest(unittest.TestCase):
    def setUp(self):
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary_directory.cleanup)
        self.path = Path(self.temporary_directory.name) / "nested" / "state.json"
        self.store = AtomicJsonStore(self.path)

    def test_missing_state_loads_as_none(self):
        self.assertIsNone(self.store.load())

    def test_round_trips_canonical_unicode_state(self):
        state = {
            "inbox": ["m1:école"],
            "outbox": [{"message_id": "m1:salida", "attempts": 0}],
            "state": {"count": 2, "complete": False},
        }

        self.store.save(state)

        self.assertEqual(state, self.store.load())
        encoded = self.path.read_text(encoding="utf-8")
        self.assertTrue(encoded.endswith("\n"))
        self.assertEqual(state, json.loads(encoded))

    def test_ignores_orphan_temporary_write_and_keeps_last_commit(self):
        committed = {"generation": 1}
        self.store.save(committed)
        temporary = self.path.with_name(".state.json.tmp")
        temporary.write_text('{"generation":2}\n', encoding="utf-8")

        self.assertEqual(committed, self.store.load())
        self.assertFalse(temporary.exists())

    def test_failed_replace_keeps_previous_state(self):
        committed = {"generation": 1}
        self.store.save(committed)

        with patch("common.persistence.os.replace", side_effect=OSError("crash")):
            with self.assertRaisesRegex(OSError, "crash"):
                self.store.save({"generation": 2})

        self.assertEqual(committed, self.store.load())
        self.assertFalse(self.path.with_name(".state.json.tmp").exists())

    def test_fsyncs_file_before_replace_and_directory_afterwards(self):
        events = []
        real_fsync = os.fsync
        real_replace = os.replace

        def record_fsync(descriptor):
            events.append("fsync")
            return real_fsync(descriptor)

        def record_replace(source, destination):
            events.append("replace")
            return real_replace(source, destination)

        with (
            patch("common.persistence.os.fsync", side_effect=record_fsync),
            patch("common.persistence.os.replace", side_effect=record_replace),
        ):
            self.store.save({"generation": 1})

        self.assertEqual(["fsync", "replace", "fsync"], events)

    def test_rejects_invalid_json_values_before_touching_disk(self):
        for state in (["not", "an", "object"], {"value": float("nan")}, {1: 2}):
            with self.subTest(state=state), self.assertRaises(ValueError):
                self.store.save(state)
        self.assertFalse(self.path.exists())

    def test_reports_corrupt_committed_state(self):
        self.path.parent.mkdir(parents=True)
        self.path.write_text("not json", encoding="utf-8")

        with self.assertRaises(PersistenceCorruptionError):
            self.store.load()


class DurableExecutionStoreTest(unittest.TestCase):
    def setUp(self):
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary_directory.cleanup)
        self.path = Path(self.temporary_directory.name) / "state.json"
        self.atomic_store = AtomicJsonStore(self.path)
        self.store = DurableExecutionStore(self.atomic_store)

    def _output(
        self,
        destination: str = "next.input",
        message_id: str = "m1:output",
        stage: str = "worker",
    ) -> PendingOutput:
        return PendingOutput.from_message(
            destination,
            PartitionEndMessage(
                stage=stage,
                partition_id=0,
                execution_id="execution-123",
                reply_queue="results.execution-123",
                message_id=message_id,
            ),
        )

    def _sequenced(self, first: int, last: int | None = None) -> str:
        return build_sequenced_message_id(
            execution_id="execution-123",
            producer_id="source",
            operation="batch",
            first=first,
            last=last,
        )

    def test_commits_inbox_state_and_outbox_as_one_recoverable_document(self):
        output = self._output()

        applied = self.store.apply(
            "m1:input",
            {"count": 1},
            [output],
        )
        recovered = DurableExecutionStore(AtomicJsonStore(self.path))

        self.assertTrue(applied)
        self.assertTrue(recovered.has_applied("m1:input"))
        self.assertEqual({"count": 1}, recovered.state)
        self.assertEqual((output,), recovered.pending_outputs)
        self.assertEqual(
            output.deserialize_message(),
            recovered.pending_outputs[0].deserialize_message(),
        )

    def test_duplicate_input_does_not_mutate_state_or_append_outputs(self):
        original = self._output()
        self.store.apply("m1:input", {"count": 1}, [original])

        applied = self.store.apply(
            "m1:input",
            {"count": 999},
            [self._output("other.input", "m1:other")],
        )

        self.assertFalse(applied)
        self.assertEqual({"count": 1}, self.store.state)
        self.assertEqual((original,), self.store.pending_outputs)

    def test_sequenced_inbox_is_constant_after_many_contiguous_messages(self):
        for sequence in range(1000):
            self.assertTrue(self.store.apply(self._sequenced(sequence), {}, []))

        persisted = DurableExecutionStore(AtomicJsonStore(self.path))._document["inbox"]
        self.assertEqual([], persisted["ids"])
        self.assertEqual(1, len(persisted["streams"]))
        stream = next(iter(persisted["streams"].values()))
        self.assertEqual(999, stream["through"])
        self.assertEqual([], stream["pending"])
        self.assertTrue(self.store.has_applied(self._sequenced(0)))
        self.assertTrue(self.store.has_applied(self._sequenced(999)))

    def test_out_of_order_ranges_merge_into_the_cumulative_frontier(self):
        self.store.apply(self._sequenced(2, 3), {}, [])
        self.store.apply(self._sequenced(0, 1), {}, [])

        inbox = DurableExecutionStore(AtomicJsonStore(self.path))._document["inbox"]
        stream = next(iter(inbox["streams"].values()))
        self.assertEqual({"through": 3, "pending": []}, stream)

    def test_receive_window_has_a_fixed_limit(self):
        for sequence in range(1, self.store.MAX_PENDING_RANGES * 2, 2):
            self.store.apply(self._sequenced(sequence), {}, [])

        with self.assertRaises(InboxCapacityError):
            self.store.apply(
                self._sequenced(self.store.MAX_PENDING_RANGES * 2 + 1), {}, []
            )

    def test_confirm_removes_only_the_published_destination_and_survives_restart(self):
        first = self._output("branch-a.input")
        second = self._output("branch-b.input")
        self.store.apply("m1:input", {"count": 1}, [first, second])

        self.assertTrue(self.store.confirm(first))
        self.assertFalse(self.store.confirm(first))
        recovered = DurableExecutionStore(AtomicJsonStore(self.path))

        self.assertEqual((second,), recovered.pending_outputs)

    def test_confirm_many_is_one_incremental_wal_record(self):
        first = self._output("branch-a.input")
        second = self._output("branch-b.input")
        third = self._output("branch-c.input")
        self.store.apply("m1:input", {"count": 1}, [first, second, third])

        with patch.object(
            self.store, "_append_event", wraps=self.store._append_event
        ) as append:
            self.assertTrue(self.store.confirm_many((first, second)))

        self.assertEqual(1, append.call_count)
        self.assertEqual("confirm", append.call_args.args[0]["operation"])
        self.assertEqual((third,), self.store.pending_outputs)

    def test_wal_records_only_changed_nested_state_and_replays(self):
        self.store.apply(
            "m1:first",
            {"words": {"alpha": 1}, "retained": {"large": [1, 2, 3]}},
            [],
        )
        self.store.apply(
            "m1:second",
            {"words": {"alpha": 2}, "retained": {"large": [1, 2, 3]}},
            [],
        )

        wal_path = self.path.with_suffix(".wal")
        records = [json.loads(line) for line in wal_path.read_text().splitlines()]
        self.assertEqual(
            [{"path": ["words", "alpha"], "value": 2}],
            records[1]["state_set"],
        )
        self.assertEqual([], records[1]["state_delete"])
        recovered = DurableExecutionStore(AtomicJsonStore(self.path))
        self.assertEqual(
            {"words": {"alpha": 2}, "retained": {"large": [1, 2, 3]}},
            recovered.state,
        )
        self.assertTrue(recovered.has_applied("m1:first"))
        self.assertTrue(recovered.has_applied("m1:second"))

    def test_rejects_non_string_state_keys_before_writing_wal(self):
        with self.assertRaisesRegex(ValueError, "keys must be strings"):
            self.store.apply(
                "m1:input",
                {"nested": {1: "unrecoverable"}},
                [self._output()],
            )

        self.assertFalse(self.path.with_suffix(".wal").exists())
        self.assertFalse(self.store.has_applied("m1:input"))
        self.assertEqual({}, self.store.state)
        self.assertEqual((), self.store.pending_outputs)

    def test_wal_append_syncs_file_and_directory_before_return(self):
        events = []
        real_fsync = os.fsync

        def record_fsync(descriptor):
            events.append(stat.S_ISDIR(os.fstat(descriptor).st_mode))
            return real_fsync(descriptor)

        with patch("common.persistence.os.fsync", side_effect=record_fsync):
            self.store.apply("m1:input", {"count": 1}, [])

        self.assertEqual([False, True], events)

    def test_recovery_discards_only_an_incomplete_trailing_wal_record(self):
        self.store.apply("m1:input", {"count": 1}, [])
        wal_path = self.path.with_suffix(".wal")
        committed_wal = wal_path.read_bytes()
        with wal_path.open("ab") as wal:
            wal.write(b'{"sequence":2,"operation":"apply"')

        recovered = DurableExecutionStore(AtomicJsonStore(self.path))

        self.assertEqual({"count": 1}, recovered.state)
        self.assertEqual(committed_wal, wal_path.read_bytes())

    def test_checkpoint_is_durable_before_wal_removal_and_skips_old_records(self):
        self.store.CHECKPOINT_INTERVAL = 2
        output = self._output()
        self.store.apply("m1:input", {"count": 1}, [output])
        self.store.confirm(output)

        snapshot = self.atomic_store.load()
        self.assertEqual(2, snapshot["_wal_sequence"])
        self.assertFalse(self.path.with_suffix(".wal").exists())
        recovered = DurableExecutionStore(AtomicJsonStore(self.path))
        self.assertTrue(recovered.has_applied("m1:input"))
        self.assertEqual({"count": 1}, recovered.state)
        self.assertEqual((), recovered.pending_outputs)

    def test_replay_skips_wal_entries_covered_by_snapshot_if_removal_fails(self):
        self.store.CHECKPOINT_INTERVAL = 1
        real_unlink = Path.unlink
        wal_path = self.path.with_suffix(".wal")

        def fail_wal_unlink(path, *args, **kwargs):
            if path == wal_path:
                raise OSError("cannot remove WAL")
            return real_unlink(path, *args, **kwargs)

        with patch.object(Path, "unlink", new=fail_wal_unlink):
            with self.assertRaisesRegex(OSError, "cannot remove WAL"):
                self.store.apply("m1:input", {"count": 1}, [])

        self.assertEqual(1, self.atomic_store.load()["_wal_sequence"])
        self.assertTrue(wal_path.exists())
        recovered = DurableExecutionStore(AtomicJsonStore(self.path))
        self.assertTrue(recovered.has_applied("m1:input"))
        self.assertEqual({"count": 1}, recovered.state)

    def test_unconfirmed_output_remains_pending_after_restart(self):
        output = self._output()
        self.store.apply("m1:input", {"count": 1}, [output])

        recovered = DurableExecutionStore(AtomicJsonStore(self.path))

        self.assertEqual((output,), recovered.pending_outputs)

    def test_same_message_can_target_multiple_destinations(self):
        first = self._output("partition.0")
        second = self._output("partition.1")

        self.store.apply("m1:input", {}, [first, second])

        self.assertEqual((first, second), self.store.pending_outputs)

    def test_compacts_inbox_to_only_the_ids_still_needed(self):
        self.store.apply("m1:first", {"batch": [1]}, [])
        self.store.apply("m1:second", {"batch": [1, 2]}, [])

        self.assertTrue(self.store.compact_inbox(["m1:second"]))
        self.assertFalse(self.store.has_applied("m1:first"))
        self.assertTrue(self.store.has_applied("m1:second"))
        recovered = DurableExecutionStore(AtomicJsonStore(self.path))
        self.assertFalse(recovered.has_applied("m1:first"))
        self.assertTrue(recovered.has_applied("m1:second"))

    def test_rejects_conflicting_outbox_identity(self):
        first = self._output(stage="first")
        conflicting = self._output(stage="second")

        with self.assertRaisesRegex(ValueError, "conflicts"):
            self.store.apply("m1:input", {}, [first, conflicting])
        self.assertFalse(self.path.exists())

    def test_failed_wal_append_does_not_change_memory(self):
        output = self._output()

        with patch.object(self.store, "_append_event", side_effect=OSError("disk")):
            with self.assertRaisesRegex(OSError, "disk"):
                self.store.apply("m1:input", {"count": 1}, [output])

        self.assertFalse(self.store.has_applied("m1:input"))
        self.assertEqual({}, self.store.state)
        self.assertEqual((), self.store.pending_outputs)
        self.assertFalse(self.path.with_suffix(".wal").exists())

    def test_rejects_corrupt_execution_schema(self):
        AtomicJsonStore(self.path).save(
            {"version": 1, "inbox": ["m1:input", "m1:input"], "state": {}, "outbox": []}
        )

        with self.assertRaises(PersistenceCorruptionError):
            DurableExecutionStore(AtomicJsonStore(self.path))


if __name__ == "__main__":
    unittest.main()
