from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from segments import CorruptRun, Store, MAX_ACTIVE_RUNS, MAX_RANGE_OPERATIONS


class SegmentTests(unittest.TestCase):
    def test_compaction_preserves_latest_values_without_reviving_deleted_keys(self):
        with TemporaryDirectory() as directory:
            store = Store(directory)
            store.flush({"a": b"gone", "b": b"old"})
            store.flush({"a": None, "b": b"new", "z": b"outside"})
            before = store.active()
            expected = [("b", b"new")]
            self.assertEqual(store.read("a", "z"), expected)
            self.assertEqual(store.compact(), 2)
            reopened = Store(directory)
            self.assertEqual(len(reopened.active()), 1)
            self.assertEqual(reopened.reclaim(), sum(run["bytes"] for run in before))
            self.assertEqual(reopened.read("a", "z"), expected)
            self.assertEqual(reopened.read("z", "zz"), [("z", b"outside")])

    def test_corrupt_superseded_input_is_still_checked_before_publication(self):
        with TemporaryDirectory() as directory:
            store = Store(directory)
            store.flush({"a": b"old"})
            store.flush({"a": b"new"})
            before = store.active()
            old = Path(directory) / before[0]["file"]
            old.write_bytes(old.read_bytes().replace(b"6f6c64", b"626164"))
            manifest = store.manifest.read_bytes()
            with self.assertRaises(CorruptRun):
                store.compact()
            self.assertEqual(Store(directory).manifest.read_bytes(), manifest)
            self.assertEqual(set(Path(directory).glob("run-*")),
                             {Path(directory) / entry["file"] for entry in before})
            self.assertEqual(list(Path(directory).glob(".stage-*")), [])

    def test_compact_all_deleted_leaves_no_active_data_file(self):
        with TemporaryDirectory() as directory:
            store = Store(directory)
            store.flush({"a": b"once"})
            store.flush({"a": None})
            self.assertEqual(store.compact(), 2)
            self.assertEqual(store.active(), ())
            self.assertGreater(store.reclaim(), 0)
            self.assertEqual(Store(directory).read("a", "b"), [])

    def test_range_deletion_and_budgeted_selected_compaction_acceptance_flow(self):
        with TemporaryDirectory() as directory:
            store = Store(directory)
            store.flush({"c": b"old-c", "p": b"old-p"})
            store.flush({"c": b"x" * 1024 * 1024})
            store.delete_range("b", "m")
            store.flush({"k": b"new-k"})
            store.flush({"p": None})
            before = store.active()
            selected = [before[1]["file"], before[2]["file"], before[4]["file"]]
            manifest = store.manifest.read_bytes()
            files = set(Path(directory).glob("run-*"))

            with self.assertRaises(BufferError):
                store.compact_selected(selected, 0)
            self.assertEqual(store.manifest.read_bytes(), manifest)
            self.assertEqual(set(Path(directory).glob("run-*")), files)
            self.assertEqual(list(Path(directory).glob(".stage-*")), [])

            budget = Store._line_bytes("p", None)
            self.assertEqual(store.compact_selected(selected, budget), 3)
            reopened = Store(directory)
            self.assertEqual(reopened.read("a", "z"), [("k", b"new-k")])
            self.assertEqual(len(reopened.active()), 3)
            self.assertEqual(reopened.active()[0]["file"], before[0]["file"])

            old_files = {entry["file"] for entry in before}
            product = next(
                entry for entry in reopened.active() if entry["file"] not in old_files
            )
            self.assertEqual(
                reopened.compact_selected(
                    [reopened.active()[0]["file"], product["file"]], 0
                ),
                2,
            )
            self.assertGreater(reopened.reclaim(), 0)
            self.assertEqual(Store(directory).read("a", "z"), [("k", b"new-k")])

    def test_narrower_range_keeps_large_selected_value_under_same_budget(self):
        with TemporaryDirectory() as directory:
            store = Store(directory)
            store.flush({"c": b"old-c", "p": b"old-p"})
            store.flush({"c": b"x" * 1024 * 1024})
            store.delete_range("d", "m")
            store.flush({"k": b"new-k"})
            store.flush({"p": None})
            active = store.active()
            selected = [active[1]["file"], active[2]["file"], active[4]["file"]]
            budget = Store._line_bytes("p", None)
            with self.assertRaises(BufferError):
                store.compact_selected(selected, budget)
            self.assertEqual(
                store.read("c", "ca"), [("c", b"x" * 1024 * 1024)]
            )

    def test_selected_compaction_keeps_range_that_still_masks_off_selected_value(self):
        with TemporaryDirectory() as directory:
            store = Store(directory)
            store.flush({"a": b"old-a", "b": b"old-b"})
            store.delete_range("a", "c")
            store.flush({"a": b"new-a"})
            active = store.active()
            self.assertEqual(
                store.compact_selected([active[1]["file"]], 0), 1
            )
            replacement = next(
                entry for entry in store.active()
                if entry["file"] not in {run["file"] for run in active}
            )
            self.assertEqual(
                replacement.get("ranges"),
                [{"lo": "a", "hi": "c", "gen": 2}],
            )
            self.assertEqual(
                Store(directory).read("a", "z"), [("a", b"new-a")]
            )

    def test_selected_compaction_rejects_too_many_retained_range_operations(self):
        with TemporaryDirectory() as directory:
            store = Store(directory)
            ranges = [
                {"lo": "a", "hi": "b", "gen": index}
                for index in range(1, MAX_RANGE_OPERATIONS + 2)
            ]
            run = store._write_segment(
                ranges=ranges,
                kind="range",
                generation=MAX_RANGE_OPERATIONS + 1,
            )
            store._publish([run])
            with self.assertRaises(ValueError):
                store.compact_selected([run["file"]], 0)
            self.assertEqual(store.active(), (run,))

    def test_range_deletion_endpoints_are_strict_and_survive_flush_and_reopen(self):
        with TemporaryDirectory() as directory:
            store = Store(directory)
            store.flush(
                {chr(ord("a") + index): bytes([index]) for index in range(14)}
            )
            store.delete_range("b", "m")
            self.assertEqual([key for key, _ in store.read("a", "n")], ["a", "m"])
            store.flush({"b": b"back"})
            reopened = Store(directory)
            self.assertEqual(
                reopened.read("a", "n"),
                [
                    ("a", b"\x00"),
                    ("b", b"back"),
                    ("m", b"\x0c"),
                ],
            )

    def test_corrupt_unselected_active_run_blocks_selected_compaction(self):
        with TemporaryDirectory() as directory:
            store = Store(directory)
            store.flush({"a": b"one"})
            store.flush({"b": b"two"})
            active = store.active()
            corrupt = Path(directory) / active[0]["file"]
            corrupt.write_bytes(corrupt.read_bytes().replace(b"6f6e65", b"626164"))
            manifest = store.manifest.read_bytes()
            files = set(Path(directory).glob("run-*"))
            with self.assertRaises(CorruptRun):
                store.compact_selected([active[1]["file"]], 1000)
            self.assertEqual(store.manifest.read_bytes(), manifest)
            self.assertEqual(set(Path(directory).glob("run-*")), files)
            self.assertEqual(list(Path(directory).glob(".stage-*")), [])

    def test_selected_compaction_validates_arguments_and_retains_range_obligation(self):
        with TemporaryDirectory() as directory:
            store = Store(directory)
            store.flush({"a": b"old", "b": b"old-b"})
            store.delete_range("a", "c")
            store.flush({"a": b"new"})
            active = store.active()
            with self.assertRaises(ValueError):
                store.compact_selected([], 10)
            with self.assertRaises(ValueError):
                store.compact_selected([active[0]["file"], active[0]["file"]], 10)
            with self.assertRaises(ValueError):
                store.compact_selected(["run-missing"], 10)
            with self.assertRaises(ValueError):
                store.compact_selected([active[0]["file"]], -1)

            # The selected old run contains b, so the selected range remains an
            # obligation even though b's latest point record is a tombstone.
            self.assertEqual(
                store.compact_selected([active[0]["file"], active[1]["file"]], 0), 2
            )
            self.assertEqual(len(store.active()), 2)
            replacement = store.active()[0]
            self.assertEqual(
                replacement.get("ranges"),
                [{"lo": "a", "hi": "c", "gen": 2}],
            )
            self.assertEqual(store.active()[1], active[2])
            self.assertEqual(store.read("a", "z"), [("a", b"new")])
            self.assertEqual(Store(directory).read("a", "z"), [("a", b"new")])

    def test_new_operations_enforce_active_run_and_range_limits(self):
        with TemporaryDirectory() as directory:
            store = Store(directory)
            for index in range(MAX_ACTIVE_RUNS):
                store.flush({f"k{index}": b"v"})
            with self.assertRaises(ValueError):
                store.delete_range("a", "z")

        with TemporaryDirectory() as directory:
            store = Store(directory)
            store.flush({"a": b"v"})
            for _ in range(MAX_ACTIVE_RUNS - 1):
                store.delete_range("a", "b")
            with self.assertRaises(ValueError):
                store.delete_range("a", "b")
