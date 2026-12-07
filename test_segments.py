from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from segments import CorruptRun, Store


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
