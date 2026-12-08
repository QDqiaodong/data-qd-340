"""Tests for page-sealed segments: Store.seal / read_local / repair_pages."""

import json
import os
from pathlib import Path
import subprocess
import sys
import unittest
from tempfile import TemporaryDirectory

import segments
from segments import (
    CorruptRun,
    Store,
    MAX_SEAL_PAGES,
    PAGE_MAX_BYTES,
    REPAIR_MAX_PAGES,
    REPAIR_IO_FACTOR,
    REPAIR_IO_SLACK,
)

PROJECT_DIR = Path(segments.__file__).resolve().parent


def build_two_page_store(directory, filler_bytes=12_000, counts=(15, 50, 80)):
    """Build the acceptance-shaped store: old k/m, then a sealed multi-page run."""
    store = Store(directory)
    store.flush({"k": b"old-k", "m": b"old-m"})
    nb, nk, nn = counts
    rows = {"a": b"new-a"}
    for i in range(nb):
        rows[f"b{i:05d}"] = bytes([i & 255]) * filler_bytes
    rows["k"] = b"new-k" + b"K" * 100
    for i in range(nk):
        rows[f"l{i:05d}"] = bytes([(i + 7) & 255]) * filler_bytes
    rows["m"] = b"new-m" + b"M" * 100
    for i in range(nn):
        rows[f"n{i:05d}"] = bytes([(i + 13) & 255]) * filler_bytes
    entry = store.flush(rows)
    return store, entry, rows


def page_for(pages, key):
    matches = [page for page in pages if page[2] <= key <= page[3]]
    assert matches, f"no page spans {key!r} in {pages}"
    return matches[0]


class SealTests(unittest.TestCase):
    def test_seal_layout_persistence_and_reseal(self):
        with TemporaryDirectory() as directory:
            store = Store(directory)
            store.flush({"a": b"alpha", "b": b"beta" * 1000, "c": None})
            entry = store.active()[-1]
            path = Path(directory) / entry["file"]
            original = path.read_bytes()

            pages = store.seal(entry["file"])
            self.assertIsInstance(pages, list)
            self.assertTrue(all(isinstance(page, tuple) and len(page) == 4
                                for page in pages))
            offsets = [page[0] for page in pages]
            self.assertEqual(offsets, sorted(offsets))
            self.assertEqual(len(offsets), len(set(offsets)))
            self.assertEqual(pages[0][0], 0)
            self.assertTrue(all(page[1] <= PAGE_MAX_BYTES for page in pages))
            self.assertLessEqual(len(pages), MAX_SEAL_PAGES)
            self.assertEqual(sum(page[1] for page in pages), len(original))
            self.assertEqual(
                [(p[0], p[1]) for p in pages],
                [(p["offset"], p["length"])
                 for p in json.loads((Path(directory) / "seal" /
                                      f"{entry['file']}.json").read_text())["pages"]],
            )
            # Re-seal returns the identical directory listing.
            self.assertEqual(store.seal(entry["file"]), pages)

            # Usable after reopen, with point tombstone semantics.
            reopened = Store(directory)
            self.assertEqual(
                reopened.read_local("a", "z"),
                [("a", b"alpha"), ("b", b"beta" * 1000)],
            )
            self.assertEqual(reopened.read_local("c", "d"), [])
            self.assertEqual(reopened.read("a", "z"),
                             reopened.read_local("a", "z"))

    def test_seal_validates_segment_against_manifest_first(self):
        with TemporaryDirectory() as directory:
            store = Store(directory)
            entry = store.flush({"a": b"healthy"})
            target = Path(directory) / entry["file"]
            target.write_bytes(target.read_bytes().replace(b"6865616c746879",
                                                            b"62726f6b656e"))
            with self.assertRaises(CorruptRun):
                store.seal(entry["file"])
            self.assertFalse((Path(directory) / "seal").exists())

    def test_seal_rejects_range_and_mixed_segments(self):
        with TemporaryDirectory() as directory:
            store = Store(directory)
            range_entry = store.delete_range("a", "z")
            with self.assertRaises(ValueError):
                store.seal(range_entry["file"])

            mixed = store._write_segment(
                points=[("p", b"v")],
                ranges=[{"lo": "a", "hi": "b", "gen": 2}],
                generation=2,
            )
            store._publish(store._runs() + [mixed])
            with self.assertRaises(ValueError):
                store.seal(mixed["file"])

    def test_seal_rejects_inactive_and_malformed_names(self):
        with TemporaryDirectory() as directory:
            store = Store(directory)
            entry = store.flush({"a": b"v"})
            store.compact()
            for bad in ("run-gone", "../manifest.json", "manifest.json",
                         "seal", 123, None, ""):
                with self.assertRaises(ValueError):
                    store.seal(bad)
            # The still-active compacted run is sealable.
            active = store.active()
            self.assertEqual(len(active), 1)
            self.assertTrue(store.seal(active[0]["file"]))

    def test_seal_rejects_key_over_128_utf8_bytes(self):
        with TemporaryDirectory() as directory:
            store = Store(directory)
            long_key = "é" * 100  # 200 UTF-8 bytes
            entry = store.flush({long_key: b"v"})
            with self.assertRaises(ValueError):
                store.seal(entry["file"])

    def test_seal_rejects_line_over_page_limit(self):
        with TemporaryDirectory() as directory:
            store = Store(directory)
            entry = store.flush({"k": b"x" * 40_000})  # hex line > 64 KiB
            with self.assertRaises(ValueError):
                store.seal(entry["file"])

    def test_seal_rejects_more_than_128_pages(self):
        with TemporaryDirectory() as directory:
            store = Store(directory)
            rows = {f"k{i:03d}": bytes([i & 255]) * 20_000 for i in range(130)}
            entry = store.flush(rows)
            with self.assertRaises(ValueError):
                store.seal(entry["file"])


class ReadLocalTests(unittest.TestCase):
    def test_read_local_parity_with_read_across_ranges_and_tombstones(self):
        with TemporaryDirectory() as directory:
            store = Store(directory)
            # Older run with same keys plus values that must lose.
            store.flush({"a": b"old-a", "k": b"old-k", "m": b"old-m",
                        "ghost": b"g"})
            # A range tombstone masks a later old-generation point.
            store.delete_range("ghost", "zzz")
            _, sealed_entry, rows = build_two_page_store(directory, filler_bytes=4000)
            # build_two_page_store also flushed old k/m; drop confusion by
            # using its returned store which already has the two setup runs.
            pages = store.seal(sealed_entry["file"])
            self.assertGreater(len(pages), 1)

            ranges_to_check = [
                ("a", "b"), ("a", "z"), ("k", "l"), ("m", "n"),
                ("k", "m"), ("b", "l"), ("n", "z"), ("", "z"),
                ("a", "a"), ("zzz", "zzzz"),
            ]
            for lo, hi in ranges_to_check:
                self.assertEqual(
                    store.read_local(lo, hi), store.read(lo, hi),
                    msg=f"mismatch for [{lo!r},{hi!r})",
                )
            reopened = Store(directory)
            for lo, hi in ranges_to_check:
                self.assertEqual(
                    reopened.read_local(lo, hi), reopened.read(lo, hi),
                    msg=f"reopen mismatch for [{lo!r},{hi!r})",
                )
            # The range tombstone hides "ghost" from the oldest run.
            self.assertEqual(store.read_local("g", "h"), [])

    def test_read_local_unsealed_run_is_fully_validated(self):
        with TemporaryDirectory() as directory:
            store = Store(directory)
            entry = store.flush({"a": b"healthy"})
            target = Path(directory) / entry["file"]
            target.write_bytes(target.read_bytes().replace(b"6865616c746879",
                                                            b"62726f6b656e"))
            with self.assertRaises(CorruptRun):
                store.read_local("a", "z")

    def test_read_local_catalog_corruption_raises(self):
        with TemporaryDirectory() as directory:
            store = Store(directory)
            entry = store.flush({"a": b"v"})
            store.seal(entry["file"])
            catalog = Path(directory) / "seal" / f"{entry['file']}.json"
            raw = catalog.read_bytes()
            catalog.write_bytes(raw[: len(raw) // 2])  # truncate
            with self.assertRaises(CorruptRun):
                store.read_local("a", "z")

    def test_read_local_missing_catalog_of_marked_run_raises(self):
        with TemporaryDirectory() as directory:
            store = Store(directory)
            entry = store.flush({"a": b"v", "b": b"w"})
            store.seal(entry["file"])
            # The trusted manifest records the seal marker.
            self.assertTrue(
                next(r for r in Store(directory).active()
                     if r["file"] == entry["file"]).get("sealed")
            )
            (Path(directory) / "seal" / f"{entry['file']}.json").unlink()
            with self.assertRaises(CorruptRun):
                store.read_local("a", "z")
            # Repair likewise refuses without the directory.
            with self.assertRaises(CorruptRun):
                store.repair_pages(entry["file"], {0: b"x"})

    def test_read_local_reads_only_intersecting_pages(self):
        with TemporaryDirectory() as directory:
            store, entry, _rows = build_two_page_store(directory)
            pages = store.seal(entry["file"])
            k_page = page_for(pages, "k")
            m_page = page_for(pages, "m")
            self.assertNotEqual(k_page[0], m_page[0])

            reads = []
            original_pread = os.pread

            def tracking_pread(fd, length, offset):
                data = original_pread(fd, length, offset)
                reads.append((offset, length))
                return data

            segments.os.pread = tracking_pread
            try:
                result = store.read_local("k", "l")
            finally:
                segments.os.pread = original_pread
            self.assertEqual(result, [("k", _rows["k"])])
            self.assertTrue(reads, "expected at least one page pread")
            page_ranges = {(p[0], p[1]) for p in pages}
            for offset, length in reads:
                self.assertIn((offset, length), page_ranges)
            # The m page must not have been read for a k-only query.
            self.assertNotIn((m_page[0], m_page[1]), reads)

    def test_corrupt_required_page_raises_even_with_older_same_key(self):
        with TemporaryDirectory() as directory:
            store = Store(directory)
            store.flush({"k": b"older-k"})
            entry = store.flush({"a": b"a", "k": b"newer-k"})
            pages = store.seal(entry["file"])
            k_page = page_for(pages, "k")
            target = Path(directory) / entry["file"]
            data = bytearray(target.read_bytes())
            off, length = k_page[0], k_page[1]
            data[off + 5] ^= 0xFF
            target.write_bytes(bytes(data))
            with self.assertRaises(CorruptRun):
                store.read_local("k", "l")
            with self.assertRaises(CorruptRun):
                store.read("k", "l")


class RepairValidationTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.directory = self._tmp.name
        self.store, self.entry, self.rows = build_two_page_store(self.directory)
        self.file = self.entry["file"]
        self.path = Path(self.directory) / self.file
        self.archive = self.path.read_bytes()
        self.pages = self.store.seal(self.file)
        self.k_page = page_for(self.pages, "k")
        self.m_page = page_for(self.pages, "m")
        self.k_off, self.k_len, _, _ = self.k_page
        self.m_off, self.m_len, _, _ = self.m_page
        self.k_bytes = self.archive[self.k_off:self.k_off + self.k_len]
        self.m_bytes = self.archive[self.m_off:self.m_off + self.m_len]

    def tearDown(self):
        self._tmp.cleanup()

    def _corrupt_pages(self, *pages):
        data = bytearray(self.path.read_bytes())
        for off, length in pages:
            data[off + 7] ^= 0xFF
        self.path.write_bytes(bytes(data))

    def test_argument_matrix_raises_value_error_without_mutation(self):
        manifest_before = self.store.manifest.read_bytes()
        catalog_before = (Path(self.directory) / "seal" /
                          f"{self.file}.json").read_bytes()
        good = {self.k_off: self.k_bytes}
        bad_calls = [
            lambda: self.store.repair_pages(self.file, good, checkpoint=123),
            lambda: self.store.repair_pages("run-missing", good),
            lambda: self.store.repair_pages("../x", good),
            lambda: self.store.repair_pages(self.file, [good]),
            lambda: self.store.repair_pages(self.file, {}),
            lambda: self.store.repair_pages(
                self.file, {self.k_off: self.k_bytes, self.m_off: self.m_bytes,
                            **{p[0]: self.archive[p[0]:p[0] + p[1]]
                               for p in self.pages[2:6]}}),
            lambda: self.store.repair_pages(self.file, {str(self.k_off): self.k_bytes}),
            lambda: self.store.repair_pages(self.file, {True: self.k_bytes}),
            lambda: self.store.repair_pages(self.file, {self.k_off: "not-bytes"}),
            lambda: self.store.repair_pages(self.file, {999_999_999: self.k_bytes}),
        ]
        for call in bad_calls:
            with self.assertRaises(ValueError):
                call()
        self.assertEqual(self.store.manifest.read_bytes(), manifest_before)
        self.assertEqual(
            (Path(self.directory) / "seal" / f"{self.file}.json").read_bytes(),
            catalog_before)
        self.assertEqual(
            [p.name for p in (Path(self.directory) / "seal").iterdir()
             if p.name.startswith(".repair-")],
            [])

    def test_length_and_checksum_mismatch_are_corruptrun_and_atomic(self):
        before = self.path.read_bytes()
        with self.assertRaises(CorruptRun):
            self.store.repair_pages(self.file, {self.k_off: b"x" * (self.k_len + 1)})
        wrong_len_same = bytearray(self.k_bytes)
        wrong_len_same[0] ^= 0xFF  # same length, bad checksum
        with self.assertRaises(CorruptRun):
            self.store.repair_pages(self.file, {self.k_off: bytes(wrong_len_same)})
        # Mixed valid + invalid batch changes nothing.
        bad_m = bytearray(self.m_bytes)
        bad_m[3] ^= 0xFF
        with self.assertRaises(CorruptRun):
            self.store.repair_pages(
                self.file, {self.k_off: self.k_bytes,
                             self.m_off: bytes(bad_m)})
        self.assertEqual(self.path.read_bytes(), before)
        self.assertEqual(
            [p.name for p in (Path(self.directory) / "seal").iterdir()
             if p.name.startswith(".repair-")],
            [])

    def test_target_missing_and_size_change(self):
        self.path.unlink()
        with self.assertRaises(CorruptRun):
            self.store.repair_pages(self.file, {self.k_off: self.k_bytes})

    def test_target_size_change_detected(self):
        self.path.write_bytes(self.path.read_bytes() + b"\n")
        with self.assertRaises(CorruptRun):
            self.store.repair_pages(self.file, {self.k_off: self.k_bytes})

    def test_missing_catalog_is_corruptrun(self):
        (Path(self.directory) / "seal" / f"{self.file}.json").unlink()
        with self.assertRaises(CorruptRun):
            self.store.repair_pages(self.file, {self.k_off: self.k_bytes})

    def test_successful_repair_restores_and_old_read_accepts(self):
        self._corrupt_pages((self.k_off, self.k_len), (self.m_off, self.m_len))
        with self.assertRaises(CorruptRun):
            self.store.read_local("k", "l")
        submitted = self.store.repair_pages(
            self.file, {self.m_off: self.m_bytes, self.k_off: self.k_bytes})
        self.assertEqual(submitted, 2)
        self.assertEqual(self.path.read_bytes(), self.archive)
        self.assertEqual(self.store.read_local("k", "l"),
                         [("k", self.rows["k"])])
        self.assertEqual(self.store.read_local("m", "n"),
                         [("m", self.rows["m"])])
        self.assertEqual(self.store.read("a", "z"),
                         self.store.read_local("a", "z"))
        # Manifest checksums and name are untouched and now validate.
        entry = next(r for r in self.store.active() if r["file"] == self.file)
        self.assertEqual(entry["sha256"], segments.sha256(self.archive).hexdigest())
        self.assertEqual(list((Path(self.directory) / "seal").iterdir()),
                         [Path(self.directory) / "seal" / f"{self.file}.json"])

    def test_single_page_repair(self):
        self._corrupt_pages((self.k_off, self.k_len))
        self.assertEqual(self.store.repair_pages(self.file, {self.k_off: self.k_bytes}), 1)
        self.assertEqual(self.store.read_local("k", "l"), [("k", self.rows["k"])])

    def test_four_page_batch_and_five_rejected(self):
        chosen = self.pages[:4]
        replacements = {p[0]: self.archive[p[0]:p[0] + p[1]] for p in chosen}
        self.assertEqual(self.store.repair_pages(self.file, replacements), 4)
        with self.assertRaises(ValueError):
            self.store.repair_pages(
                self.file,
                {p[0]: self.archive[p[0]:p[0] + p[1]]
                 for p in self.pages[: REPAIR_MAX_PAGES + 1]})

    def test_callback_fires_once_and_exception_preserves_state(self):
        self._corrupt_pages((self.k_off, self.k_len))
        events = []

        def checkpoint(stage):
            events.append(stage)
            raise RuntimeError("callback boom")

        with self.assertRaises(RuntimeError, msg="callback exception must propagate"):
            self.store.repair_pages(self.file, {self.k_off: self.k_bytes},
                                    checkpoint=checkpoint)
        self.assertEqual(events, ["page_written"])
        # Pre-repair state maintained: page still corrupt, no session files.
        with self.assertRaises(CorruptRun):
            self.store.read_local("k", "l")
        self.assertEqual(
            [p.name for p in (Path(self.directory) / "seal").iterdir()
             if p.name.startswith(".repair-")],
            [])
        # Retry without callback succeeds.
        self.assertEqual(self.store.repair_pages(self.file, {self.k_off: self.k_bytes}), 1)
        self.assertEqual(self.store.read_local("k", "l"), [("k", self.rows["k"])])

    def test_io_bound_under_kernel_accounting(self):
        self._corrupt_pages((self.k_off, self.k_len), (self.m_off, self.m_len))
        p_total = self.k_len + self.m_len

        def proc_io():
            data = {}
            for line in Path("/proc/self/io").read_text().splitlines():
                key, value = line.split(":")
                data[key.strip()] = int(value.strip())
            return data

        before = proc_io()
        submitted = self.store.repair_pages(
            self.file, {self.k_off: self.k_bytes, self.m_off: self.m_bytes})
        after = proc_io()
        self.assertEqual(submitted, 2)
        io_bytes = (after["rchar"] - before["rchar"]) + (after["wchar"] - before["wchar"])
        bound = REPAIR_IO_FACTOR * p_total + REPAIR_IO_SLACK
        self.assertLessEqual(io_bytes, bound,
                             f"kernel IO {io_bytes} exceeds bound {bound}")

    def test_callback_kill_in_subprocess_leaves_prerepair_state_and_retry(self):
        self._corrupt_pages((self.k_off, self.k_len), (self.m_off, self.m_len))
        args_path = Path(self.directory) / "kill_args.json"
        args_path.write_text(json.dumps({
            "dir": self.directory,
            "file": self.file,
            "replacements": {
                str(self.k_off): self.k_bytes.hex(),
                str(self.m_off): self.m_bytes.hex(),
            },
        }))
        runner = (
            "import json, os, sys\n"
            f"sys.path.insert(0, {str(PROJECT_DIR)!r})\n"
            "from segments import Store\n"
            "args = json.load(open(sys.argv[1]))\n"
            "store = Store(args['dir'])\n"
            "repl = {int(k): bytes.fromhex(v) "
            "for k, v in args['replacements'].items()}\n"
            "def cp(stage):\n"
            "    assert stage == 'page_written'\n"
            "    os._exit(9)\n"
            "store.repair_pages(args['file'], repl, checkpoint=cp)\n"
        )
        proc = subprocess.run(
            [sys.executable, "-B", "-c", runner, str(args_path)],
            capture_output=True, text=True, timeout=60,
        )
        self.assertEqual(proc.returncode, 9, proc.stderr)
        # Reopen sees both pages still bad.
        reopened = Store(self.directory)
        with self.assertRaises(CorruptRun):
            reopened.read_local("k", "l")
        with self.assertRaises(CorruptRun):
            reopened.read_local("m", "n")
        self.assertEqual(self.path.read_bytes(), self._corrupted_bytes())
        # Retry succeeds and values are correct.
        self.assertEqual(
            reopened.repair_pages(
                self.file, {self.k_off: self.k_bytes, self.m_off: self.m_bytes}), 2)
        self.assertEqual(reopened.read_local("k", "l"), [("k", self.rows["k"])])
        self.assertEqual(reopened.read_local("m", "n"), [("m", self.rows["m"])])

    def _corrupted_bytes(self):
        data = bytearray(self.archive)
        for off, length in ((self.k_off, self.k_len), (self.m_off, self.m_len)):
            data[off + 7] ^= 0xFF
        return bytes(data)

    def test_journal_recovery_completes_interrupted_commit(self):
        # Simulate a crash after staging + journal but during/after commit.
        self._corrupt_pages((self.k_off, self.k_len))
        session = "deadbeef"
        stage_name = f".repair-{session}.stage"
        journal_name = f".repair-{session}.json"
        seal_dir = Path(self.directory) / "seal"
        (seal_dir / stage_name).write_bytes(self.k_bytes)
        (seal_dir / journal_name).write_text(json.dumps({
            "version": 1,
            "file": self.file,
            "segment_bytes": self.entry["bytes"],
            "stage": stage_name,
            "slots": [{"offset": self.k_off, "stage_offset": 0,
                       "length": self.k_len}],
        }))
        self.store._recover_repair_sessions()
        self.assertEqual(self.path.read_bytes(), self.archive)
        self.assertFalse((seal_dir / journal_name).exists())
        self.assertFalse((seal_dir / stage_name).exists())
        self.assertEqual(self.store.read_local("k", "l"), [("k", self.rows["k"])])


class CompactionReclaimIntegrationTests(unittest.TestCase):
    def test_compact_and_reclaim_remove_sealed_page_data(self):
        with TemporaryDirectory() as directory:
            store, entry, rows = build_two_page_store(directory, filler_bytes=2000)
            file_name = entry["file"]
            pages = store.seal(file_name)
            self.assertTrue(pages)
            # The healthy sealed segment is fully accepted by old compaction.
            self.assertEqual(store.compact(), 2)
            reclaimed = store.reclaim()
            self.assertGreater(reclaimed, 0)
            self.assertFalse((Path(directory) / file_name).exists())
            self.assertFalse((Path(directory) / "seal" / f"{file_name}.json").exists())
            seal_dir = Path(directory) / "seal"
            self.assertFalse(seal_dir.exists() and any(seal_dir.iterdir()))
            reopened = Store(directory)
            self.assertEqual(reopened.read("k", "l"), [("k", rows["k"])])
            self.assertEqual(reopened.read("m", "n"), [("m", rows["m"])])
            self.assertEqual(reopened.read_local("a", "b"), [("a", rows["a"])])

    def test_scale_with_32_runs_and_64_range_tombstones(self):
        with TemporaryDirectory() as directory:
            store = Store(directory)
            for i in range(30):
                store.flush({f"point{i:02d}": bytes([i])})
            sealed_entry = store.flush({"k": b"sealed-k"})
            pages = store.seal(sealed_entry["file"])
            self.assertTrue(pages)
            # One run carrying 64 retained range tombstones (generation 32),
            # one of which masks the older sealed "k" point.
            ranges = [
                {"lo": f"za{i:02d}", "hi": f"zb{i:02d}", "gen": 32}
                for i in range(63)
            ]
            ranges.append({"lo": "k", "hi": "l", "gen": 32})
            range_entry = store._write_segment(
                ranges=ranges, kind="range", generation=32)
            store._publish(store._runs() + [range_entry])
            reopened = Store(directory)
            self.assertEqual(len(reopened.active()), 32)
            total_ranges = sum(len(run.get("ranges", [])) for run in reopened.active())
            self.assertEqual(total_ranges, 64)
            # The generation-32 range hides the generation-31 sealed k.
            self.assertEqual(reopened.read_local("k", "l"), [])
            # A later point write revives k and is visible through read_local.
            store.flush({"k": b"revived"})
            self.assertEqual(Store(directory).read_local("k", "l"),
                             [("k", b"revived")])


if __name__ == "__main__":
    unittest.main(verbosity=2)
