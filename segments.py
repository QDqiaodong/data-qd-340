"""A local ordered-run store with atomic manifest replacement."""

from collections.abc import Mapping
from contextlib import closing, contextmanager
import fcntl
from hashlib import sha256
import hmac
import json
import os
from pathlib import Path
import shutil
from tempfile import NamedTemporaryFile
from uuid import uuid4


MAX_ACTIVE_RUNS = 32
MAX_RANGE_OPERATIONS = 64
MAX_RANGE_FILE_BYTES = 64 * 1024
COMPACTION_DISK_SLACK = 256 * 1024

PARTITION_KEY_MAX_BYTES = 128
MOVE_MAX_START_RUNS = 16
MOVE_MAX_START_RANGE_TOMBSTONES = 32
MOVE_MAX_CHANGES = 8
MOVE_MAX_BATCH_KEYS = 32
MOVE_MAX_VALUE_BYTES = 1024 * 1024
MOVE_SWITCH_IO_BUDGET = 256 * 1024

PARTITION_METADATA = "partition.json"
ROOT_LOCK_FILE = "root.lock"
MOVE_LOCK_FILE = "move.lock"
MOVE_STATE_FILE = "move.json"
MOVE_JOURNAL_FILE = "move-journal.jsonl"

# Page-sealed segments (Store.seal / Store.read_local / Store.repair_pages).
SEAL_DIR = "seal"
SEAL_DIRECTORY_VERSION = 1
PAGE_MAX_BYTES = 64 * 1024
MAX_SEAL_PAGES = 128
REPAIR_MAX_PAGES = 4
REPAIR_IO_FACTOR = 6
REPAIR_IO_SLACK = 512 * 1024
SEAL_TEMP_PREFIX = ".seal-stage-"
REPAIR_SESSION_PREFIX = ".repair-"


class CorruptRun(IOError):
    pass


class Store:
    def __init__(self, directory):
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self.manifest = self.directory / "manifest.json"
        # Observability counters for the most recent repair_pages call
        # (internal byte accounting; the protocol itself is bounded by the
        # REPAIR_IO_FACTOR / REPAIR_IO_SLACK contract).
        self.last_repair_io = None
        self.last_repair_candidate_bytes = 0
        with self._locked():
            if not self.manifest.exists():
                self._publish([])

    @contextmanager
    def _locked(self):
        with (self.directory / "lock").open("ab") as file:
            fcntl.flock(file, fcntl.LOCK_EX)
            yield

    @contextmanager
    def _temporary(self):
        with NamedTemporaryFile(prefix=".stage-", dir=self.directory, delete=False) as file:
            path = Path(file.name)
            try:
                yield file, path
            finally:
                path.unlink(missing_ok=True)

    def _publish(self, runs, cap=None, new_file_bytes=0):
        payload = json.dumps(runs).encode("utf-8")
        if cap is not None and new_file_bytes + len(payload) > cap:
            raise BufferError("compaction disk budget exceeded by manifest")
        with self._temporary() as (file, path):
            file.write(payload)
            file.flush()
            os.fsync(file.fileno())
            os.replace(path, self.manifest)

    def _runs(self):
        try:
            runs = json.loads(self.manifest.read_bytes())
            if not isinstance(runs, list) or not all(isinstance(run, dict) for run in runs):
                raise ValueError("manifest must contain a list of run objects")
            return runs
        except (OSError, TypeError, ValueError, json.JSONDecodeError) as exc:
            raise CorruptRun("manifest.json") from exc

    def _validate_run_entry(self, run):
        try:
            name = run["file"]
            if type(name) is not str or not name.startswith("run-") or "/" in name or name in {".", ".."}:
                raise ValueError("invalid run file name")
            if type(run["sha256"]) is not str or len(run["sha256"]) != 64:
                raise ValueError("invalid sha256")
            bytes.fromhex(run["sha256"])
            if type(run["bytes"]) is not int or run["bytes"] < 0:
                raise ValueError("invalid byte count")
            if "gen" in run and (type(run["gen"]) is not int or run["gen"] < 1):
                raise ValueError("invalid generation")
            if run.get("kind") not in (None, "range"):
                raise ValueError("unknown run kind")
            ranges = run.get("ranges", [])
            if type(ranges) is not list or not all(
                isinstance(deletion, dict)
                and type(deletion.get("lo")) is str
                and type(deletion.get("hi")) is str
                and type(deletion.get("gen")) is int
                for deletion in ranges
            ):
                raise ValueError("invalid range metadata")
        except (KeyError, TypeError, ValueError) as exc:
            raise CorruptRun(run.get("file", "manifest.json")) from exc

    @staticmethod
    def _valid_endpoint(endpoint):
        return (
            type(endpoint) is str
            and len(endpoint.encode("utf-8")) <= 128
        )

    @staticmethod
    def _line_bytes(key, value):
        value = value.hex() if value is not None else None
        return len(json.dumps([key, value]).encode("utf-8") + b"\n")

    @staticmethod
    def _range_line_bytes(deletion):
        return len(json.dumps({
            "lo": deletion["lo"],
            "hi": deletion["hi"],
            "gen": deletion["gen"],
        }).encode("utf-8") + b"\n")

    def _with_generations(self, runs):
        normalized = []
        previous_generation = 0
        for index, run in enumerate(runs):
            self._validate_run_entry(run)
            generation = run.get("gen", index + 1)
            if type(generation) is not int or generation <= previous_generation:
                raise CorruptRun("invalid run generation")
            copied = dict(run)
            copied["gen"] = generation
            normalized.append(copied)
            previous_generation = generation
        return normalized

    def _write_segment(self, points=(), ranges=(), kind=None, generation=None,
                       cap=None, enforce_range_file_limit=False):
        points = tuple(points)
        ranges = tuple(ranges)
        planned_lines = [
            self._range_line_bytes(deletion) for deletion in ranges
        ]
        planned_lines.extend(
            self._line_bytes(key, value) for key, value in points
        )
        size = sum(planned_lines)
        if not size:
            return None
        if cap is not None and size > cap:
            raise BufferError("compaction disk budget exceeded by replacement")
        if enforce_range_file_limit and size > MAX_RANGE_FILE_BYTES:
            raise ValueError("range tombstone segment exceeds 64 KiB")

        with self._temporary() as (file, path):
            digest = sha256()
            for deletion in ranges:
                line = json.dumps({
                    "lo": deletion["lo"],
                    "hi": deletion["hi"],
                    "gen": deletion["gen"],
                }).encode("utf-8") + b"\n"
                digest.update(line)
                file.write(line)

            for key, value in points:
                line = json.dumps(
                    [key, value.hex() if value is not None else None]
                ).encode("utf-8") + b"\n"
                digest.update(line)
                file.write(line)

            if file.tell() != size:
                raise CorruptRun("replacement size calculation failed")
            file.flush()
            os.fsync(file.fileno())
            name = "run-" + uuid4().hex
            final_path = self.directory / name
            os.replace(path, final_path)

        entry = {"file": name, "sha256": digest.hexdigest(), "bytes": size}
        if kind is not None:
            entry["kind"] = kind
        if generation is not None:
            entry["gen"] = generation
        if ranges:
            entry["ranges"] = [dict(deletion) for deletion in ranges]
        return entry

    def _write(self, rows):
        return self._write_segment(points=sorted(rows))

    def _load_segment(self, run):
        points = []
        ranges = []
        digest = sha256()
        previous_key = None
        path = self.directory / run["file"]
        try:
            if path.parent != self.directory:
                raise ValueError("run file escapes the store directory")
        except (TypeError, ValueError) as exc:
            raise CorruptRun(run.get("file", str(path))) from exc
        try:
            with path.open("rb") as file:
                for line in file:
                    digest.update(line)
                    record = json.loads(line)
                    if isinstance(record, dict):
                        if set(record) != {"lo", "hi", "gen"}:
                            raise ValueError("invalid range record")
                        lo, hi, generation = record["lo"], record["hi"], record["gen"]
                        if not self._valid_endpoint(lo) or not self._valid_endpoint(hi):
                            raise ValueError("invalid range endpoint")
                        if not lo < hi or type(generation) is not int or generation < 1:
                            raise ValueError("invalid range record")
                        ranges.append({"lo": lo, "hi": hi, "gen": generation})
                    elif isinstance(record, list) and len(record) == 2:
                        key, encoded_value = record
                        if not isinstance(key, str):
                            raise ValueError("run keys must be strings")
                        if previous_key is not None and key <= previous_key:
                            raise ValueError("run keys are not in strictly increasing order")
                        previous_key = key
                        if encoded_value is None:
                            value = None
                        elif not isinstance(encoded_value, str):
                            raise ValueError("run values must be hex strings or null")
                        else:
                            value = bytes.fromhex(encoded_value)
                        points.append((key, value))
                    else:
                        raise ValueError("unrecognized run record")
            if digest.hexdigest() != run["sha256"]:
                raise ValueError("checksum mismatch")
            if path.stat().st_size != run["bytes"]:
                raise ValueError("file size mismatch")
            if ranges != run.get("ranges", []):
                raise ValueError("range metadata mismatch")
            if run.get("kind") == "range" and points:
                raise ValueError("range-only run contains point records")
            if run.get("kind") not in (None, "range"):
                raise ValueError("unknown run kind")
            return points, ranges
        except CorruptRun:
            raise
        except (OSError, TypeError, ValueError, json.JSONDecodeError) as exc:
            raise CorruptRun(run.get("file", str(path))) from exc

    def _load_state(self, runs):
        state = []
        for run in self._with_generations(runs):
            points, ranges = self._load_segment(run)
            for deletion in ranges:
                if deletion["gen"] > run["gen"]:
                    raise CorruptRun(run["file"])
            state.append({
                "run": run,
                "gen": run["gen"],
                "points": points,
                "ranges": ranges,
            })
        return state

    @staticmethod
    def _covered(key, point_generation, ranges):
        return any(
            deletion["gen"] > point_generation
            and deletion["lo"] <= key < deletion["hi"]
            for deletion in ranges
        )

    @staticmethod
    def _point_winners(state):
        winners = {}
        for index, item in enumerate(state):
            for key, value in item["points"]:
                winners[key] = (item["gen"], value, index)
        return winners

    def _live_rows(self, state):
        ranges = [deletion for item in state for deletion in item["ranges"]]
        winners = self._point_winners(state)
        for key in sorted(winners):
            generation, value, _ = winners[key]
            if value is not None and not self._covered(key, generation, ranges):
                yield key, value

    def flush(self, changes):
        """Append a batch mapping string keys to bytes or deletion markers (None).

        Returns the published run entry, or None when the batch was empty.
        """
        rows = tuple(changes.items())
        if any(type(key) is not str or (value is not None and type(value) is not bytes)
               for key, value in rows):
            raise ValueError("expected string keys and bytes or None")
        with self._locked():
            runs = self._runs()
            normalized = self._with_generations(runs)
            run = self._write(sorted(rows))
            if run is not None:
                try:
                    run["gen"] = normalized[-1]["gen"] + 1 if normalized else 1
                    self._publish(normalized + [run])
                except Exception:
                    (self.directory / run["file"]).unlink(missing_ok=True)
                    raise
            return run

    def read(self, lo, hi):
        """Read [lo, hi) and validate every active run before returning results."""
        if not self._valid_endpoint(lo) or not self._valid_endpoint(hi):
            raise ValueError("range endpoints must be strings of at most 128 UTF-8 bytes")
        with self._locked():
            state = self._load_state(self._runs())
            ranges = [deletion for item in state for deletion in item["ranges"]]
            winners = self._point_winners(state)
            result = []
            for key in sorted(winners):
                if not lo <= key < hi:
                    continue
                generation, value, _ = winners[key]
                if value is not None and not self._covered(key, generation, ranges):
                    result.append((key, value))
            return result

    def delete_range(self, lo, hi):
        """Atomically delete all current point values with keys in [lo, hi)."""
        if not self._valid_endpoint(lo) or not self._valid_endpoint(hi) or not lo < hi:
            raise ValueError("expected lo < hi, both strings of at most 128 UTF-8 bytes")
        with self._locked():
            runs = self._runs()
            state = self._load_state(runs)
            if len(state) >= MAX_ACTIVE_RUNS:
                raise ValueError("active run limit exceeded")
            range_operations = sum(len(item["ranges"]) for item in state)
            if range_operations >= MAX_RANGE_OPERATIONS:
                raise ValueError("range-tombstone operation limit exceeded")

            normalized = self._with_generations(runs)
            generation = normalized[-1]["gen"] + 1 if normalized else 1
            deletion = {"lo": lo, "hi": hi, "gen": generation}
            entry = None
            try:
                entry = self._write_segment(
                    ranges=(deletion,),
                    kind="range",
                    generation=generation,
                    enforce_range_file_limit=True,
                )
                self._publish(normalized + [entry])
            except Exception:
                if entry is not None:
                    (self.directory / entry["file"]).unlink(missing_ok=True)
                raise
            return entry

    def compact_selected(self, files, budget):
        """Compact selected active files, subject to a JSON-line byte budget."""
        if isinstance(files, str) or not isinstance(files, (list, tuple, set, frozenset)):
            raise ValueError("files must be a non-empty sequence of active file names")
        names = tuple(files)
        if not names:
            raise ValueError("files must be non-empty")
        if any(type(name) is not str for name in names):
            raise ValueError("file names must be strings")
        if len(set(names)) != len(names):
            raise ValueError("files must not contain duplicates")
        if type(budget) is not int or budget < 0:
            raise ValueError("budget must be a non-negative integer")

        with self._locked():
            runs = self._runs()
            by_file = {run["file"]: index for index, run in enumerate(runs)}
            if any(name not in by_file for name in names):
                raise ValueError("all files must be active")
            selected = {by_file[name] for name in names}

            selected_files = set(names)
            state = self._load_state(runs)
            selected_state = {
                index for index, item in enumerate(state)
                if item["run"]["file"] in selected_files
            }
            if len(state) > MAX_ACTIVE_RUNS:
                raise ValueError("active run limit exceeded")
            range_operations = sum(len(item["ranges"]) for item in state)
            if range_operations > MAX_RANGE_OPERATIONS:
                raise ValueError("range-tombstone operation limit exceeded")

            all_ranges = [
                deletion for item in state for deletion in item["ranges"]
            ]
            winners = self._point_winners(state)
            outside_points = {}
            outside_live_values = set()
            selected_value_points = {}
            for index, item in enumerate(state):
                for key, value in item["points"]:
                    if index in selected_state and value is not None:
                        selected_value_points.setdefault(key, []).append(
                            (item["gen"], value)
                        )
                    elif index not in selected_state:
                        outside_points[key] = (item["gen"], value)
                        if value is not None:
                            outside_live_values.add(key)
            for key in list(outside_live_values):
                generation, _ = outside_points[key]
                if self._covered(key, generation, all_ranges):
                    outside_live_values.remove(key)

            output_points = {}
            budgeted_bytes = 0
            for key, (generation, value, owner) in winners.items():
                if owner not in selected_state:
                    continue
                if value is not None and not self._covered(key, generation, all_ranges):
                    output_points[key] = value
                    budgeted_bytes += self._line_bytes(key, value)
                    continue

                outside = outside_points.get(key)
                if (
                    outside is not None
                    and outside[1] is not None
                    and not self._covered(key, outside[0], all_ranges)
                ):
                    output_points[key] = None
                    budgeted_bytes += self._line_bytes(key, None)

            if budgeted_bytes > budget:
                raise BufferError("selected compaction requires a larger budget")
            cap = 2 * budget + COMPACTION_DISK_SLACK

            retained_ranges = []
            selected_ranges = [
                deletion
                for index, item in enumerate(state)
                if index in selected_state
                for deletion in item["ranges"]
            ]

            def another_range_masks(key, point_generation, current):
                for other in all_ranges:
                    if other is current or not other["lo"] <= key < other["hi"]:
                        continue
                    if point_generation < current["gen"]:
                        if other["gen"] > point_generation:
                            return True
                    elif other["gen"] > current["gen"]:
                        return True
                return False

            for deletion in selected_ranges:
                necessary = False

                for key in outside_live_values:
                    generation, value = outside_points[key]
                    if (
                        deletion["lo"] <= key < deletion["hi"]
                        and not another_range_masks(key, generation, deletion)
                    ):
                        necessary = True
                        break
                if not necessary:
                    for key, values in selected_value_points.items():
                        for generation, value in values:
                            if deletion["lo"] <= key < deletion["hi"]:
                                if generation < deletion["gen"]:
                                    if not another_range_masks(key, generation, deletion):
                                        necessary = True
                                        break
                                elif (
                                    key not in output_points
                                    and not another_range_masks(
                                        key, generation, deletion
                                    )
                                ):
                                    necessary = True
                                    break
                        if necessary:
                            break
                if necessary:
                    retained_ranges.append(deletion)
            retained_ranges.sort(key=lambda deletion: deletion["gen"])

            if not output_points and not retained_ranges:
                replacement = None
            else:
                replacement_generation = max(state[index]["gen"] for index in selected)
                replacement = self._write_segment(
                    points=sorted(output_points.items()),
                    ranges=retained_ranges,
                    kind="range" if not output_points else None,
                    generation=replacement_generation,
                    cap=cap,
                )

            new_runs = []
            latest_selected = max(selected)
            try:
                for index, item in enumerate(state):
                    if index not in selected:
                        new_runs.append(item["run"])
                    if index == latest_selected and replacement is not None:
                        new_runs.append(replacement)
                self._publish(
                    new_runs,
                    cap=cap,
                    new_file_bytes=replacement["bytes"] if replacement else 0,
                )
            except Exception:
                if replacement is not None:
                    (self.directory / replacement["file"]).unlink(missing_ok=True)
                raise
            return len(names)

    def compact(self):
        """Validate and merge every active run before replacing the manifest."""
        with self._locked():
            runs = self._runs()
            if not runs:
                return 0
            state = self._load_state(runs)
            with closing(self._live_rows(state)) as rows:
                replacement = self._write_segment(
                    points=tuple(rows),
                    generation=max(item["gen"] for item in state),
                )
            try:
                self._publish([replacement] if replacement else [])
            except Exception:
                if replacement is not None:
                    (self.directory / replacement["file"]).unlink(missing_ok=True)
                raise
            return len(runs)

    def active(self):
        with self._locked():
            return tuple(self._runs())

    def reclaim(self):
        with self._locked():
            active = {run["file"] for run in self._runs()}
            candidates = set(self.directory.glob("run-*")) | set(self.directory.glob(".stage-*"))
            reclaimed = 0
            for candidate in candidates:
                if candidate.name not in active:
                    try:
                        reclaimed += candidate.stat().st_size
                    except OSError:
                        pass
                    candidate.unlink(missing_ok=True)
            # Page directories and repair staging belong to individual run
            # files.  Keep the catalog of every still-active sealed run;
            # everything else under seal/ is retired page data or an
            # interrupted repair session and may be removed.
            seal_dir = self._seal_dir()
            if seal_dir.is_dir():
                for artifact in list(seal_dir.iterdir()):
                    if not artifact.is_file():
                        continue
                    name = artifact.name
                    keep = False
                    if name.startswith("run-") and name.endswith(".json"):
                        run_name = name[: -len(".json")]
                        keep = run_name in active
                    if not keep:
                        try:
                            reclaimed += artifact.stat().st_size
                        except OSError:
                            pass
                        artifact.unlink(missing_ok=True)
                try:
                    seal_dir.rmdir()
                except OSError:
                    pass
            return reclaimed

    # ------------------------------------------------------------------
    # Page-sealed segments: seal / read_local / repair_pages
    # ------------------------------------------------------------------
    @staticmethod
    def _valid_run_name(name):
        return (
            type(name) is str
            and name.startswith("run-")
            and "/" not in name
            and "\x00" not in name
            and name not in {".", ".."}
            and len(name.encode("utf-8")) <= 255
        )

    def _seal_dir(self):
        return self.directory / SEAL_DIR

    def _seal_catalog_path(self, file):
        return self._seal_dir() / f"{file}.json"

    @staticmethod
    def _catalog_canonical(body):
        return json.dumps(
            body, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        ).encode("utf-8")

    def _write_seal_catalog(self, run, pages):
        body = {
            "version": SEAL_DIRECTORY_VERSION,
            "file": run["file"],
            "segment_sha256": run["sha256"],
            "segment_bytes": run["bytes"],
            "pages": pages,
        }
        directory_digest = sha256(self._catalog_canonical(body)).hexdigest()
        envelope = dict(body)
        envelope["dir_sha256"] = directory_digest
        data = json.dumps(
            envelope, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        ).encode("utf-8") + b"\n"
        seal_dir = self._seal_dir()
        seal_dir.mkdir(parents=True, exist_ok=True)
        with NamedTemporaryFile(
            prefix=SEAL_TEMP_PREFIX, dir=seal_dir, delete=False
        ) as handle:
            temporary = Path(handle.name)
            try:
                handle.write(data)
                handle.flush()
                os.fsync(handle.fileno())
                os.replace(temporary, self._seal_catalog_path(run["file"]))
            except BaseException:
                temporary.unlink(missing_ok=True)
                raise

    def _load_seal_catalog(self, run):
        """Load and fully validate a page directory against the current manifest.

        Any structural, binding or self-checksum problem raises
        :class:`CorruptRun`; a missing catalog is a corrupted/unusable
        directory for repair and sealed reads.
        """
        path = self._seal_catalog_path(run["file"])
        try:
            raw = path.read_bytes()
        except OSError as exc:
            raise CorruptRun(f"{run['file']}:page-directory") from exc
        try:
            envelope = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise CorruptRun(f"{run['file']}:page-directory") from exc
        if not isinstance(envelope, dict):
            raise CorruptRun(f"{run['file']}:page-directory")
        try:
            stored_digest = envelope.get("dir_sha256")
            body = {key: value for key, value in envelope.items()
                    if key != "dir_sha256"}
            expected_digest = sha256(self._catalog_canonical(body)).hexdigest()
            if (
                type(stored_digest) is not str
                or not hmac.compare_digest(stored_digest, expected_digest)
            ):
                raise ValueError("page directory checksum mismatch")
            if envelope.get("version") != SEAL_DIRECTORY_VERSION:
                raise ValueError("unsupported page directory version")
            if envelope.get("file") != run["file"]:
                raise ValueError("page directory file binding mismatch")
            if envelope.get("segment_sha256") != run["sha256"]:
                raise ValueError("page directory manifest digest binding mismatch")
            if envelope.get("segment_bytes") != run["bytes"]:
                raise ValueError("page directory size binding mismatch")
            pages = envelope.get("pages")
            if type(pages) is not list or not (1 <= len(pages) <= MAX_SEAL_PAGES):
                raise ValueError("invalid page count")
            covered = 0
            for page in pages:
                if not isinstance(page, dict):
                    raise ValueError("invalid page entry")
                offset = page["offset"]
                length = page["length"]
                page_digest = page["sha256"]
                first_key = page["first_key"]
                last_key = page["last_key"]
                if type(offset) is not int or isinstance(offset, bool) or offset != covered:
                    raise ValueError("page offsets are not contiguous")
                if (
                    type(length) is not int or isinstance(length, bool)
                    or not 1 <= length <= PAGE_MAX_BYTES
                ):
                    raise ValueError("invalid page length")
                if covered + length > run["bytes"]:
                    raise ValueError("page extends past segment end")
                if type(page_digest) is not str or len(page_digest) != 64:
                    raise ValueError("invalid page checksum")
                bytes.fromhex(page_digest)
                if type(first_key) is not str or type(last_key) is not str:
                    raise ValueError("invalid page keys")
                if (
                    len(first_key.encode("utf-8")) > PARTITION_KEY_MAX_BYTES
                    or len(last_key.encode("utf-8")) > PARTITION_KEY_MAX_BYTES
                ):
                    raise ValueError("sealed page key exceeds 128 UTF-8 bytes")
                if first_key > last_key:
                    raise ValueError("page key span is reversed")
                covered += length
            if covered != run["bytes"]:
                raise ValueError("pages do not cover the whole segment")
        except CorruptRun:
            raise
        except (KeyError, TypeError, ValueError) as exc:
            raise CorruptRun(f"{run['file']}:page-directory") from exc
        return envelope

    @staticmethod
    def _catalog_listing(catalog):
        pages = sorted(catalog["pages"], key=lambda page: page["offset"])
        return [
            (page["offset"], page["length"], page["first_key"], page["last_key"])
            for page in pages
        ]

    def _build_seal_pages(self, run):
        """Slice the validated segment bytes at JSON line boundaries."""
        path = self.directory / run["file"]
        pages = []
        current = None
        offset = 0
        whole_digest = sha256()

        def new_page(start):
            return {
                "offset": start,
                "length": 0,
                "digest": sha256(),
                "first_key": None,
                "last_key": None,
            }

        def finish_page(page):
            return {
                "offset": page["offset"],
                "length": page["length"],
                "sha256": page["digest"].hexdigest(),
                "first_key": page["first_key"],
                "last_key": page["last_key"],
            }

        try:
            with path.open("rb") as handle:
                for line in handle:
                    line_length = len(line)
                    record = json.loads(line)
                    if not (
                        isinstance(record, list)
                        and len(record) == 2
                        and isinstance(record[0], str)
                    ):
                        raise ValueError("sealed segments must contain point records only")
                    key = record[0]
                    if current is None:
                        current = new_page(offset)
                    if (
                        current["length"] > 0
                        and current["length"] + line_length > PAGE_MAX_BYTES
                    ):
                        pages.append(finish_page(current))
                        current = new_page(offset)
                    if line_length > PAGE_MAX_BYTES:
                        raise ValueError(
                            "a JSON line exceeds the 64 KiB page boundary limit"
                        )
                    current["digest"].update(line)
                    whole_digest.update(line)
                    current["length"] += line_length
                    if current["first_key"] is None:
                        current["first_key"] = key
                    current["last_key"] = key
                    offset += line_length
            if current is not None and current["length"]:
                pages.append(finish_page(current))
        except CorruptRun:
            raise
        except (OSError, json.JSONDecodeError) as exc:
            raise CorruptRun(run["file"]) from exc

        if not pages:
            raise ValueError("segment contains no point records")
        if len(pages) > MAX_SEAL_PAGES:
            raise ValueError(
                f"segment requires {len(pages)} pages, limit is {MAX_SEAL_PAGES}"
            )
        if offset != run["bytes"] or whole_digest.hexdigest() != run["sha256"]:
            raise CorruptRun(run["file"])
        return pages

    def seal(self, file):
        """Register an active, non-empty pure-point run as verifiable pages.

        The segment is fully validated against the current manifest first.
        Pages are contiguous byte slices cut at JSON line boundaries, at
        most 64 KiB each and at most 128 pages.  Returns the offset-sorted
        ``(offset, length, first_key, last_key)`` list.  Sealing an already
        sealed file returns the persisted directory without re-slicing the
        (possibly damaged) segment bytes.
        """
        if not self._valid_run_name(file):
            raise ValueError("seal requires a valid active run file name")
        with self._locked():
            runs = self._runs()
            normalized = self._with_generations(runs)
            run = next(
                (entry for entry in normalized if entry["file"] == file), None
            )
            if run is None:
                raise ValueError(f"run file {file!r} is not an active segment")

            if self._seal_catalog_path(file).exists():
                catalog = self._load_seal_catalog(run)
                return self._catalog_listing(catalog)

            # Complete validation per the trusted current manifest.
            _points, ranges = self._load_segment(run)
            if ranges or run.get("kind") == "range" or not _points:
                raise ValueError(
                    "only active, non-empty pure point-record segments can be sealed"
                )
            for key, _value in _points:
                if len(key.encode("utf-8")) > PARTITION_KEY_MAX_BYTES:
                    raise ValueError(
                        "sealed segment keys must be at most "
                        f"{PARTITION_KEY_MAX_BYTES} UTF-8 bytes"
                    )

            pages = self._build_seal_pages(run)
            self._write_seal_catalog(run, pages)
            # Record the sealed state in the trusted manifest so that a lost
            # or damaged page directory is distinguishable from a segment
            # that was never sealed (and so survives later manifest rewrites,
            # which carry run entries forward as copies).
            run["sealed"] = True
            self._publish(normalized)
            catalog = self._load_seal_catalog(run)
            return self._catalog_listing(catalog)

    @staticmethod
    def _pread_exact(fd, length, offset, what, meter=None):
        chunks = []
        remaining = length
        position = offset
        transferred = 0
        while remaining > 0:
            chunk = os.pread(fd, remaining, position)
            if not chunk:
                break
            chunks.append(chunk)
            count = len(chunk)
            remaining -= count
            position += count
            transferred += count
        data = b"".join(chunks)
        if len(data) != length:
            raise CorruptRun(f"{what}: short read at offset {offset}")
        if meter is not None:
            meter["read"] += transferred
        return data

    @staticmethod
    def _pwrite_all(fd, data, offset, meter=None):
        view = memoryview(data)
        written = 0
        while written < len(data):
            count = os.pwrite(fd, view[written:], offset + written)
            if not count:
                raise OSError("short pwrite")
            written += count
        if meter is not None:
            meter["write"] += written
        return written

    @staticmethod
    def _parse_page_records(data):
        points = []
        first_key = None
        last_key = None
        previous_key = None
        for line in data.split(b"\n"):
            if not line:
                continue
            try:
                record = json.loads(line)
            except json.JSONDecodeError as exc:
                raise CorruptRun("sealed page contains invalid JSON line") from exc
            if isinstance(record, dict):
                raise CorruptRun("sealed page contains a range record")
            if not (isinstance(record, list) and len(record) == 2):
                raise CorruptRun("sealed page contains an unrecognized record")
            key, encoded_value = record
            if not isinstance(key, str):
                raise CorruptRun("sealed page key must be a string")
            if previous_key is not None and key <= previous_key:
                raise CorruptRun("sealed page keys are not strictly increasing")
            previous_key = key
            if encoded_value is None:
                value = None
            elif isinstance(encoded_value, str):
                try:
                    value = bytes.fromhex(encoded_value)
                except ValueError as exc:
                    raise CorruptRun("sealed page value is not hex") from exc
            else:
                raise CorruptRun("sealed page value has an invalid encoding")
            points.append((key, value))
            if first_key is None:
                first_key = key
            last_key = key
        if first_key is None:
            raise CorruptRun("sealed page is empty")
        return points, first_key, last_key

    def _read_sealed_pages(self, run, catalog, lo, hi, meter=None):
        path = self.directory / run["file"]
        try:
            size = path.stat().st_size
        except OSError as exc:
            raise CorruptRun(run["file"]) from exc
        if size != run["bytes"]:
            raise CorruptRun(f"{run['file']}: file size mismatch")

        # Closed page span [first_key, last_key] intersects [lo, hi) iff
        # first_key < hi and last_key >= lo.  Boundary-adjacent pages may be
        # read and filtered exactly; no page containing an in-range key is
        # ever skipped.
        selected = [
            page
            for page in catalog["pages"]
            if page["first_key"] < hi and page["last_key"] >= lo
        ]
        if not selected:
            return []
        try:
            fd = os.open(path, os.O_RDONLY)
        except OSError as exc:
            raise CorruptRun(run["file"]) from exc
        points = []
        try:
            for page in selected:
                data = self._pread_exact(
                    fd, page["length"], page["offset"],
                    f"{run['file']}:page@{page['offset']}", meter,
                )
                if sha256(data).hexdigest() != page["sha256"]:
                    raise CorruptRun(f"{run['file']}:page@{page['offset']}")
                page_points, first_key, last_key = self._parse_page_records(data)
                if first_key != page["first_key"] or last_key != page["last_key"]:
                    raise CorruptRun(f"{run['file']}:page@{page['offset']}:keys")
                points.extend(page_points)
        finally:
            os.close(fd)
        return points

    def read_local(self, lo, hi):
        """Read [lo, hi) with page-level verification for sealed runs.

        Unsealed runs are validated in full exactly as :meth:`read` does.
        For a sealed run the page directory is validated first and only the
        pages whose closed key span intersects ``[lo, hi)`` are read and
        checksummed.  A damaged directory or required page raises
        :class:`CorruptRun`; older runs with the same key never provide a
        fallback.  Point tombstones and every active range tombstone keep
        participating in visibility resolution.
        """
        if not self._valid_endpoint(lo) or not self._valid_endpoint(hi):
            raise ValueError("range endpoints must be strings of at most 128 UTF-8 bytes")
        with self._locked():
            runs = self._runs()
            normalized = self._with_generations(runs)
            state = []
            for run in normalized:
                catalog_path = self._seal_catalog_path(run["file"])
                if run.get("sealed") is True or catalog_path.exists():
                    catalog = self._load_seal_catalog(run)
                    points = self._read_sealed_pages(run, catalog, lo, hi)
                    # A sealed segment is a pure-point segment: its range
                    # tombstones live in separate (never sealed) range runs.
                    state.append({
                        "run": run,
                        "gen": run["gen"],
                        "points": points,
                        "ranges": [],
                    })
                else:
                    points, ranges = self._load_segment(run)
                    for deletion in ranges:
                        if deletion["gen"] > run["gen"]:
                            raise CorruptRun(run["file"])
                    state.append({
                        "run": run,
                        "gen": run["gen"],
                        "points": points,
                        "ranges": ranges,
                    })

            ranges = [deletion for item in state for deletion in item["ranges"]]
            winners = self._point_winners(state)
            result = []
            for key in sorted(winners):
                if not lo <= key < hi:
                    continue
                generation, value, _winner_index = winners[key]
                if value is not None and not self._covered(key, generation, ranges):
                    result.append((key, value))
            return result

    def _atomic_seal_json(self, path, payload):
        data = json.dumps(
            payload, separators=(",", ":"), ensure_ascii=False
        ).encode("utf-8")
        path.parent.mkdir(parents=True, exist_ok=True)
        with NamedTemporaryFile(
            prefix=SEAL_TEMP_PREFIX, dir=path.parent, delete=False
        ) as handle:
            temporary = Path(handle.name)
            try:
                handle.write(data)
                handle.flush()
                os.fsync(handle.fileno())
                os.replace(temporary, path)
            except BaseException:
                temporary.unlink(missing_ok=True)
                raise
        return len(data)

    def _recover_repair_sessions(self):
        """Complete batches whose commit phase was interrupted by a crash.

        Journals are written atomically only after every candidate is staged
        durably; the callback checkpoint happens before the journal exists,
        so a kill at the callback leaves only an orphan staging file and the
        untouched live segment (pre-repair state).
        """
        seal_dir = self._seal_dir()
        if not seal_dir.is_dir():
            return
        for journal_path in sorted(seal_dir.glob(REPAIR_SESSION_PREFIX + "*.json")):
            stage_path = None
            try:
                journal = json.loads(journal_path.read_bytes())
                target_name = journal["file"]
                stage_name = journal["stage"]
                slots = journal["slots"]
                if not self._valid_run_name(target_name) or type(slots) is not list:
                    raise ValueError("invalid repair journal")
                stage_path = seal_dir / stage_name
                runs = self._runs()
                run = next(
                    (entry for entry in self._with_generations(runs)
                     if entry["file"] == target_name),
                    None,
                )
                if run is None:
                    # The target was retired by compaction/reclaim: the
                    # session belongs to page data that is no longer needed.
                    journal_path.unlink(missing_ok=True)
                    stage_path.unlink(missing_ok=True)
                    continue
                catalog = self._load_seal_catalog(run)
                pages_by_offset = {page["offset"]: page for page in catalog["pages"]}
                target = self.directory / target_name
                if target.stat().st_size != run["bytes"]:
                    raise CorruptRun(target_name)
                stage_fd = os.open(stage_path, os.O_RDONLY)
                try:
                    target_fd = os.open(target, os.O_RDWR)
                    try:
                        for slot in slots:
                            offset = slot["offset"]
                            length = slot["length"]
                            stage_offset = slot["stage_offset"]
                            page = pages_by_offset[offset]
                            payload = self._pread_exact(
                                stage_fd, length, stage_offset, str(stage_path)
                            )
                            if (
                                length != page["length"]
                                or sha256(payload).hexdigest() != page["sha256"]
                            ):
                                raise CorruptRun(f"{target_name}:journal page {offset}")
                            self._pwrite_all(target_fd, payload, offset)
                        os.fsync(target_fd)
                    finally:
                        os.close(target_fd)
                finally:
                    os.close(stage_fd)
                journal_path.unlink(missing_ok=True)
                stage_path.unlink(missing_ok=True)
            except CorruptRun:
                raise
            except (OSError, KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
                raise CorruptRun(f"repair journal {journal_path.name}") from exc

    def repair_pages(self, file, replacements, checkpoint=None):
        """Repair 1–4 sealed pages from their original archived bytes.

        ``replacements`` maps page offsets (from :meth:`seal`) to the exact
        original page ``bytes``.  Every candidate is validated against the
        sealed directory (length and SHA-256) before any segment byte is
        touched; the batch then becomes effective as one commit.  Returns
        the number of submitted pages.  The run file name, manifest order
        and stored checksums never change.
        """
        if checkpoint is not None and not callable(checkpoint):
            raise ValueError("checkpoint must be callable")
        if not self._valid_run_name(file):
            raise ValueError("repair_pages requires a valid active run file name")
        if isinstance(replacements, (str, bytes)) or not isinstance(replacements, Mapping):
            raise ValueError("replacements must be a mapping of page offsets to bytes")
        try:
            raw_items = list(replacements.items())
        except TypeError as exc:
            raise ValueError("replacements must be a mapping of page offsets to bytes") from exc
        if not 1 <= len(raw_items) <= REPAIR_MAX_PAGES:
            raise ValueError(
                f"repair_pages accepts between 1 and {REPAIR_MAX_PAGES} page replacements"
            )

        requested = []
        for offset, data in raw_items:
            if type(offset) is not int or isinstance(offset, bool):
                raise ValueError("page offsets must be integers")
            if type(data) is not bytes:
                raise ValueError("replacement page bytes must be bytes")
            requested.append((offset, data))

        with self._locked():
            runs = self._runs()
            normalized = self._with_generations(runs)
            run = next(
                (entry for entry in normalized if entry["file"] == file), None
            )
            if run is None:
                raise ValueError(f"run file {file!r} is not an active segment")

            # Directory integrity and binding are checked before anything.
            catalog = self._load_seal_catalog(run)
            pages_by_offset = {page["offset"]: page for page in catalog["pages"]}

            # Validate the whole batch against sealed metadata first.
            plan = []
            candidate_bytes = 0
            for offset, data in requested:
                page = pages_by_offset.get(offset)
                if page is None:
                    raise ValueError(
                        f"offset {offset!r} is not a sealed page boundary of {file}"
                    )
                if len(data) != page["length"]:
                    raise CorruptRun(
                        f"{file}:page@{offset}: replacement length does not match "
                        "the sealed page length"
                    )
                if sha256(data).hexdigest() != page["sha256"]:
                    raise CorruptRun(
                        f"{file}:page@{offset}: replacement checksum does not match "
                        "the sealed page checksum"
                    )
                plan.append((offset, page, data))
                candidate_bytes += len(data)
            plan.sort(key=lambda item: item[0])

            target = self.directory / file
            try:
                target_size = target.stat().st_size
            except FileNotFoundError as exc:
                raise CorruptRun(file) from exc
            except OSError as exc:
                raise CorruptRun(file) from exc
            if target_size != run["bytes"]:
                raise CorruptRun(f"{file}: segment length has changed")

            # Finish any interrupted earlier commit before starting a new one.
            self._recover_repair_sessions()

            meter = {"read": 0, "write": 0}
            self.last_repair_io = meter
            self.last_repair_candidate_bytes = candidate_bytes
            session = uuid4().hex
            seal_dir = self._seal_dir()
            stage_path = seal_dir / f"{REPAIR_SESSION_PREFIX}{session}.stage"
            journal_path = seal_dir / f"{REPAIR_SESSION_PREFIX}{session}.json"

            # phase: "stage" -> target untouched, no journal yet;
            #         "journaled" -> commit may be retried via recovery.
            phase = "stage"
            stage_fd = None
            target_fd = None
            try:
                stage_fd = os.open(
                    stage_path, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600
                )
                first_offset, _first_page, first_data = plan[0]
                # The first candidate's bytes are actually persisted to the
                # staging side file before the checkpoint fires.
                self._pwrite_all(stage_fd, first_data, 0, meter)
                os.fsync(stage_fd)

                if checkpoint is not None:
                    checkpoint("page_written")

                # Remaining candidates are staged only after the callback.
                stage_position = len(first_data)
                slots = [{
                    "offset": first_offset,
                    "stage_offset": 0,
                    "length": len(first_data),
                }]
                for offset, _page, data in plan[1:]:
                    self._pwrite_all(stage_fd, data, stage_position, meter)
                    slots.append({
                        "offset": offset,
                        "stage_offset": stage_position,
                        "length": len(data),
                    })
                    stage_position += len(data)
                os.fsync(stage_fd)
                os.close(stage_fd)
                stage_fd = None

                self._atomic_seal_json(journal_path, {
                    "version": SEAL_DIRECTORY_VERSION,
                    "file": file,
                    "segment_bytes": run["bytes"],
                    "stage": stage_path.name,
                    "slots": slots,
                })
                phase = "journaled"

                # Whole-batch effect: write every validated page at its sealed
                # offset in the original file, then durably commit.
                target_fd = os.open(target, os.O_RDWR)
                try:
                    if os.fstat(target_fd).st_size != run["bytes"]:
                        raise CorruptRun(f"{file}: segment length has changed")
                    for offset, _page, data in plan:
                        self._pwrite_all(target_fd, data, offset, meter)
                    os.fsync(target_fd)
                finally:
                    os.close(target_fd)
                    target_fd = None
                phase = "done"
            except BaseException:
                if stage_fd is not None:
                    try:
                        os.close(stage_fd)
                    except OSError:
                        pass
                if target_fd is not None:
                    try:
                        os.close(target_fd)
                    except OSError:
                        pass
                if phase == "stage":
                    # The live segment and catalog were never modified.
                    stage_path.unlink(missing_ok=True)
                    journal_path.unlink(missing_ok=True)
                # phase == "journaled": keep journal+stage so the next
                # repair (or recovery) completes the batch idempotently.
                raise

            # Commit complete: remove session artifacts (best effort; a
            # leftover journal is completed idempotently by recovery and
            # leftover staging is reclaimed).
            for artifact in (journal_path, stage_path):
                try:
                    artifact.unlink(missing_ok=True)
                except OSError:
                    pass
            return len(plan)


class PartitionedStore:
    """Two managed :class:`Store` shards (``root/left`` and ``root/right``)
    routed by one atomically published boundary key.

    Keys strictly smaller than ``boundary()`` live in the left store; every
    other key lives in the right store.  ``move(new_split)`` advances the
    boundary to the right while keeping normal requests available.
    """

    def __init__(self, root, split=None):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.partition_path = self.root / PARTITION_METADATA
        # Constructing the stores also creates and initializes missing ones.
        self.left = Store(self.root / "left")
        self.right = Store(self.root / "right")
        # Approximate migration-owned file byte count for the final switch
        # phase (ready callback return -> move completion), exposed for
        # instrumentation.  The protocol itself never rewrites large values
        # in this phase: late runs are handed over at the file level.
        self.last_move_switch_bytes = 0
        self._switch_meter = None

        if self.partition_path.exists():
            boundary = self._read_boundary()
            if split is not None:
                if not self._valid_key(split):
                    raise ValueError(
                        "split must be a string of at most "
                        f"{PARTITION_KEY_MAX_BYTES} UTF-8 bytes"
                    )
                if split != boundary:
                    raise ValueError(
                        "split does not match the published partition boundary"
                    )
            self.boundary_value = boundary
            return

        if split is None:
            raise ValueError(
                "PartitionedStore requires split on first open; "
                "no published boundary exists under root"
            )
        if not self._valid_key(split):
            raise ValueError(
                "split must be a string of at most "
                f"{PARTITION_KEY_MAX_BYTES} UTF-8 bytes"
            )
        with self._lock_file(ROOT_LOCK_FILE):
            if self.partition_path.exists():
                boundary = self._read_boundary()
                if split != boundary:
                    raise ValueError(
                        "split does not match the published partition boundary"
                    )
            else:
                self._atomic_json(self.partition_path, {"boundary": split})
                boundary = split
        self.boundary_value = boundary

    # ------------------------------------------------------------------
    # Metadata / locking helpers
    # ------------------------------------------------------------------
    @staticmethod
    def _valid_key(key):
        return type(key) is str and len(key.encode("utf-8")) <= PARTITION_KEY_MAX_BYTES

    def _read_boundary(self):
        try:
            payload = json.loads(self.partition_path.read_bytes())
            boundary = payload["boundary"]
        except (OSError, TypeError, ValueError, KeyError) as exc:
            raise CorruptRun(PARTITION_METADATA) from exc
        if not self._valid_key(boundary):
            raise CorruptRun(PARTITION_METADATA)
        return boundary

    @contextmanager
    def _lock_file(self, name, nonblocking=False):
        path = self.root / name
        handle = path.open("ab")
        try:
            flags = fcntl.LOCK_EX
            if nonblocking:
                flags |= fcntl.LOCK_NB
            try:
                fcntl.flock(handle, flags)
            except BlockingIOError as exc:
                raise ValueError("another partition operation is in progress") from exc
            yield handle
        finally:
            try:
                fcntl.flock(handle, fcntl.LOCK_UN)
            finally:
                handle.close()

    @staticmethod
    def _atomic_json(path, payload):
        data = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        temporary = None
        try:
            with NamedTemporaryFile(
                prefix=".part-stage-", dir=path.parent, delete=False
            ) as handle:
                temporary = Path(handle.name)
                handle.write(data)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, path)
        except Exception:
            if temporary is not None:
                temporary.unlink(missing_ok=True)
            raise
        return len(data)

    def _meter_read(self, count):
        if self._switch_meter is not None:
            self._switch_meter["read"] += count

    def _meter_write(self, count):
        if self._switch_meter is not None:
            self._switch_meter["write"] += count

    def boundary(self):
        """Return the currently published boundary key."""
        boundary = self._read_boundary()
        self.boundary_value = boundary
        return boundary

    @staticmethod
    def _side_for(key, boundary):
        return "left" if key < boundary else "right"

    def _store_for(self, side):
        return self.left if side == "left" else self.right

    # ------------------------------------------------------------------
    # Public request path
    # ------------------------------------------------------------------
    def read(self, lo, hi):
        """Read ordered [lo, hi) across the boundary.

        Only the shards intersected by the interval are opened and validated,
        using :meth:`Store.read` integrity checks.
        """
        if not Store._valid_endpoint(lo) or not Store._valid_endpoint(hi):
            raise ValueError(
                "range endpoints must be strings of at most "
                f"{PARTITION_KEY_MAX_BYTES} UTF-8 bytes"
            )
        boundary = self.boundary()
        result = []

        left_hi = hi if hi < boundary else boundary
        if lo < left_hi:
            result.extend(self.left.read(lo, left_hi))

        right_lo = lo if lo > boundary else boundary
        if right_lo < hi:
            result.extend(self.right.read(right_lo, hi))

        return result

    def flush(self, changes):
        """Write one non-empty point batch to the single side it belongs to."""
        rows = tuple(changes.items())
        if not rows:
            return None

        for key, value in rows:
            if type(key) is not str or not self._valid_key(key):
                raise ValueError(
                    "managed keys must be strings of at most "
                    f"{PARTITION_KEY_MAX_BYTES} UTF-8 bytes"
                )
            if value is not None and type(value) is not bytes:
                raise ValueError("flush values must be bytes or None")

        # The root lock is the switch barrier: a batch either finishes before
        # the move's final critical section (so its run is part of the switch
        # result) or observes the newly published boundary.
        with self._lock_file(ROOT_LOCK_FILE):
            boundary = self._read_boundary()
            sides = {self._side_for(key, boundary) for key, _ in rows}
            if len(sides) > 1:
                raise ValueError(
                    "a non-empty batch must have all keys on one side of the boundary"
                )
            side = next(iter(sides))

            active, state = self._migration_active()
            if active:
                self._check_change_scope(rows, state)

            entry = self._store_for(side).flush(dict(rows))

            if active:
                self._record_change("flush", side, entry, keys=[key for key, _ in rows],
                                    lo=None, hi=None, state=state)
            return entry

    def delete_range(self, lo, hi):
        """Append a range tombstone covering an interval on one side only."""
        if not Store._valid_endpoint(lo) or not Store._valid_endpoint(hi) or not lo < hi:
            raise ValueError(
                "expected lo < hi, both strings of at most "
                f"{PARTITION_KEY_MAX_BYTES} UTF-8 bytes"
            )

        with self._lock_file(ROOT_LOCK_FILE):
            boundary = self._read_boundary()
            # [lo, hi) is entirely in the left domain when hi <= boundary
            # (every key is then < boundary), and entirely in the right domain
            # when lo >= boundary.
            left_side = hi <= boundary
            right_side = lo >= boundary
            if not left_side and not right_side:
                raise ValueError(
                    "delete_range interval must lie entirely on one side of the boundary"
                )
            side = "left" if left_side else "right"

            active, state = self._migration_active()
            if active and state.get("changes", 0) >= MOVE_MAX_CHANGES:
                raise ValueError(
                    f"migration scope exceeded: at most {MOVE_MAX_CHANGES} "
                    "successful changes during a move"
                )

            entry = self._store_for(side).delete_range(lo, hi)

            if active:
                self._record_change("range", side, entry, keys=None, lo=lo, hi=hi,
                                    state=state)
            return entry

    # ------------------------------------------------------------------
    # Migration bookkeeping shared with concurrent requests
    # ------------------------------------------------------------------
    def _migration_active(self):
        """Return ``(active, state)`` for a migration holding ``move.lock``."""
        probe = (self.root / MOVE_LOCK_FILE).open("ab")
        try:
            try:
                fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                state = self._read_move_state()
                if state is None:
                    # Lock held but bookkeeping not (yet / no longer) present:
                    # the migration is starting or has just published.
                    return False, None
                return True, state
            fcntl.flock(probe, fcntl.LOCK_UN)
            return False, None
        finally:
            probe.close()

    def _read_move_state(self):
        path = self.root / MOVE_STATE_FILE
        try:
            payload = json.loads(path.read_bytes())
        except (OSError, TypeError, ValueError):
            return None
        if not isinstance(payload, dict) or type(payload.get("changes")) is not int:
            return None
        return payload

    @staticmethod
    def _check_change_scope(rows, state):
        if len(rows) > MOVE_MAX_BATCH_KEYS:
            raise ValueError(
                f"migration scope exceeded: a batch has at most "
                f"{MOVE_MAX_BATCH_KEYS} keys"
            )
        for _key, value in rows:
            if value is not None and len(value) > MOVE_MAX_VALUE_BYTES:
                raise ValueError(
                    f"migration scope exceeded: values are at most "
                    f"{MOVE_MAX_VALUE_BYTES} bytes"
                )
        if state.get("changes", 0) >= MOVE_MAX_CHANGES:
            raise ValueError(
                f"migration scope exceeded: at most {MOVE_MAX_CHANGES} "
                "successful changes during a move"
            )

    def _record_change(self, kind, side, entry, keys, lo, hi, state):
        changes = state.get("changes", 0) + 1
        self._atomic_json(
            self.root / MOVE_STATE_FILE,
            {"old": state.get("old"), "new": state.get("new"), "changes": changes},
        )
        record = {
            "kind": kind,
            "side": side,
            "file": entry["file"] if entry is not None else None,
            "changes": changes,
        }
        if keys is not None:
            record["keys"] = list(keys)
        if lo is not None:
            record["lo"] = lo
            record["hi"] = hi
        line = json.dumps(record, separators=(",", ":")).encode("utf-8") + b"\n"
        with (self.root / MOVE_JOURNAL_FILE).open("ab") as journal:
            journal.write(line)
            journal.flush()
            os.fsync(journal.fileno())

    def _read_move_journal(self):
        path = self.root / MOVE_JOURNAL_FILE
        try:
            data = path.read_bytes()
        except FileNotFoundError:
            return []
        self._meter_read(len(data))
        records = []
        for line in data.splitlines():
            if not line.strip():
                continue
            try:
                record = json.loads(line)
            except ValueError:
                continue
            if isinstance(record, dict):
                records.append(record)
        return records

    def _discard_move_bookkeeping(self):
        for name in (MOVE_STATE_FILE, MOVE_JOURNAL_FILE):
            try:
                (self.root / name).unlink()
            except FileNotFoundError:
                pass

    # ------------------------------------------------------------------
    # Migration
    # ------------------------------------------------------------------
    def move(self, new_split, checkpoint=None):
        """Advance the boundary strictly right to ``new_split``.

        Returns the new boundary.  ``checkpoint``, when given, is called once
        with ``"copying"`` after the start point is fixed and before the
        receiver draft is complete, and once with ``"ready"`` after the draft
        is durable and before the switch.  A raising callback aborts the
        switch and propagates the exception.
        """
        if checkpoint is not None and not callable(checkpoint):
            raise TypeError("checkpoint must be callable")
        if not self._valid_key(new_split):
            raise ValueError(
                "new_split must be a string of at most "
                f"{PARTITION_KEY_MAX_BYTES} UTF-8 bytes"
            )
        old = self.boundary()
        if new_split <= old:
            raise ValueError("move requires new_split strictly to the right of the boundary")

        move_handle = (self.root / MOVE_LOCK_FILE).open("ab")
        try:
            try:
                fcntl.flock(move_handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise ValueError("another migration is already in progress") from exc

            # Bookkeeping exists for the whole migration window so concurrent
            # requests can enforce the change scope and journal their runs.
            self._atomic_json(
                self.root / MOVE_STATE_FILE,
                {"old": old, "new": new_split, "changes": 0},
            )
            (self.root / MOVE_JOURNAL_FILE).write_bytes(b"")

            try:
                self._validate_starting_scope()
                self._fire_checkpoint(checkpoint, "copying")
                draft_right_names = self._build_prefix_draft(old, new_split)
                self._fire_checkpoint(checkpoint, "ready")
                switch_bytes = self._switch_to(new_split, old, draft_right_names)
            except BaseException:
                self._discard_move_bookkeeping()
                raise

            self.last_move_switch_bytes = switch_bytes
            self.boundary_value = new_split
            return new_split
        finally:
            try:
                fcntl.flock(move_handle, fcntl.LOCK_UN)
            finally:
                move_handle.close()

    @staticmethod
    def _fire_checkpoint(checkpoint, stage):
        if checkpoint is not None:
            checkpoint(stage)

    def _validate_starting_scope(self):
        """Validate every starting active segment of both shards."""
        total_runs = 0
        total_ranges = 0
        for store in (self.left, self.right):
            runs = store._runs()
            state = store._load_state(runs)  # raises CorruptRun on any damage
            total_runs += len(state)
            total_ranges += sum(len(item["ranges"]) for item in state)
        if total_runs > MOVE_MAX_START_RUNS:
            raise ValueError(
                f"migration scope exceeded: {total_runs} starting active segments "
                f"(limit {MOVE_MAX_START_RUNS}) across both shards"
            )
        if total_ranges > MOVE_MAX_START_RANGE_TOMBSTONES:
            raise ValueError(
                f"migration scope exceeded: {total_ranges} starting range "
                f"tombstones (limit {MOVE_MAX_START_RANGE_TOMBSTONES})"
            )

    def _build_prefix_draft(self, old, new):
        """Materialize the resolved live values of right's ``[old, new)``
        prefix as one appended left segment.

        Returns the names of the right active runs in the snapshot, which is
        the draft synchronization point.  All large-value copying happens
        here, before the ``ready`` checkpoint and outside the tight switch
        byte window.
        """
        with self.right._locked():
            runs = self.right._runs()
            state = self.right._load_state(runs)
            snapshot_names = {run["file"] for run in runs}
            ranges = [deletion for item in state for deletion in item["ranges"]]
            winners = Store._point_winners(state)
            prefix_rows = {}
            for key in sorted(winners):
                if not old <= key < new:
                    continue
                generation, value, _owner = winners[key]
                if value is not None and not Store._covered(key, generation, ranges):
                    prefix_rows[key] = value

        if prefix_rows:
            # A normal point batch: sorted immutable segment, fresh left
            # generation, manifest atomically published under the left lock.
            self.left.flush(prefix_rows)
        return snapshot_names

    def _switch_to(self, new, old, draft_right_names):
        """Reconcile post-draft right changes and publish the new boundary.

        Runs entirely under the root barrier lock so no old-boundary write can
        commit between the delta scan and the boundary publication.
        """
        meter = {"read": 0, "write": 0}
        self._switch_meter = meter
        try:
            with self._lock_file(ROOT_LOCK_FILE):
                with self.right._locked():
                    runs_now = self.right._runs()
                delta_runs = [
                    run for run in runs_now if run["file"] not in draft_right_names
                ]
                journal = self._read_move_journal()
                journal_by_file = {
                    record.get("file"): record
                    for record in journal
                    if record.get("file")
                }

                for entry in delta_runs:
                    record = journal_by_file.get(entry["file"])
                    if record is not None and record.get("kind") == "flush":
                        self._handoff_point_run(
                            entry, record.get("keys") or [], new, meter
                        )
                    elif record is not None and record.get("kind") == "range":
                        self._transfer_range(
                            record["lo"], record["hi"], old, new, meter
                        )
                    else:
                        self._reconcile_unknown_run(entry, old, new, meter)

                # Atomic boundary publication is the linearization point:
                # reopeners see either the complete old boundary or this one.
                written = self._atomic_json(
                    self.partition_path, {"boundary": new}
                )
                meter["write"] += written
                self._discard_move_bookkeeping()

            return meter["read"] + meter["write"]
        finally:
            self._switch_meter = None

    def _append_manifest_entry(self, store, entry):
        """Append an existing run entry to a store manifest with a fresh gen."""
        with store._locked():
            runs = store._runs()
            normalized = store._with_generations(runs)
            entry["gen"] = normalized[-1]["gen"] + 1 if normalized else 1
            new_runs = normalized + [entry]
            payload = json.dumps(new_runs, separators=(",", ":")).encode("utf-8")
            store._publish(new_runs)
            return len(payload)

    def _handoff_point_run(self, entry, keys, new, meter):
        """Make a post-draft right point run readable from the left store.

        The immutable run file is handed over at the filesystem level
        (hardlink, zero value bytes); records at or beyond the new boundary
        are right-tail records and are shadowed in the left store with tiny
        point tombstones so ``Store(root/left)`` never exposes tail values.
        """
        source = self.right.directory / entry["file"]
        destination = self.left.directory / entry["file"]
        if not destination.exists():
            try:
                os.link(source, destination)
            except OSError:
                shutil.copyfile(source, destination)
                size = entry.get("bytes", 0)
                meter["read"] += size
                meter["write"] += size

        handed = dict(entry)
        meter["write"] += self._append_manifest_entry(self.left, handed)

        tail_keys = [key for key in keys if type(key) is str and key >= new]
        if tail_keys:
            tombstone_entry = self.left.flush({key: None for key in tail_keys})
            if tombstone_entry is not None:
                meter["write"] += tombstone_entry["bytes"]

    def _transfer_range(self, lo, hi, old, new, meter):
        """Establish a late right range tombstone's prefix effect in left."""
        intersection_lo = lo if lo > old else old
        intersection_hi = hi if hi < new else new
        if intersection_lo < intersection_hi:
            entry = self.left.delete_range(intersection_lo, intersection_hi)
            if entry is not None:
                meter["write"] += entry["bytes"]

    def _reconcile_unknown_run(self, entry, old, new, meter):
        """Fallback for runs not recorded in the move journal (e.g. raw Store
        writes by another process): inspect the run and transfer its effects.
        """
        points, ranges = self.right._load_segment(entry)
        meter["read"] += entry.get("bytes", 0)
        self._handoff_point_run(
            entry, [key for key, _value in points], new, meter
        )
        for deletion in ranges:
            self._transfer_range(
                deletion["lo"], deletion["hi"], old, new, meter
            )
