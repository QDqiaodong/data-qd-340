"""A local ordered-run store with atomic manifest replacement."""

from contextlib import closing, contextmanager
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile
from uuid import uuid4


MAX_ACTIVE_RUNS = 32
MAX_RANGE_OPERATIONS = 64
MAX_RANGE_FILE_BYTES = 64 * 1024
COMPACTION_DISK_SLACK = 256 * 1024


class CorruptRun(IOError):
    pass


class Store:
    def __init__(self, directory):
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self.manifest = self.directory / "manifest.json"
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
        """Append a batch mapping string keys to bytes or deletion markers (None)."""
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
                    reclaimed += candidate.stat().st_size
                    candidate.unlink()
            return reclaimed
