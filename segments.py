"""A local ordered-run store with atomic manifest replacement."""

from contextlib import closing, contextmanager
import fcntl
from hashlib import sha256
from heapq import merge
from itertools import groupby
import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile
from uuid import uuid4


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

    def _publish(self, runs):
        with self._temporary() as (file, path):
            file.write(json.dumps(runs).encode("utf-8"))
            file.flush()
            os.fsync(file.fileno())
            os.replace(path, self.manifest)

    def _runs(self):
        return json.loads(self.manifest.read_bytes())

    def _write(self, rows):
        with self._temporary() as (file, path):
            digest = sha256()
            for key, value in rows:
                line = json.dumps([key, value.hex() if value is not None else None]).encode() + b"\n"
                digest.update(line)
                file.write(line)
            size = file.tell()
            if not size:
                return None
            file.flush()
            os.fsync(file.fileno())
            name = "run-" + uuid4().hex
            os.replace(path, self.directory / name)
            return {"file": name, "sha256": digest.hexdigest(), "bytes": size}

    def _records(self, run):
        digest = sha256()
        previous = None
        try:
            with (self.directory / run["file"]).open("rb") as file:
                for line in file:
                    digest.update(line)
                    key, value = json.loads(line)
                    if not isinstance(key, str) or (previous is not None and key <= previous):
                        raise ValueError("run keys are not in strictly increasing order")
                    previous = key
                    yield key, bytes.fromhex(value) if value is not None else None
        except (OSError, TypeError, ValueError) as exc:
            raise CorruptRun(run["file"]) from exc
        if digest.hexdigest() != run["sha256"]:
            raise CorruptRun(run["file"])

    def flush(self, changes):
        """Append a batch mapping string keys to bytes or deletion markers (None)."""
        rows = tuple(changes.items())
        if any(type(key) is not str or (value is not None and type(value) is not bytes)
               for key, value in rows):
            raise ValueError("expected string keys and bytes or None")
        with self._locked():
            runs = self._runs()
            run = self._write(sorted(rows))
            if run is not None:
                self._publish(runs + [run])

    def _merged(self, runs):
        # heapq.merge is stable on equal keys. Reading newest-first keeps the
        # winning record first in each key group without disturbing key order.
        inputs = [self._records(run) for run in reversed(runs)]
        try:
            ordered = merge(*inputs, key=lambda row: row[0])
            for key, group in groupby(ordered, key=lambda row: row[0]):
                _, value = next(group)
                if value is not None:
                    yield key, value
        finally:
            for source in inputs:
                source.close()

    def read(self, lo, hi):
        """Read [lo, hi) and validate every input run before returning results."""
        with self._locked():
            return [(key, value) for key, value in self._merged(self._runs()) if lo <= key < hi]

    def compact(self):
        """Validate and merge every active run before replacing the manifest."""
        with self._locked():
            runs = self._runs()
            if not runs:
                return 0
            with closing(self._merged(runs)) as rows:
                replacement = self._write(rows)
            self._publish([replacement] if replacement else [])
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
