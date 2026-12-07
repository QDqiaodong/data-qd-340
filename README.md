# Ordered segment store

`Store.flush` publishes a sorted, immutable file containing string keys, byte values, and deletion markers. A manifest orders files from oldest to newest. `read(lo, hi)` returns the half-open range from the current generation, resolving duplicate keys and deletions and checking the active files against their stored SHA-256 digests.

`compact()` merges all live runs and atomically replaces the manifest only after validating every input. Because the merge covers the entire manifest, it can drop deletion markers without resurrecting values. `reclaim()` reports bytes removed from unreferenced files in the store's private directory. File operations coordinate through `flock` on a local POSIX filesystem. The baseline serializes operations and opens each active run during the merge. It does not set a transient disk budget or claim power-loss guarantees for directory metadata.

## Run locally

Python 3.9+ with the standard library on POSIX. The demo uses synthetic byte values, a temporary directory, and corruption of an actual published file after a valid compaction.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

The demo prints `[('value', b'two')]` before and after compaction, with two initial runs and one final run. `reclaimed` is the number of bytes freed. The final line is `corruption=refused manifest_unchanged=True`.
