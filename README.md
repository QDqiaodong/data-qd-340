# Ordered segment store

`Store.flush` publishes a sorted, immutable file containing string keys, byte values, and deletion markers. A manifest orders files from oldest to newest. `read(lo, hi)` returns the half-open range from the current generation, resolving duplicate keys and deletions and checking the active files against their stored SHA-256 digests.

`delete_range(lo, hi)` appends a compact, range-only tombstone segment. Endpoints are strict UTF-8 strings of at most 128 bytes. The tombstone hides point values in `[lo, hi)` that were visible when it was published; a later `flush()` can write a key back. Range records and point records use the same immutable run files, so they are checksummed and recovered with the rest of the store. The store allows at most 32 active segments and 64 retained range operations.

`compact_selected(files, budget)` validates every active segment, then replaces the selected non-empty, unique, active files with at most one segment. It may skip intermediate segments. Its byte budget counts the baseline JSON lines, including point tombstones needed to keep older off-selected values from returning while all range deletions remain in effect. Selected range tombstones are retained only when they still mask off-selected values or selected values that must remain hidden. A compaction that would exceed the budget raises `BufferError` without changing the manifest or published file set. During compaction, new and growing files are bounded by `2 * budget + 256 KiB`.

`compact()` merges all live runs and atomically replaces the manifest only after validating every input. Because the merge covers the entire manifest, it can drop deletion markers without resurrecting values. `reclaim()` reports bytes removed from unreferenced files in the store's private directory. File operations coordinate through `flock` on a local POSIX filesystem. The baseline serializes operations and opens each active run during the merge. It does not set a transient disk budget for the all-run `compact()` and does not claim power-loss guarantees for directory metadata.

## Run locally

Python 3.9+ with the standard library on POSIX. The demo uses synthetic byte values, a temporary directory, and corruption of an actual published file after a valid compaction.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

The demo prints `[('value', b'two')]` before and after compaction, with two initial runs and one final run. `reclaimed` is the number of bytes freed. The final line is `corruption=refused manifest_unchanged=True`.
