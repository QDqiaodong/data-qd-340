# Ordered segment store

`Store.flush` publishes a sorted, immutable file containing string keys, byte values, and deletion markers. A manifest orders files from oldest to newest. `read(lo, hi)` returns the half-open range from the current generation, resolving duplicate keys and deletions and checking the active files against their stored SHA-256 digests.

`delete_range(lo, hi)` appends a compact, range-only tombstone segment. Endpoints are strict UTF-8 strings of at most 128 bytes. The tombstone hides point values in `[lo, hi)` that were visible when it was published; a later `flush()` can write a key back. Range records and point records use the same immutable run files, so they are checksummed and recovered with the rest of the store. The store allows at most 32 active segments and 64 retained range operations.

`compact_selected(files, budget)` validates every active segment, then replaces the selected non-empty, unique, active files with at most one segment. It may skip intermediate segments. Its byte budget counts the baseline JSON lines, including point tombstones needed to keep older off-selected values from returning while all range deletions remain in effect. Selected range tombstones are retained only when they still mask off-selected values or selected values that must remain hidden. A compaction that would exceed the budget raises `BufferError` without changing the manifest or published file set. During compaction, new and growing files are bounded by `2 * budget + 256 KiB`.

`compact()` merges all live runs and atomically replaces the manifest only after validating every input. Because the merge covers the entire manifest, it can drop deletion markers without resurrecting values. `reclaim()` reports bytes removed from unreferenced files in the store's private directory. File operations coordinate through `flock` on a local POSIX filesystem. The baseline serializes operations and opens each active run during the merge. It does not set a transient disk budget for the all-run `compact()` and does not claim power-loss guarantees for directory metadata.

## Partitioned store

`PartitionedStore(root, split=None)` manages two ordinary `Store` directories, `root/left` and `root/right`, behind one atomically published boundary in `root/partition.json`. The first open must pass `split`; the two shard stores are taken over (or created). Later opens omit `split`, and reopening with a different `split` raises `ValueError`. Keys strictly smaller than `boundary()` route to `left`; all other keys route to `right` (the boundary key itself stays on the right). Managed keys and boundaries are strings of at most 128 UTF-8 bytes.

`read(lo, hi)` queries only the intersected shard(s) and concatenates their ordered, checksum-validated results. `flush(changes)` and `delete_range(lo, hi)` keep the point-write, point-tombstone and range-delete semantics of `Store`; a non-empty batch whose keys, or a deletion interval that crosses the boundary raises `ValueError` before anything is published. Writes route solely by the boundary currently published.

`move(new_split, checkpoint=None)` advances the boundary strictly right and returns the new boundary. The migration validates every starting active segment of both shards (`CorruptRun` on damage) and is scoped to at most 16 starting active segments and 32 starting range tombstones across the two shards, at most 8 successful non-empty changes from start to switch (each batch at most 32 keys, each value at most 1 MiB); out-of-scope requests and a concurrent move raise `ValueError` without publishing their changes. A non-blocking `root/move.lock` serializes moves across processes; the root operation lock doubles as the switch barrier so every write confirmed under the old boundary is included in the switch result.

With a callback, `checkpoint("copying")` fires after the start point is fixed and before the receiver draft is complete, and `checkpoint("ready")` fires after the draft is durable and before the switch; each fires once. Locks are never held across the callbacks, so other processes keep reading and writing while paused. The receiver draft materializes the resolved current values of the moving prefix into `Store(root/left)` (left's original runs are retained); post-draft right runs are handed to the left at the file level (hardlinks, so large values are not rewritten during the final phase) and right-tail records are shadowed in the left view, while the right store keeps its tail and its unroutable history. The boundary flip is one atomic `partition.json` replace, so a killed process reopens either the complete old boundary (with all confirmed writes visible, allowing a retry) or the complete new one. The final switch phase (ready callback return to `move` completion) performs only metadata and tiny-record IO, bounded by the 256 KiB migration budget. The underlying `Store` class and its on-disk format remain unchanged and fully usable directly.

## Run locally

Python 3.9+ with the standard library on POSIX. The demo uses synthetic byte values, a temporary directory, and corruption of an actual published file after a valid compaction.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

The demo prints `[('value', b'two')]` before and after compaction, with two initial runs and one final run. `reclaimed` is the number of bytes freed. The final line is `corruption=refused manifest_unchanged=True`.
