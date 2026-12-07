from pathlib import Path
from tempfile import TemporaryDirectory

from segments import CorruptRun, Store


with TemporaryDirectory() as directory:
    store = Store(directory)
    store.flush({"obsolete": b"old", "value": b"one"})
    store.flush({"obsolete": None, "value": b"two"})
    print(f"before={store.read('a', 'z')} runs={len(store.active())}")
    store.compact()
    reclaimed = store.reclaim()
    print(f"after={Store(directory).read('a', 'z')} runs={len(store.active())} reclaimed={reclaimed}")
    store.flush({"value": b"three"})
    old = Path(directory) / store.active()[0]["file"]
    old.write_bytes(old.read_bytes().replace(b"74776f", b"626164"))
    prior = store.manifest.read_bytes()
    try:
        store.compact()
    except CorruptRun:
        print(f"corruption=refused manifest_unchanged={prior == store.manifest.read_bytes()}")
    else:
        raise AssertionError("corrupt input was accepted")
