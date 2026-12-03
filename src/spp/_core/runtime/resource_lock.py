"""Cross-process lock shared by policy editors and publishers."""
from contextlib import contextmanager
import fcntl
from pathlib import Path


@contextmanager
def resource_lock(path: Path):
    # Adjacent lock survives atomic replacement of the resource inode.
    with path.with_name(f".{path.name}.lock").open("a") as stream:
        fcntl.flock(stream, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(stream, fcntl.LOCK_UN)
