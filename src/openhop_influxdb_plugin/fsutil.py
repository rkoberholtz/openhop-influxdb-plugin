from __future__ import annotations

import errno
import os
from pathlib import Path

# Syncing a directory is not supported everywhere: Windows cannot open one, and
# network, FUSE and container mounts refuse with all sorts of codes (EINVAL, ENOTSUP,
# ENOSYS, EACCES, ...). Only these mean the disk failed to store what was written;
# any other error means "cannot be done here" and is not a failure of the write.
_IO_FAILURES = {errno.EIO, errno.ENOSPC, errno.EDQUOT}


def atomic_write(path: Path, data: bytes, tmp: Path | None = None) -> None:
    """Replace ``path`` with ``data`` so that a crash or power cut leaves either the
    old or the new file, never a missing or truncated one.

    The data is flushed to disk before the rename, and the directory afterwards, so
    the rename cannot reach the disk ahead of the contents.
    """
    tmp = tmp or path.with_name(path.name + ".tmp")
    try:
        with open(tmp, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    except OSError:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
        raise
    fsync_dir(path.parent)


def fsync_dir(directory: Path) -> None:
    """Flush a directory's entries (a rename) to disk; raises OSError on I/O failure."""
    if os.name == "nt":
        return  # directories cannot be opened or synced on Windows
    try:
        fd = os.open(directory, os.O_RDONLY)
    except OSError as exc:
        # Some mounts (FUSE, network, sandboxes) refuse to open a directory at all:
        # it cannot be synced there, which is not a failure of this write.
        if exc.errno in _IO_FAILURES:
            raise
        return
    try:
        os.fsync(fd)
    except OSError as exc:
        if exc.errno in _IO_FAILURES:
            raise
    finally:
        os.close(fd)
