"""Cooperate across backend processes without holding a SQLite transaction over I/O."""

from __future__ import annotations

import asyncio
import errno
import os
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

from ..types import StorageError

if sys.platform == "win32":
    import msvcrt

    def _try_lock(fd: int) -> None:
        msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
else:
    import fcntl

    def _try_lock(fd: int) -> None:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)


@asynccontextmanager
async def file_lock(path: Path) -> AsyncIterator[None]:
    """Hold a cancellable OS lock. Keep the lock file in place after releasing it."""
    try:
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
    except OSError as exc:
        raise StorageError(
            f"Cannot open shared state lock: {path.name}", code="lock_failed"
        ) from exc
    try:
        delay = 0.01
        while True:
            try:
                _try_lock(fd)
                break
            except OSError as exc:
                if exc.errno not in (errno.EACCES, errno.EAGAIN):
                    raise StorageError(
                        f"Cannot acquire shared state lock: {path.name}", code="lock_failed"
                    ) from exc
            await asyncio.sleep(delay)
            delay = min(delay * 2, 0.1)
        yield
    finally:
        os.close(fd)
