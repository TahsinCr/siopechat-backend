"""Single-worker-thread AsyncSQLite storage engine with WAL mode and orjson helpers."""

from __future__ import annotations

import asyncio
import sqlite3
import zlib
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import AbstractAsyncContextManager
from pathlib import Path
from typing import Any, TypeVar

import orjson

from ..types import StorageError
from .files import ensure_private_file
from .locks import file_lock
from .schema import apply_migrations

_T = TypeVar("_T")


def dumps_json(value: Any) -> str:
    """Serialize Python structures to compact UTF-8 JSON using orjson."""
    return orjson.dumps(value).decode("utf-8")


def loads_json(raw: str | bytes | None, *, default: Any = None) -> Any:
    """Deserialize JSON text/bytes safely, falling back to default on empty input."""
    if raw is None or raw == "" or raw == b"":
        return default
    return orjson.loads(raw)


def fold_search_text(text: str) -> str:
    """Normalize text for case-insensitive Unicode/Turkish substring matching."""
    return text.replace("İ", "i").casefold().replace("\u0307", "")


def _contains_folded(haystack: Any, needle: Any) -> int:
    if haystack is None or needle is None:
        return 0
    return 1 if str(needle) in fold_search_text(str(haystack)) else 0


class AsyncSQLite:
    """All SQLite I/O serialized on one dedicated worker thread so the event loop never blocks."""

    def __init__(self, db_path: Path, *, cache_kib: int = 8000) -> None:
        self._db_path = db_path.resolve()
        self._cache_kib = cache_kib
        self._executor: ThreadPoolExecutor | None = ThreadPoolExecutor(
            max_workers=1,
            thread_name_prefix="siopechat-sqlite",
        )
        self._conn: sqlite3.Connection | None = None
        self._close_task: asyncio.Task[None] | None = None
        self._schema_version = 0

    @property
    def db_path(self) -> Path:
        """Path to the SQLite database file."""
        return self._db_path

    @property
    def schema_version(self) -> int:
        """Current migrated schema version."""
        return self._schema_version

    @property
    def is_open(self) -> bool:
        """Return whether the database connection is open."""
        return self._conn is not None and self._close_task is None

    async def open(self) -> AsyncSQLite:
        """Open the SQLite connection on the dedicated worker thread and apply pragmas/schema."""
        if self.is_open:
            return self
        if self._close_task is not None or self._executor is None:
            raise StorageError("AsyncSQLite cannot be reopened after close()", code="sqlite_closed")
        async with self.resource_lock("startup"):
            opening = asyncio.create_task(self.run(self._open_sync))
            try:
                await asyncio.shield(opening)
            except asyncio.CancelledError:
                await asyncio.gather(asyncio.shield(opening), return_exceptions=True)
                raise
        return self

    def resource_lock(
        self, namespace: str, key: str | None = None
    ) -> AbstractAsyncContextManager[None]:
        """Coordinate shared state with a bounded number of lock files per namespace."""
        name = namespace if key is None else f"{namespace}-{zlib.crc32(key.encode()) % 256:02x}"
        root = self._db_path.with_suffix(self._db_path.suffix + ".locks")
        return file_lock(root / name)

    def _open_sync(self) -> None:
        if self._conn is not None:
            return
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(
            str(self._db_path),
            timeout=5.0,
            isolation_level=None,
            check_same_thread=True,
        )
        try:
            conn.row_factory = sqlite3.Row
            conn.create_function("contains_folded", 2, _contains_folded, deterministic=True)
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.execute("PRAGMA busy_timeout=5000")
            conn.execute("PRAGMA temp_store=MEMORY")
            conn.execute(f"PRAGMA cache_size=-{abs(self._cache_kib)}")
            conn.execute("PRAGMA foreign_keys=ON")
            self._schema_version = apply_migrations(conn)
            ensure_private_file(self._db_path, mode=0o600)
        except BaseException:
            conn.close()
            raise
        self._conn = conn

    async def run(self, fn: Callable[..., _T], *args: Any) -> _T:
        """Execute a synchronous callable on the dedicated SQLite worker thread."""
        if self._close_task is not None or self._executor is None:
            raise StorageError("AsyncSQLite is closed", code="sqlite_closed")
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(self._executor, fn, *args)

    async def execute(self, sql: str, params: Sequence[Any] = ()) -> int:
        """Run a write statement inside a transaction and return affected row count."""
        return await self.run(self._execute_sync, sql, params)

    def _execute_sync(self, sql: str, params: Sequence[Any]) -> int:
        conn = self._require_conn()
        with conn:
            before = conn.total_changes
            conn.execute(sql, params)
            return conn.total_changes - before

    async def execute_many(self, sql: str, seq_of_params: Sequence[Sequence[Any]]) -> int:
        """Run a parameterized batch write inside one transaction."""

        def _batch(conn: sqlite3.Connection) -> int:
            before = conn.total_changes
            conn.executemany(sql, seq_of_params)
            return conn.total_changes - before

        return await self.transaction(_batch)

    async def fetch_one(self, sql: str, params: Sequence[Any] = ()) -> sqlite3.Row | None:
        """Fetch zero or one row cleanly."""
        return await self.run(self._fetch_one_sync, sql, params)

    def _fetch_one_sync(self, sql: str, params: Sequence[Any]) -> sqlite3.Row | None:
        conn = self._require_conn()
        return conn.execute(sql, params).fetchone()

    async def fetch_all(self, sql: str, params: Sequence[Any] = ()) -> list[sqlite3.Row]:
        """Fetch all matching rows."""
        return await self.run(self._fetch_all_sync, sql, params)

    def _fetch_all_sync(self, sql: str, params: Sequence[Any]) -> list[sqlite3.Row]:
        conn = self._require_conn()
        return conn.execute(sql, params).fetchall()

    async def read(self, fn: Callable[[sqlite3.Connection], _T]) -> _T:
        """Read related rows from one SQLite snapshot on the dedicated worker."""

        def _read() -> _T:
            with self._require_conn() as conn:
                conn.execute("BEGIN")
                return fn(conn)

        return await self.run(_read)

    async def transaction(self, fn: Callable[[sqlite3.Connection], _T]) -> _T:
        """Run an atomic multi-statement unit of work inside one SQLite transaction."""

        def _tx() -> _T:
            with self._require_conn() as conn:
                conn.execute("BEGIN IMMEDIATE")
                return fn(conn)

        return await self.run(_tx)

    async def close(self) -> None:
        """Drain queued SQLite work, checkpoint WAL, and close the owning worker."""
        if self._close_task is None:
            self._close_task = asyncio.create_task(self._close(), name="siopechat-sqlite-close")
        await asyncio.shield(self._close_task)

    async def _close(self) -> None:
        executor = self._executor
        if executor is not None:
            try:
                await asyncio.get_running_loop().run_in_executor(executor, self._close_sync)
            finally:
                self._executor = None
                executor.shutdown(wait=False)

    def _close_sync(self) -> None:
        if self._conn is not None:
            try:
                self._conn.execute("PRAGMA wal_checkpoint(PASSIVE)")
            except sqlite3.Error:
                pass
            self._conn.close()
            self._conn = None

    def _require_conn(self) -> sqlite3.Connection:
        if self._conn is None:
            raise StorageError("AsyncSQLite has not been opened", code="sqlite_not_open")
        return self._conn
