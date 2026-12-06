"""Unit tests for paths, atomic files, bounded caches, and single-thread AsyncSQLite."""

from __future__ import annotations

import asyncio
import os
import sqlite3
import stat
import tempfile
import threading
import unittest
from pathlib import Path

from siopechat_backend.paths import AppPaths
from siopechat_backend.storage.cache import BoundedLRUCache, TTLCache
from siopechat_backend.storage.files import atomic_write_bytes, safe_join, sanitize_filename
from siopechat_backend.storage.schema import SCHEMA_VERSION
from siopechat_backend.storage.sqlite import AsyncSQLite, dumps_json, loads_json
from siopechat_backend.types import StorageError


class StorageAndCacheTests(unittest.IsolatedAsyncioTestCase):
    async def test_failed_batch_and_transaction_leave_no_partial_writes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = await AsyncSQLite(Path(tmp) / "test.sqlite3").open()
            try:
                await db.execute("CREATE TABLE batch_test (id INTEGER PRIMARY KEY)")
                insert = "INSERT INTO batch_test VALUES (?)"
                with self.assertRaises(sqlite3.IntegrityError):
                    await db.execute_many(insert, [(1,), (1,)])

                def fail(conn: sqlite3.Connection) -> None:
                    conn.execute(insert, (2,))
                    raise RuntimeError("abort")

                with self.assertRaisesRegex(RuntimeError, "abort"):
                    await db.transaction(fail)
                self.assertEqual(await db.fetch_all("SELECT id FROM batch_test"), [])
                self.assertEqual(await db.execute_many(insert, [(3,), (4,)]), 2)
            finally:
                await db.close()

    async def test_app_paths_ensure_permissions(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            paths = AppPaths.resolve(tmp).ensure()
            self.assertEqual(paths.config_dir, Path(tmp).resolve() / "config")
            self.assertEqual(paths.db_path, Path(tmp).resolve() / "data" / "siopechat.sqlite3")
            self.assertEqual(paths.downloads_dir, Path(tmp).resolve() / "downloads")
            if os.name == "posix":
                mode = stat.S_IMODE(paths.data_dir.stat().st_mode)
                self.assertEqual(mode, 0o700)

    async def test_app_paths_env_and_default_downloads(self) -> None:
        from unittest.mock import patch

        with tempfile.TemporaryDirectory() as tmp:
            env = {
                "SIOPECHAT_CONFIG_DIR": f"{tmp}/cfg",
                "SIOPECHAT_DATA_DIR": f"{tmp}/dat",
                "SIOPECHAT_CACHE_DIR": f"{tmp}/cch",
                "SIOPECHAT_ARTIFACTS_DIR": f"{tmp}/art",
                "SIOPECHAT_SESSIONS_DIR": f"{tmp}/ses",
            }
            with (
                patch.dict(os.environ, env, clear=False),
                patch(
                    "siopechat_backend.paths.user_downloads_dir", return_value=f"{tmp}/OSDownloads"
                ),
            ):
                os.environ.pop("SIOPECHAT_HOME", None)
                os.environ.pop("SIOPECHAT_DOWNLOADS_DIR", None)
                paths = AppPaths.resolve().ensure()
                self.assertEqual(
                    paths.downloads_dir, Path(f"{tmp}/OSDownloads/SiopeChat").resolve()
                )
                self.assertEqual(paths.artifacts_dir, Path(f"{tmp}/art").resolve())
                self.assertEqual(paths.sessions_dir, Path(f"{tmp}/ses").resolve())
                self.assertTrue(paths.downloads_dir.is_dir())

    async def test_default_app_paths_use_dot_siopechat_and_legacy_migration(self) -> None:
        from unittest.mock import patch

        from siopechat_backend.legacy_migration import migrate_legacy_xdg_paths

        with tempfile.TemporaryDirectory() as tmp:
            fake_home = Path(tmp) / "home"
            legacy_cfg = Path(tmp) / "xdg_cfg" / "siopechat"
            legacy_data = Path(tmp) / "xdg_data" / "siopechat"
            legacy_cfg.mkdir(parents=True)
            legacy_data.mkdir(parents=True)
            (legacy_cfg / "config.json").write_text('{"max_open_chats": 3}', encoding="utf-8")
            (legacy_data / "siopechat.sqlite3").write_bytes(b"sqlite-dummy")
            (legacy_data / "sessions").mkdir()
            (legacy_data / "sessions" / "acc1.json").write_text("{}", encoding="utf-8")

            with (
                patch.dict(os.environ, {}, clear=True),
                patch("pathlib.Path.home", return_value=fake_home),
                patch("siopechat_backend.paths.user_cache_dir", return_value=f"{tmp}/xdg_cache"),
                patch(
                    "siopechat_backend.paths.user_downloads_dir", return_value=f"{tmp}/Downloads"
                ),
                patch(
                    "siopechat_backend.legacy_migration.user_config_dir",
                    return_value=str(legacy_cfg),
                ),
                patch(
                    "siopechat_backend.legacy_migration.user_data_dir",
                    return_value=str(legacy_data),
                ),
            ):
                paths = AppPaths.resolve()
                self.assertEqual(paths.config_dir, (fake_home / ".siopechat" / "config").resolve())
                self.assertEqual(paths.data_dir, (fake_home / ".siopechat" / "data").resolve())
                self.assertEqual(paths.cache_dir, Path(f"{tmp}/xdg_cache").resolve())
                self.assertEqual(paths.downloads_dir, Path(f"{tmp}/Downloads/SiopeChat").resolve())

                migrate_legacy_xdg_paths(paths)
                self.assertTrue((paths.config_dir / "config.json").is_file())
                self.assertTrue((paths.data_dir / "siopechat.sqlite3").is_file())
                self.assertTrue((paths.data_dir / "sessions" / "acc1.json").is_file())
                self.assertFalse(legacy_cfg.exists())
                self.assertFalse(legacy_data.exists())

                # No-op when legacy directories no longer exist.
                migrate_legacy_xdg_paths(paths)

    async def test_safe_join_and_atomic_write(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp) / "downloads"
            base.mkdir()
            target = safe_join(base, "../../etc/passwd")
            self.assertEqual(target.parent, base.resolve())
            self.assertEqual(target.name, "passwd")

            atomic_write_bytes(target, b"hello", mode=0o600)
            self.assertEqual(target.read_bytes(), b"hello")
            if os.name == "posix":
                self.assertEqual(stat.S_IMODE(target.stat().st_mode), 0o600)

            outside = Path(tmp) / "outside.txt"
            outside.write_text("secret", encoding="utf-8")
            escape_link = base / "escape.txt"
            escape_link.symlink_to(outside)
            with self.assertRaises(StorageError):
                safe_join(base, "escape.txt")

            self.assertEqual(sanitize_filename(".."), "file")

    async def test_bounded_lru_and_ttl_cache(self) -> None:
        evicted: list[tuple[str, int]] = []
        lru: BoundedLRUCache[str, int] = BoundedLRUCache(
            2,
            on_evict=lambda k, v: evicted.append((k, v)),
        )
        lru.put("a", 1)
        lru.put("b", 2)
        self.assertEqual(lru.get("a"), 1)
        lru.put("c", 3)
        self.assertEqual(lru.keys(), ("a", "c"))
        self.assertEqual(evicted, [("b", 2)])
        self.assertEqual(lru.evict("a"), 1)
        self.assertNotIn("a", lru)

        ttl: TTLCache[str, str] = TTLCache(ttl_seconds=0.05, max_entries=2)
        ttl.put("k1", "v1")
        self.assertEqual(ttl.get("k1"), "v1")
        await asyncio.sleep(0.06)
        self.assertIsNone(ttl.get("k1"))

    async def test_async_sqlite_single_thread_wal_and_transactions(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = AsyncSQLite(Path(tmp) / "data" / "test.sqlite3")
            await db.open()
            try:
                self.assertTrue(db.is_open)
                self.assertEqual(db.schema_version, SCHEMA_VERSION)
                mode_row = await db.fetch_one("PRAGMA journal_mode")
                self.assertIsNotNone(mode_row)
                assert mode_row is not None
                self.assertEqual(str(mode_row[0]).lower(), "wal")

                thread_ids: list[int] = []

                def _record_thread(conn: object) -> None:
                    del conn
                    thread_ids.append(threading.get_ident())

                await asyncio.gather(
                    db.transaction(_record_thread),
                    db.transaction(_record_thread),
                    db.transaction(_record_thread),
                )
                self.assertEqual(len(set(thread_ids)), 1)
                self.assertNotEqual(thread_ids[0], threading.get_ident())

                await db.execute(
                    "INSERT INTO accounts(key, provider, label, enabled, updated_at) VALUES(?, ?, ?, ?, ?)",
                    ("chatgpt:default", "chatgpt", "personal", 1, 1.0),
                )
                row = await db.fetch_one(
                    "SELECT label FROM accounts WHERE key = ?", ("chatgpt:default",)
                )
                self.assertIsNotNone(row)
                assert row is not None
                self.assertEqual(row["label"], "personal")

                payload = dumps_json({"parts": [{"id": "p1", "kind": "text", "text": "ok"}]})
                self.assertEqual(loads_json(payload)["parts"][0]["text"], "ok")
            finally:
                await db.close()
                self.assertFalse(db.is_open)


if __name__ == "__main__":
    unittest.main()
