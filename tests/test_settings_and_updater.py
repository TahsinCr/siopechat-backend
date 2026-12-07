"""Unit tests for SettingsService and UpdaterService."""

from __future__ import annotations

import asyncio
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from siopechat_backend import BackendEvent, EventNames, SiopeBackend, ValidationError
from tests.fakes import FakeProviderRegistry


class SettingsAndUpdaterTests(unittest.IsolatedAsyncioTestCase):
    async def test_invalid_startup_settings_and_concurrent_close(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg = Path(tmp) / "config" / "config.json"
            cfg.parent.mkdir()
            cfg.write_text("{invalid", encoding="utf-8")
            with self.assertRaisesRegex(ValidationError, "malformed JSON"):
                await SiopeBackend.open(tmp)
            self.assertFalse((Path(tmp) / "data" / "siopechat.sqlite3").exists())
            cfg.unlink()
            backend = await SiopeBackend.open(tmp)
            for field in ("model_cache_ttl_seconds", "tool_timeout_seconds"):
                with self.subTest(field=field), self.assertRaises(ValidationError):
                    await backend.settings.update(**{field: float("nan")})

            entered = asyncio.Event()
            release = asyncio.Event()

            async def slow_cleanup() -> None:
                entered.set()
                await release.wait()

            with patch.object(backend.messages, "close", side_effect=slow_cleanup) as cleanup:
                first = asyncio.create_task(backend.close())
                await asyncio.wait_for(entered.wait(), 2)
                first.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await first
                second = asyncio.create_task(backend.close())
                await asyncio.sleep(0)
                self.assertFalse(second.done())
                release.set()
                await asyncio.wait_for(second, 2)
                cleanup.assert_awaited_once()
                self.assertFalse(backend.db.is_open)

    async def test_settings_persistence_and_updater_methods(self) -> None:
        registry = FakeProviderRegistry()

        async def _fake_pypi_fetch(url: str) -> dict[str, object]:
            del url
            return {
                "info": {
                    "version": "1.2.0",
                    "package_url": "https://pypi.org/project/siopechat-backend/",
                }
            }

        events: list[BackendEvent] = []
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(
                tmp,
                provider_factory=registry,
                update_fetcher=_fake_pypi_fetch,
            ) as backend:

                async def _on_event(env: object) -> None:
                    events.append(getattr(env, "event"))

                sub = await backend.events.subscribe(
                    _on_event, event_type=EventNames.SETTINGS_CHANGED
                )
                try:
                    updated = await backend.settings.update(
                        language="tr",
                        max_open_chats=6,
                        auto_sync_chats=False,
                    )
                    self.assertEqual(updated.language, "tr")
                    self.assertEqual(updated.max_open_chats, 6)
                    self.assertEqual(len(events), 1)

                    reloaded = await backend.settings.load()
                    self.assertEqual(reloaded.language, "tr")
                    self.assertFalse(reloaded.auto_sync_chats)

                    self.assertEqual(
                        backend.updater.detect_install_method(
                            executable_path="/home/u/.local/share/uv/tools/siopechat/bin/python"
                        ),
                        "uv_tool",
                    )
                    self.assertEqual(
                        backend.updater.detect_install_method(
                            executable_path="/home/u/.local/pipx/venvs/siopechat/bin/python"
                        ),
                        "pipx",
                    )

                    info = await backend.updater.check_update(
                        "siopechat-backend",
                        current_version="0.1.0a0",
                        method="uv_tool",
                    )
                    self.assertTrue(info.update_available)
                    self.assertEqual(info.latest_version, "1.2.0")
                    self.assertEqual(info.upgrade_command, "uv tool upgrade siopechat-backend")

                    from siopechat_backend.services.updater import _parse_version_tuple

                    self.assertLess(
                        _parse_version_tuple("2.0.0a0"), _parse_version_tuple("2.0.0b1")
                    )
                    self.assertLess(
                        _parse_version_tuple("2.0.0b1"), _parse_version_tuple("2.0.0rc1")
                    )
                    self.assertLess(_parse_version_tuple("2.0.0rc1"), _parse_version_tuple("2.0.0"))
                    self.assertEqual(_parse_version_tuple("2.0"), _parse_version_tuple("2.0.0"))

                    with patch.dict(os.environ, {"SIOPECHAT_INSTALL_METHOD": "winget"}):
                        self.assertEqual(backend.updater.detect_install_method(), "winget")
                        self.assertEqual(
                            backend.updater.upgrade_command_for("siopechat", "winget"),
                            "winget upgrade TahsinCr.SiopeChat",
                        )
                        self.assertFalse(backend.updater.can_self_upgrade("winget"))
                    with patch.dict(os.environ, {"SIOPECHAT_INSTALL_METHOD": "msi"}):
                        self.assertEqual(backend.updater.detect_install_method(), "msi")
                        self.assertIsNone(backend.updater.upgrade_command_for("siopechat", "msi"))
                        self.assertFalse(backend.updater.can_self_upgrade("msi"))
                    self.assertEqual(
                        backend.updater.detect_install_method(
                            executable_path="/opt/homebrew/Cellar/siopechat/1.0/bin/python"
                        ),
                        "homebrew",
                    )
                    self.assertTrue(backend.updater.can_self_upgrade("uv_tool"))
                    self.assertFalse(backend.updater.can_self_upgrade("aur"))
                finally:
                    await sub.cancel()


if __name__ == "__main__":
    unittest.main()
