"""Typed settings persistence with atomic JSON writes and event emission."""

from __future__ import annotations

import asyncio
from dataclasses import asdict, replace
from typing import Any

import orjson

from ..events import BackendEventDispatcher, EventNames
from ..paths import AppPaths
from ..storage.files import atomic_write_bytes
from ..types import AppSettings, ValidationError


class SettingsService:
    """Manages typed AppSettings persisted atomically to config.json."""

    def __init__(self, paths: AppPaths, events: BackendEventDispatcher) -> None:
        self._paths = paths
        self._events = events
        self._lock = asyncio.Lock()
        self._current = AppSettings()

    async def load(self) -> AppSettings:
        """Load persisted settings from disk or return defaults if absent."""
        async with self._lock:
            path = self._paths.settings_path
            if not path.exists():
                self._current = AppSettings()
                return self._current
            raw = await asyncio.to_thread(path.read_bytes)
            if not raw.strip():
                self._current = AppSettings()
                return self._current
            data = orjson.loads(raw)
            if not isinstance(data, dict):
                raise ValidationError("Invalid settings payload: expected JSON object")
            self._current = AppSettings(
                language=str(data.get("language", "en")),
                default_account_key=data.get("default_account_key"),
                auto_sync_chats=bool(data.get("auto_sync_chats", True)),
                max_open_chats=max(1, int(data.get("max_open_chats", 4))),
                history_window_size=max(1, int(data.get("history_window_size", 40))),
                model_cache_ttl_seconds=max(0.0, float(data.get("model_cache_ttl_seconds", 300.0))),
                check_updates_on_start=bool(data.get("check_updates_on_start", True)),
                tool_timeout_seconds=max(1.0, float(data.get("tool_timeout_seconds", 180.0))),
                extra=dict(data.get("extra") or {}),
            )
            return self._current

    def get(self) -> AppSettings:
        """Return the active in-memory AppSettings snapshot."""
        return self._current

    async def update(self, **changes: Any) -> AppSettings:
        """Validate, atomically persist, and publish settings changes."""
        async with self._lock:
            valid_fields = {
                "language",
                "default_account_key",
                "auto_sync_chats",
                "max_open_chats",
                "history_window_size",
                "model_cache_ttl_seconds",
                "check_updates_on_start",
                "tool_timeout_seconds",
                "extra",
            }
            unknown = set(changes) - valid_fields
            if unknown:
                raise ValidationError(f"Unknown settings field(s): {sorted(unknown)}")

            if "max_open_chats" in changes and int(changes["max_open_chats"]) < 1:
                raise ValidationError("max_open_chats must be >= 1")
            if "history_window_size" in changes and int(changes["history_window_size"]) < 1:
                raise ValidationError("history_window_size must be >= 1")
            if "tool_timeout_seconds" in changes and float(changes["tool_timeout_seconds"]) < 1.0:
                raise ValidationError("tool_timeout_seconds must be >= 1.0")

            updated = replace(self._current, **changes)
            payload = orjson.dumps(
                asdict(updated), option=orjson.OPT_INDENT_2 | orjson.OPT_SORT_KEYS
            )
            await asyncio.to_thread(
                atomic_write_bytes, self._paths.settings_path, payload, mode=0o600
            )
            self._current = updated

        await self._events.emit(
            EventNames.SETTINGS_CHANGED,
            data={"changed_keys": sorted(changes.keys())},
        )
        return updated
