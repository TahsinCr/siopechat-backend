"""Typed settings persistence with atomic JSON writes and event emission."""

from __future__ import annotations

import asyncio
import math
from dataclasses import asdict, replace
from typing import Any

import orjson

from ..events import BackendEventDispatcher, EventNames
from ..paths import AppPaths
from ..storage.files import atomic_write_bytes
from ..storage.locks import file_lock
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
            self._current = await asyncio.to_thread(self._read_settings)
            return self._current

    def _read_settings(self) -> AppSettings:
        path = self._paths.settings_path
        try:
            raw = path.read_bytes()
        except FileNotFoundError:
            raw = b""
        if not raw.strip():
            return AppSettings()
        try:
            data = orjson.loads(raw)
        except orjson.JSONDecodeError as exc:
            raise ValidationError("Invalid settings payload: malformed JSON") from exc
        if not isinstance(data, dict):
            raise ValidationError("Invalid settings payload: expected JSON object")
        return AppSettings(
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

            for int_field in ("max_open_chats", "history_window_size"):
                if int_field in changes:
                    raw = changes[int_field]
                    if isinstance(raw, bool):
                        raise ValidationError(f"{int_field} must be an integer >= 1")
                    try:
                        coerced_int = int(raw)
                    except (TypeError, ValueError, OverflowError) as exc:
                        raise ValidationError(f"{int_field} must be an integer >= 1") from exc
                    if coerced_int < 1:
                        raise ValidationError(f"{int_field} must be >= 1")
                    changes[int_field] = coerced_int

            if "model_cache_ttl_seconds" in changes:
                raw_ttl = changes["model_cache_ttl_seconds"]
                if isinstance(raw_ttl, bool):
                    raise ValidationError("model_cache_ttl_seconds must be >= 0")
                try:
                    coerced_ttl = float(raw_ttl)
                except (TypeError, ValueError, OverflowError) as exc:
                    raise ValidationError("model_cache_ttl_seconds must be numeric") from exc
                if not math.isfinite(coerced_ttl) or coerced_ttl < 0:
                    raise ValidationError("model_cache_ttl_seconds must be >= 0")
                changes["model_cache_ttl_seconds"] = coerced_ttl

            if "tool_timeout_seconds" in changes:
                raw_timeout = changes["tool_timeout_seconds"]
                if isinstance(raw_timeout, bool):
                    raise ValidationError("tool_timeout_seconds must be >= 1.0")
                try:
                    coerced_timeout = float(raw_timeout)
                except (TypeError, ValueError, OverflowError) as exc:
                    raise ValidationError("tool_timeout_seconds must be numeric") from exc
                if not math.isfinite(coerced_timeout) or coerced_timeout < 1.0:
                    raise ValidationError("tool_timeout_seconds must be >= 1.0")
                changes["tool_timeout_seconds"] = coerced_timeout

            for bool_field in ("auto_sync_chats", "check_updates_on_start"):
                if bool_field in changes and not isinstance(changes[bool_field], bool):
                    raise ValidationError(f"{bool_field} must be a boolean")

            account_key = changes.get("default_account_key")
            if account_key is not None and not isinstance(account_key, str):
                raise ValidationError("default_account_key must be a string or None")
            if "language" in changes and not isinstance(changes["language"], str):
                raise ValidationError("language must be a string")
            if "extra" in changes and not isinstance(changes["extra"], dict):
                raise ValidationError("extra must be a dictionary")

            write = asyncio.create_task(self._commit_settings(changes))
            try:
                updated = await asyncio.shield(write)
            except asyncio.CancelledError:
                await asyncio.gather(asyncio.shield(write), return_exceptions=True)
                raise
            self._current = updated

        await self._events.emit(
            EventNames.SETTINGS_CHANGED,
            data={"changed_keys": sorted(changes.keys())},
        )
        return updated

    async def _commit_settings(self, changes: dict[str, Any]) -> AppSettings:
        path = self._paths.settings_path
        async with file_lock(path.with_suffix(path.suffix + ".lock")):
            return await asyncio.to_thread(self._write_settings, changes)

    def _write_settings(self, changes: dict[str, Any]) -> AppSettings:
        updated = replace(self._read_settings(), **changes)
        payload = orjson.dumps(asdict(updated), option=orjson.OPT_INDENT_2 | orjson.OPT_SORT_KEYS)
        atomic_write_bytes(self._paths.settings_path, payload, mode=0o600)
        return updated
