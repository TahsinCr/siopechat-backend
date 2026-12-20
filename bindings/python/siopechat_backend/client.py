"""Thin `SiopeBackend` facade delegating every call to `siopechat-daemon` over IPC."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator, Callable, Coroutine, Generator
from types import TracebackType
from typing import Any

from ._transport import DaemonTransport
from .types import (
    AccountInfo,
    AgentRunRecord,
    AppPaths,
    AppSettings,
    AudioLimits,
    AudioStreamEvent,
    BroadcastEvent,
    BrowserProfileInfo,
    ChatPage,
    ChatSummary,
    ChatWindow,
    DownloadRecord,
    FilePreview,
    MessageRecord,
    ModelInfo,
    ProjectAttachmentRecord,
    ProjectRecord,
    QuotaRecord,
    RawCookie,
    ScheduleRecord,
    SearchResult,
    StreamUpdate,
    TagRecord,
    UpdateInfo,
)


class _OpenHandle:
    def __init__(self, coro: Coroutine[Any, Any, SiopeBackend]) -> None:
        self._coro = coro
        self._backend: SiopeBackend | None = None

    def __await__(self) -> Generator[Any, None, SiopeBackend]:
        return self._coro.__await__()

    async def __aenter__(self) -> SiopeBackend:
        self._backend = await self._coro
        return self._backend

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        if self._backend is not None:
            await self._backend.close()
            self._backend = None


class _AccountsClient:
    def __init__(self, t: DaemonTransport) -> None:
        self._t = t

    async def list(self) -> tuple[AccountInfo, ...]:
        return tuple(AccountInfo.from_dict(x) for x in await self._t.call("accounts.list"))

    async def get(self, account_key: str) -> AccountInfo:
        return AccountInfo.from_dict(
            await self._t.call("accounts.get", {"account_key": account_key})
        )

    async def resolve(
        self, account: str | None = None, *, provider: str | None = None
    ) -> AccountInfo:
        return AccountInfo.from_dict(
            await self._t.call("accounts.resolve", {"account": account, "provider": provider})
        )

    async def import_cookies(
        self,
        provider: str,
        cookies: list[RawCookie] | list[dict[str, Any]],
        *,
        label: str | None = None,
        client_req_id: str | None = None,
    ) -> AccountInfo:
        payload = [c.to_dict() if isinstance(c, RawCookie) else c for c in cookies]
        return AccountInfo.from_dict(
            await self._t.call(
                "accounts.import_cookies",
                {"provider": provider, "label": label, "cookies": payload},
                client_req_id=client_req_id,
            )
        )

    async def list_browser_profiles(
        self, browser: str | None = None
    ) -> tuple[BrowserProfileInfo, ...]:
        rows = await self._t.call("accounts.list_browser_profiles", {"browser": browser})
        return tuple(BrowserProfileInfo(**r) for r in rows)

    async def add_from_browser(
        self,
        provider: str,
        *,
        label: str | None = None,
        browser: str | None = None,
        profile_id: str | None = None,
    ) -> AccountInfo:
        return AccountInfo.from_dict(
            await self._t.call(
                "accounts.add_from_browser",
                {
                    "provider": provider,
                    "label": label,
                    "browser": browser,
                    "profile_id": profile_id,
                },
            )
        )

    async def rename(self, account_key: str, new_label: str) -> AccountInfo:
        return AccountInfo.from_dict(
            await self._t.call(
                "accounts.rename", {"account_key": account_key, "new_label": new_label}
            )
        )

    async def set_enabled(self, account_key: str, enabled: bool) -> AccountInfo:
        return AccountInfo.from_dict(
            await self._t.call(
                "accounts.set_enabled", {"account_key": account_key, "enabled": enabled}
            )
        )

    async def set_preferences(
        self,
        account_key: str,
        *,
        default_model: str | None = None,
        default_effort: str | None = None,
    ) -> AccountInfo:
        return AccountInfo.from_dict(
            await self._t.call(
                "accounts.set_preferences",
                {
                    "account_key": account_key,
                    "default_model": default_model,
                    "default_effort": default_effort,
                },
            )
        )

    async def verify(self, account_key: str) -> AccountInfo:
        return AccountInfo.from_dict(
            await self._t.call("accounts.verify", {"account_key": account_key})
        )

    async def remove(self, account_key: str) -> None:
        await self._t.call("accounts.remove", {"account_key": account_key})

    async def auth_login(
        self,
        provider: str,
        *,
        label: str | None = None,
        browser: str | None = None,
        timeout_ms: int = 120_000,
    ) -> AccountInfo:
        return AccountInfo.from_dict(
            await self._t.call(
                "accounts.auth_login",
                {
                    "provider": provider,
                    "label": label,
                    "browser": browser,
                    "timeout_ms": timeout_ms,
                },
            )
        )

    async def update_credentials(
        self, account_key: str, cookies: list[RawCookie] | list[dict[str, Any]]
    ) -> AccountInfo:
        payload = [c.to_dict() if isinstance(c, RawCookie) else c for c in cookies]
        return AccountInfo.from_dict(
            await self._t.call(
                "accounts.update_credentials",
                {"account_key": account_key, "cookies": payload},
            )
        )


class _ModelsClient:
    def __init__(self, t: DaemonTransport) -> None:
        self._t = t

    async def list(
        self,
        account_key: str,
        *,
        force_refresh: bool = False,
        temporary: bool = False,
        project_only: bool = False,
    ) -> tuple[ModelInfo, ...]:
        rows = await self._t.call(
            "models.list",
            {
                "account_key": account_key,
                "force_refresh": force_refresh,
                "temporary": temporary,
                "project_only": project_only,
            },
        )
        return tuple(ModelInfo.from_dict(m) for m in rows)

    async def sync_account(self, account_key: str) -> tuple[ModelInfo, ...]:
        rows = await self._t.call("models.sync", {"account_key": account_key})
        return tuple(ModelInfo.from_dict(m) for m in rows)

    @staticmethod
    def filter_for_context(
        models: tuple[ModelInfo, ...],
        *,
        temporary: bool = False,
        project_only: bool = False,
    ) -> tuple[ModelInfo, ...]:
        if not temporary and not project_only:
            return models
        return tuple(
            m
            for m in models
            if (not temporary or m.supports_temporary)
            and (not project_only or m.supports_project_only)
        )


class _ChatsClient:
    def __init__(self, t: DaemonTransport) -> None:
        self._t = t

    async def list(
        self,
        account_key: str | None = None,
        *,
        project_id: str | None = None,
        offset: int = 0,
        limit: int = 50,
    ) -> ChatPage:
        d = await self._t.call(
            "chats.list",
            {
                "account_key": account_key,
                "project_id": project_id,
                "offset": offset,
                "limit": limit,
            },
        )
        return ChatPage(
            items=tuple(ChatSummary.from_dict(i) for i in d["items"]),
            offset=int(d["offset"]),
            limit=int(d["limit"]),
            has_more=bool(d["has_more"]),
            from_cache=bool(d.get("from_cache", True)),
        )

    async def get_summary(self, chat_id: str) -> ChatSummary:
        return ChatSummary.from_dict(await self._t.call("chats.get_summary", {"chat_id": chat_id}))

    async def create(
        self,
        account_key: str,
        *,
        title: str | None = None,
        project_id: str | None = None,
        temporary: bool = False,
    ) -> ChatSummary:
        return ChatSummary.from_dict(
            await self._t.call(
                "chats.create",
                {
                    "account_key": account_key,
                    "title": title,
                    "project_id": project_id,
                    "temporary": temporary,
                },
            )
        )

    async def get_messages(
        self, chat_id: str, *, limit: int | None = None, before_ordinal: int | None = None
    ) -> ChatWindow:
        d = await self._t.call(
            "chats.get_messages",
            {"chat_id": chat_id, "limit": limit, "before_ordinal": before_ordinal},
        )
        return ChatWindow(
            chat=ChatSummary.from_dict(d["chat"]),
            messages=tuple(MessageRecord.from_dict(m) for m in d["messages"]),
            has_older=bool(d["has_older"]),
            oldest_ordinal=d.get("oldest_ordinal"),
            newest_ordinal=d.get("newest_ordinal"),
            from_cache=bool(d.get("from_cache", True)),
        )

    async def get_all_messages(self, chat_id: str) -> tuple[MessageRecord, ...]:
        rows = await self._t.call("chats.get_all_messages", {"chat_id": chat_id})
        return tuple(MessageRecord.from_dict(m) for m in rows)

    async def rename(self, chat_id: str, title: str) -> ChatSummary:
        return ChatSummary.from_dict(
            await self._t.call("chats.rename", {"chat_id": chat_id, "title": title})
        )

    async def delete(self, chat_id: str) -> None:
        await self._t.call("chats.delete", {"chat_id": chat_id})

    async def branch(self, chat_id: str, message_id: str) -> ChatSummary:
        return ChatSummary.from_dict(
            await self._t.call("chats.branch", {"chat_id": chat_id, "message_id": message_id})
        )

    async def move_to_project(self, chat_id: str, project_id: str | None) -> ChatSummary:
        return ChatSummary.from_dict(
            await self._t.call(
                "chats.move_to_project", {"chat_id": chat_id, "project_id": project_id}
            )
        )

    async def sync_account(self, account_key: str) -> tuple[ChatSummary, ...]:
        rows = await self._t.call("chats.sync_account", {"account_key": account_key})
        return tuple(ChatSummary.from_dict(r) for r in rows)

    async def evict(self, chat_id: str) -> None:
        await self._t.call("chats.evict", {"chat_id": chat_id})


class _MessagesClient:
    def __init__(self, t: DaemonTransport) -> None:
        self._t = t

    async def send(
        self,
        chat_id: str,
        prompt: str,
        *,
        model: str | None = None,
        effort: str | None = None,
        tool: str | Any | None = None,
        attachments: list[str] | None = None,
        tool_timeout: float | None = None,
    ) -> AsyncIterator[StreamUpdate]:
        tool_name = getattr(tool, "kind", tool)
        _sid, q = await self._t.open_stream(
            "messages.send",
            {
                "chat_id": chat_id,
                "prompt": prompt,
                "model": model,
                "effort": effort,
                "tool": tool_name,
                "attachments": attachments or [],
                "tool_timeout": tool_timeout,
            },
        )
        while True:
            item = await q.get()
            if item is None:
                break
            yield StreamUpdate.from_dict(item["update"])

    async def edit(
        self,
        chat_id: str,
        message_id: str,
        prompt: str,
        *,
        model: str | None = None,
        effort: str | None = None,
    ) -> AsyncIterator[StreamUpdate]:
        _sid, q = await self._t.open_stream(
            "messages.edit",
            {
                "chat_id": chat_id,
                "message_id": message_id,
                "prompt": prompt,
                "model": model,
                "effort": effort,
            },
        )
        while True:
            item = await q.get()
            if item is None:
                break
            yield StreamUpdate.from_dict(item["update"])

    async def retry(
        self,
        chat_id: str,
        message_id: str,
        *,
        model: str | None = None,
        effort: str | None = None,
    ) -> AsyncIterator[StreamUpdate]:
        _sid, q = await self._t.open_stream(
            "messages.retry",
            {
                "chat_id": chat_id,
                "message_id": message_id,
                "model": model,
                "effort": effort,
            },
        )
        while True:
            item = await q.get()
            if item is None:
                break
            yield StreamUpdate.from_dict(item["update"])

    async def cancel(self, chat_id: str | None = None, *, stream_id: int | None = None) -> bool:
        params: dict[str, Any] = {}
        if stream_id is not None:
            params["stream_id"] = stream_id
        if chat_id is not None:
            params["chat_id"] = chat_id
        res = await self._t.call("messages.cancel", params)
        return bool(res.get("cancelled"))


class ManagedAudioSession:
    def __init__(self, t: DaemonTransport, stream_id: int, q: Any) -> None:
        self._t = t
        self.stream_id = stream_id
        self._q = q

    async def __aenter__(self) -> ManagedAudioSession:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        del exc_type, exc, tb

    async def send(self, pcm: bytes) -> None:
        await self._t.push_audio_pcm(self.stream_id, pcm)

    async def finish(self) -> None:
        await self._t.call("audio.session_finish", {"stream_id": self.stream_id})

    async def cancel(self) -> None:
        await self._t.call("audio.session_cancel", {"stream_id": self.stream_id})

    async def events(self) -> AsyncIterator[AudioStreamEvent]:
        while True:
            item = await self._q.get()
            if item is None:
                break
            ev = item["event"]
            yield AudioStreamEvent(
                kind=ev["kind"],
                text=ev.get("text", ""),
                is_final=bool(ev.get("is_final", False)),
                error=ev.get("error"),
            )


class _AudioClient:
    def __init__(self, t: DaemonTransport) -> None:
        self._t = t

    async def get_limits(self, account_key: str) -> AudioLimits:
        d = await self._t.call("audio.get_limits", {"account_key": account_key})
        return AudioLimits(
            sample_rate_hz=int(d["sample_rate_hz"]),
            channels=int(d["channels"]),
            max_duration_seconds=d.get("max_duration_seconds"),
            max_bytes=d.get("max_bytes"),
            supported_formats=tuple(d.get("supported_formats") or ()),
        )

    async def transcribe(
        self, account_key: str, file_path: str, *, language: str | None = None
    ) -> str:
        res = await self._t.call(
            "audio.transcribe",
            {"account_key": account_key, "file_path": file_path, "language": language},
        )
        return str(res.get("text", ""))

    async def session(
        self,
        account_key: str,
        *,
        sample_rate_hz: int = 16000,
        channels: int = 1,
        language: str | None = None,
    ) -> ManagedAudioSession:
        sid, q = await self._t.open_audio_stream(
            {
                "account_key": account_key,
                "sample_rate_hz": sample_rate_hz,
                "channels": channels,
                "language": language,
            }
        )
        return ManagedAudioSession(self._t, sid, q)


class _ProjectsClient:
    def __init__(self, t: DaemonTransport) -> None:
        self._t = t

    async def list(self, account_key: str, *, sync: bool = False) -> tuple[ProjectRecord, ...]:
        rows = await self._t.call("projects.list", {"account_key": account_key, "sync": sync})
        return tuple(ProjectRecord.from_dict(p) for p in rows)

    async def get(self, project_id: str) -> ProjectRecord:
        return ProjectRecord.from_dict(
            await self._t.call("projects.get", {"project_id": project_id})
        )

    async def create(
        self,
        account_key: str,
        name: str,
        *,
        instructions: str = "",
        memory_share: bool = True,
    ) -> ProjectRecord:
        return ProjectRecord.from_dict(
            await self._t.call(
                "projects.create",
                {
                    "account_key": account_key,
                    "name": name,
                    "instructions": instructions,
                    "memory_share": memory_share,
                },
            )
        )

    async def list_attachments(self, project_id: str) -> tuple[ProjectAttachmentRecord, ...]:
        rows = await self._t.call("projects.list_attachments", {"project_id": project_id})
        return tuple(ProjectAttachmentRecord(**a) for a in rows)

    async def sync_account(self, account_key: str) -> tuple[ProjectRecord, ...]:
        rows = await self._t.call("projects.sync", {"account_key": account_key})
        return tuple(ProjectRecord.from_dict(p) for p in rows)

    async def rename(self, project_id: str, name: str) -> ProjectRecord:
        return ProjectRecord.from_dict(
            await self._t.call("projects.rename", {"project_id": project_id, "name": name})
        )

    async def set_instructions(self, project_id: str, instructions: str) -> ProjectRecord:
        return ProjectRecord.from_dict(
            await self._t.call(
                "projects.set_instructions",
                {"project_id": project_id, "instructions": instructions},
            )
        )

    async def delete(self, project_id: str) -> None:
        await self._t.call("projects.delete", {"project_id": project_id})

    async def add_attachment(
        self, project_id: str, path: str, *, name: str | None = None
    ) -> ProjectAttachmentRecord:
        return ProjectAttachmentRecord(
            **await self._t.call(
                "projects.add_attachment",
                {"project_id": project_id, "path": path, "name": name},
            )
        )

    async def delete_attachment(self, project_id: str, attachment_id: str) -> None:
        await self._t.call(
            "projects.delete_attachment",
            {"project_id": project_id, "attachment_id": attachment_id},
        )


class _DownloadsClient:
    def __init__(self, t: DaemonTransport) -> None:
        self._t = t

    async def list(self, limit: int = 50) -> tuple[DownloadRecord, ...]:
        return tuple(
            DownloadRecord(**d) for d in await self._t.call("downloads.list", {"limit": limit})
        )

    async def read_preview(self, path: str, *, max_chars: int = 16384) -> FilePreview:
        return FilePreview(
            **await self._t.call("downloads.preview", {"path": path, "max_chars": max_chars})
        )

    async def export_chat(
        self, chat_id: str, *, format: str = "markdown", output_name: str | None = None
    ) -> str:
        res = await self._t.call(
            "downloads.export_chat",
            {"chat_id": chat_id, "format": format, "output_name": output_name},
        )
        return str(res["path"])


class _SearchClient:
    def __init__(self, t: DaemonTransport) -> None:
        self._t = t

    async def query(
        self,
        text: str,
        *,
        scope: str = "all",
        account_key: str | None = None,
        limit: int = 50,
    ) -> tuple[SearchResult, ...]:
        rows = await self._t.call(
            "search.query",
            {"query": text, "scope": scope, "account_key": account_key, "limit": limit},
        )
        return tuple(SearchResult(**r) for r in rows)


class _TagsClient:
    def __init__(self, t: DaemonTransport) -> None:
        self._t = t

    async def list(self) -> tuple[TagRecord, ...]:
        return tuple(TagRecord(**x) for x in await self._t.call("tags.list"))

    async def get(self, name: str) -> TagRecord | None:
        d = await self._t.call("tags.get", {"name": name})
        return TagRecord(**d) if isinstance(d, dict) else None

    async def set(self, name: str, value: str) -> TagRecord:
        return TagRecord(**await self._t.call("tags.set", {"name": name, "value": value}))

    async def delete(self, name: str) -> bool:
        return bool((await self._t.call("tags.delete", {"name": name})).get("deleted"))


class _SettingsClient:
    def __init__(self, t: DaemonTransport) -> None:
        self._t = t

    async def get(self) -> AppSettings:
        return AppSettings(**await self._t.call("settings.get"))

    async def update(self, **patch: Any) -> AppSettings:
        return AppSettings(**await self._t.call("settings.update", patch))


class _SchedulesClient:
    def __init__(self, t: DaemonTransport) -> None:
        self._t = t

    async def list(self) -> tuple[ScheduleRecord, ...]:
        return tuple(ScheduleRecord(**s) for s in await self._t.call("schedules.list"))

    async def create(
        self,
        name: str,
        expr: str,
        *,
        kind: str = "once",
        timezone: str | None = None,
        misfire_policy: str | None = None,
        account_key: str | None = None,
        chat_id: str | None = None,
        model: str | None = None,
        effort: str | None = None,
        prompt: str = "",
        notify: bool = True,
    ) -> ScheduleRecord:
        return ScheduleRecord(
            **await self._t.call(
                "schedules.create",
                {
                    "name": name,
                    "kind": kind,
                    "expr": expr,
                    "timezone": timezone,
                    "misfire_policy": misfire_policy,
                    "account_key": account_key,
                    "chat_id": chat_id,
                    "model": model,
                    "effort": effort,
                    "prompt": prompt,
                    "notify": notify,
                },
            )
        )

    async def get(self, schedule_id: str) -> ScheduleRecord:
        return ScheduleRecord(**await self._t.call("schedules.get", {"id": schedule_id}))

    async def update(self, schedule_id: str, **fields: Any) -> ScheduleRecord:
        payload: dict[str, Any] = {"id": schedule_id}
        payload.update(fields)
        return ScheduleRecord(**await self._t.call("schedules.update", payload))

    async def set_enabled(self, schedule_id: str, enabled: bool) -> ScheduleRecord:
        return await self.update(schedule_id, enabled=enabled)

    async def delete(self, schedule_id: str) -> bool:
        return bool((await self._t.call("schedules.delete", {"id": schedule_id})).get("deleted"))


class _UpdaterClient:
    def __init__(self, t: DaemonTransport) -> None:
        self._t = t

    async def check_update(self) -> UpdateInfo:
        return UpdateInfo(**await self._t.call("updater.check"))


class SiopeBackend:
    """Thin client facade speaking to the single local `siopechat-daemon` service."""

    def __init__(self, transport: DaemonTransport) -> None:
        self._t = transport
        self.paths = transport.paths
        self.accounts = _AccountsClient(transport)
        self.models = _ModelsClient(transport)
        self.chats = _ChatsClient(transport)
        self.messages = _MessagesClient(transport)
        self.audio = _AudioClient(transport)
        self.projects = _ProjectsClient(transport)
        self.downloads = _DownloadsClient(transport)
        self.search = _SearchClient(transport)
        self.tags = _TagsClient(transport)
        self.settings = _SettingsClient(transport)
        self.schedules = _SchedulesClient(transport)
        self.updater = _UpdaterClient(transport)

    @property
    def server_hello(self) -> dict[str, Any]:
        return self._t.server_hello

    @classmethod
    def open(
        cls,
        root: str | os.PathLike[str] | None = None,
        *,
        client_name: str = "siopechat-python",
        client_version: str = "2.0.0",
        daemon_bin: str | None = None,
        auto_spawn: bool = True,
        mock: bool = False,
        retry_timeout_seconds: float = 10.0,
        on_state_change: Callable[[str], None] | None = None,
    ) -> _OpenHandle:
        async def _create() -> SiopeBackend:
            paths = AppPaths.resolve(root)
            transport = DaemonTransport(
                paths=paths,
                client_name=client_name,
                client_version=client_version,
                daemon_bin=daemon_bin,
                auto_spawn=auto_spawn,
                mock=mock,
                retry_timeout_seconds=retry_timeout_seconds,
                on_state_change=on_state_change,
            )
            await transport.connect()
            return cls(transport)

        return _OpenHandle(_create())

    async def sync_account(self, account_key: str) -> dict[str, Any]:
        return dict(await self._t.call("sync.account", {"account_key": account_key}))

    async def sync_all(self) -> dict[str, Any]:
        return dict(await self._t.call("sync.all"))

    async def status(self) -> dict[str, Any]:
        return dict(await self._t.call("daemon.status"))

    async def set_autostart(self, enabled: bool) -> dict[str, Any]:
        return dict(await self._t.call("daemon.set_autostart", {"enabled": enabled}))

    async def quotas(self, account_key: str | None = None) -> tuple[QuotaRecord, ...]:
        rows = await self._t.call("quotas.list", {"account_key": account_key})
        return tuple(QuotaRecord(**q) for q in rows)

    async def agent_runs(
        self, account_key: str | None = None, *, limit: int = 50
    ) -> tuple[AgentRunRecord, ...]:
        rows = await self._t.call("agent_runs.list", {"account_key": account_key, "limit": limit})
        return tuple(AgentRunRecord(**r) for r in rows)

    async def subscribe_events(self) -> None:
        await self._t.call("events.subscribe")

    async def next_event(self) -> BroadcastEvent:
        d = await self._t.next_event()
        return BroadcastEvent(
            event_type=d["event_type"],
            account_key=d.get("account_key"),
            chat_id=d.get("chat_id"),
            project_id=d.get("project_id"),
            correlation_id=d.get("correlation_id"),
            data=dict(d.get("data") or {}),
            timestamp=float(d.get("timestamp", 0.0)),
        )

    async def close(self) -> None:
        await self._t.close()
