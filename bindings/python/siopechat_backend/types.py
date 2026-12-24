"""Typed models, errors, and AppPaths mirroring `siopechat-protocol` 1:1."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

PROTOCOL_VERSION = 2


class BackendError(Exception):
    def __init__(
        self,
        message: str,
        *,
        code: str = "backend_error",
        detail_code: str | None = None,
        provider: str | None = None,
        retry_after: float | None = None,
        message_submitted: bool | None = None,
        existing_account_key: str | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.detail_code = detail_code
        self.provider = provider
        self.retry_after = retry_after
        self.message_submitted = message_submitted
        self.existing_account_key = existing_account_key


class NotFoundError(BackendError):
    def __init__(self, message: str, **kw: Any) -> None:
        kw.setdefault("code", "not_found")
        super().__init__(message, **kw)


class ValidationError(BackendError):
    def __init__(self, message: str, **kw: Any) -> None:
        kw.setdefault("code", "validation_error")
        super().__init__(message, **kw)


class UnsupportedFeatureError(BackendError):
    def __init__(self, message: str, **kw: Any) -> None:
        kw.setdefault("code", "unsupported_feature")
        super().__init__(message, **kw)


class AccountAuthError(BackendError):
    def __init__(self, message: str, **kw: Any) -> None:
        kw.setdefault("code", "auth_error")
        super().__init__(message, **kw)


class RateLimitedError(BackendError):
    def __init__(self, message: str, **kw: Any) -> None:
        kw.setdefault("code", "rate_limited")
        super().__init__(message, **kw)


class ProfileError(BackendError):
    def __init__(self, message: str, **kw: Any) -> None:
        kw.setdefault("code", "profile_error")
        super().__init__(message, **kw)


class DuplicateSessionError(BackendError):
    def __init__(
        self, message: str, *, existing_account_key: str, code: str = "duplicate_session", **kw: Any
    ) -> None:
        super().__init__(message, code=code, existing_account_key=existing_account_key, **kw)


class StorageError(BackendError):
    def __init__(self, message: str, **kw: Any) -> None:
        kw.setdefault("code", "storage_error")
        super().__init__(message, **kw)


class AudioError(BackendError):
    def __init__(self, message: str, **kw: Any) -> None:
        kw.setdefault("code", "audio_error")
        super().__init__(message, **kw)


class AudioFormat:
    PCM16 = "pcm16"
    WAV = "wav"
    OPUS = "opus"
    MP3 = "mp3"
    FLAC = "flac"


@dataclass(frozen=True, slots=True)
class WebSearchTool:
    kind: str = "web"


@dataclass(frozen=True, slots=True)
class ImageGenerationTool:
    kind: str = "image"


@dataclass(frozen=True, slots=True)
class DeepResearchTool:
    kind: str = "research"


class EventNames:
    ACCOUNT_ADDED = "account.added"
    ACCOUNT_UPDATED = "account.updated"
    ACCOUNT_REMOVED = "account.removed"
    ACCOUNT_AUTH_CHANGED = "account.auth_changed"
    ACCOUNT_AUTH_REQUIRED = "account.auth_required"
    MODELS_REFRESHED = "models.refreshed"
    PROJECT_UPDATED = "project.updated"
    CHAT_CREATED = "chat.created"
    CHAT_UPDATED = "chat.updated"
    CHAT_DELETED = "chat.deleted"
    CHAT_SYNCED = "chat.synced"
    CHAT_EVICTED = "chat.evicted"
    MESSAGE_SAVED = "message.saved"
    RESEARCH_UPDATED = "research.updated"
    DOWNLOAD_COMPLETED = "download.completed"
    DOWNLOAD_FAILED = "download.failed"
    AUDIO_STARTED = "audio.started"
    AUDIO_COMPLETED = "audio.completed"
    AUDIO_CANCELLED = "audio.cancelled"
    AUDIO_FAILED = "audio.failed"
    SETTINGS_CHANGED = "settings.changed"
    SCHEDULE_UPDATED = "schedule.updated"
    SCHEDULE_FIRED = "schedule.fired"
    QUOTA_UPDATED = "quota.updated"
    AGENT_RUN_UPDATED = "agent_run.updated"
    DAEMON_STATE_CHANGED = "daemon.state_changed"
    UPDATE_AVAILABLE = "update.available"
    DAEMON_STATE = "daemon.state"


def raise_rpc_error(err: dict[str, Any]) -> None:
    code = str(err.get("code") or "backend_error")
    msg = str(err.get("message") or "Backend RPC error")
    common: dict[str, Any] = {
        "code": code,
        "detail_code": err.get("detail_code"),
        "provider": err.get("provider"),
        "retry_after": err.get("retry_after"),
        "message_submitted": err.get("message_submitted"),
    }
    if code == "not_found":
        raise NotFoundError(msg, **common)
    if code == "validation_error":
        raise ValidationError(msg, **common)
    if code == "unsupported_feature":
        raise UnsupportedFeatureError(msg, **common)
    if code == "auth_error":
        raise AccountAuthError(msg, **common)
    if code == "rate_limited":
        raise RateLimitedError(msg, **common)
    if code == "profile_error":
        raise ProfileError(msg, **common)
    if code == "duplicate_session":
        raise DuplicateSessionError(
            msg,
            existing_account_key=str(err.get("existing_account_key") or ""),
            **common,
        )
    if code == "storage_error":
        raise StorageError(msg, **common)
    if code == "audio_error":
        raise AudioError(msg, **common)
    raise BackendError(msg, **common)


@dataclass(frozen=True, slots=True)
class AppPaths:
    home_dir: Path
    config_dir: Path
    data_dir: Path
    socket_path: Path
    lock_path: Path

    @classmethod
    def resolve(cls, root: str | os.PathLike[str] | None = None) -> AppPaths:
        env_root = os.environ.get("SIOPECHAT_HOME")
        portable_flag = os.environ.get("SIOPECHAT_PORTABLE", "").strip().lower() in {
            "1",
            "true",
            "yes",
        }
        portable_root = os.environ.get("SIOPECHAT_PORTABLE_ROOT")
        if root is not None:
            home = Path(root).expanduser().resolve()
        elif portable_flag and portable_root:
            home = (Path(portable_root).expanduser().resolve() / ".siopechat").resolve()
        elif env_root:
            home = Path(env_root).expanduser().resolve()
        else:
            home = (Path.home() / ".siopechat").resolve()
        return cls(
            home_dir=home,
            config_dir=home / "config",
            data_dir=home / "data",
            socket_path=home / "daemon.sock",
            lock_path=home / "daemon.lock",
        )


@dataclass(frozen=True, slots=True)
class RawCookie:
    name: str
    value: str
    domain: str = ""
    path: str = "/"
    expires_unix: int = 0
    secure: bool = True

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "value": self.value,
            "domain": self.domain,
            "path": self.path,
            "expires_unix": self.expires_unix,
            "secure": self.secure,
        }


@dataclass(frozen=True, slots=True)
class AccountInfo:
    key: str
    provider: str
    label: str
    enabled: bool = True
    authenticated: bool = False
    requires_verification: bool = False
    session_state: str = "unknown"
    reason: str | None = None
    capabilities: tuple[str, ...] = ()
    active_chat_id: str | None = None
    default_model: str | None = None
    default_effort: str | None = None
    auth_method: str | None = None
    auth_browser: str | None = None
    auth_profile: str | None = None
    updated_at: float = 0.0

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> AccountInfo:
        return cls(
            key=d["key"],
            provider=d["provider"],
            label=d["label"],
            enabled=bool(d.get("enabled", True)),
            authenticated=bool(d.get("authenticated", False)),
            requires_verification=bool(d.get("requires_verification", False)),
            session_state=str(d.get("session_state", "unknown")),
            reason=d.get("reason"),
            capabilities=tuple(d.get("capabilities") or ()),
            active_chat_id=d.get("active_chat_id"),
            default_model=d.get("default_model"),
            default_effort=d.get("default_effort"),
            auth_method=d.get("auth_method"),
            auth_browser=d.get("auth_browser"),
            auth_profile=d.get("auth_profile"),
            updated_at=float(d.get("updated_at", 0.0)),
        )


@dataclass(frozen=True, slots=True)
class EffortOption:
    id: str
    name: str
    rank: int = 0


@dataclass(frozen=True, slots=True)
class ModelInfo:
    id: str
    title: str
    provider: str
    efforts: tuple[EffortOption, ...] = ()
    default_effort: str | None = None
    rank: int = 0
    work_mode: bool = False
    supports_temporary: bool = True
    supports_project_only: bool = True

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> ModelInfo:
        efforts = tuple(
            EffortOption(id=e["id"], name=e.get("name", e["id"]), rank=int(e.get("rank", 0)))
            for e in (d.get("efforts") or ())
        )
        return cls(
            id=d["id"],
            title=d.get("title", d["id"]),
            provider=d.get("provider", ""),
            efforts=efforts,
            default_effort=d.get("default_effort"),
            rank=int(d.get("rank", 0)),
            work_mode=bool(d.get("work_mode", False)),
            supports_temporary=bool(d.get("supports_temporary", True)),
            supports_project_only=bool(d.get("supports_project_only", True)),
        )


@dataclass(frozen=True, slots=True)
class ProjectRecord:
    id: str
    account_key: str
    remote_id: str | None
    name: str
    instructions: str = ""
    updated_at: float = 0.0
    memory_scope: str | None = None

    @property
    def project_only(self) -> bool:
        return self.memory_scope in {"project_only", "project_v2"}

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> ProjectRecord:
        return cls(
            id=d["id"],
            account_key=d["account_key"],
            remote_id=d.get("remote_id"),
            name=d["name"],
            instructions=d.get("instructions", ""),
            updated_at=float(d.get("updated_at", 0.0)),
            memory_scope=d.get("memory_scope"),
        )


@dataclass(frozen=True, slots=True)
class ProjectAttachmentRecord:
    id: str
    project_id: str
    name: str
    mime_type: str = "application/octet-stream"
    size_bytes: int | None = None
    resource_type: str | None = None


@dataclass(frozen=True, slots=True)
class ChatSummary:
    id: str
    account_key: str
    remote_id: str | None
    title: str
    project_id: str | None = None
    temporary: bool = False
    updated_at: float = 0.0
    synced_at: float = 0.0

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> ChatSummary:
        return cls(
            id=d["id"],
            account_key=d["account_key"],
            remote_id=d.get("remote_id"),
            title=d.get("title", "New Chat"),
            project_id=d.get("project_id"),
            temporary=bool(d.get("temporary", False)),
            updated_at=float(d.get("updated_at", 0.0)),
            synced_at=float(d.get("synced_at", 0.0)),
        )


@dataclass(frozen=True, slots=True)
class PartRecord:
    id: str
    kind: str
    text: str
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class SourceRecord:
    id: str
    url: str
    title: str = ""
    snippet: str = ""
    kind: str = "web"
    cited: bool = False


@dataclass(frozen=True, slots=True)
class ArtifactRecord:
    id: str
    kind: str
    name: str
    mime_type: str = "application/octet-stream"
    size_bytes: int | None = None
    download_url: str | None = None
    local_path: str | None = None
    has_inline_content: bool = False
    title: str | None = None
    width: int | None = None
    height: int | None = None


@dataclass(frozen=True, slots=True)
class ResearchRecord:
    status: str
    session_id: str | None = None
    plan_id: str | None = None
    plan_title: str | None = None
    plan_steps: tuple[str, ...] = ()
    countdown_seconds: int | None = None
    conversation_id: str | None = None
    message_id: str | None = None


@dataclass(frozen=True, slots=True)
class UserAttachmentRecord:
    id: str
    name: str
    local_path: str | None = None
    mime_type: str = "application/octet-stream"
    size_bytes: int | None = None


@dataclass(frozen=True, slots=True)
class MessageMetrics:
    duration_seconds: float = 0.0
    thinking_seconds: float | None = None
    token_count: int = 0
    tokens_per_second: float = 0.0
    is_token_estimated: bool = True
    spark: tuple[float, ...] = ()


@dataclass(frozen=True, slots=True)
class MessageRecord:
    id: str
    chat_id: str
    ordinal: int
    role: str
    text: str
    parts: tuple[PartRecord, ...] = ()
    sources: tuple[SourceRecord, ...] = ()
    artifacts: tuple[ArtifactRecord, ...] = ()
    attachments: tuple[UserAttachmentRecord, ...] = ()
    research: ResearchRecord | None = None
    metrics: MessageMetrics | None = None
    model: str | None = None
    effort: str | None = None
    actions: tuple[str, ...] = ()
    created_at: float = 0.0

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> MessageRecord:
        parts = tuple(
            PartRecord(
                id=p["id"],
                kind=p["kind"],
                text=p.get("text", ""),
                metadata=dict(p.get("metadata") or {}),
            )
            for p in (d.get("parts") or ())
        )
        sources = tuple(SourceRecord(**s) for s in (d.get("sources") or ()))
        artifacts = tuple(ArtifactRecord(**a) for a in (d.get("artifacts") or ()))
        atts = tuple(UserAttachmentRecord(**u) for u in (d.get("attachments") or ()))
        m_raw = d.get("metrics")
        metrics = (
            MessageMetrics(
                duration_seconds=float(m_raw.get("duration_seconds", 0.0)),
                thinking_seconds=m_raw.get("thinking_seconds"),
                token_count=int(m_raw.get("token_count", 0)),
                tokens_per_second=float(m_raw.get("tokens_per_second", 0.0)),
                is_token_estimated=bool(m_raw.get("is_token_estimated", True)),
                spark=tuple(float(x) for x in (m_raw.get("spark") or ())),
            )
            if isinstance(m_raw, dict)
            else None
        )
        return cls(
            id=d["id"],
            chat_id=d["chat_id"],
            ordinal=int(d.get("ordinal", 0)),
            role=d.get("role", "assistant"),
            text=d.get("text", ""),
            parts=parts,
            sources=sources,
            artifacts=artifacts,
            attachments=atts,
            research=ResearchRecord(**d["research"])
            if isinstance(d.get("research"), dict)
            else None,
            metrics=metrics,
            model=d.get("model"),
            effort=d.get("effort"),
            actions=tuple(d.get("actions") or ()),
            created_at=float(d.get("created_at", 0.0)),
        )


@dataclass(frozen=True, slots=True)
class ChatPage:
    items: tuple[ChatSummary, ...]
    offset: int
    limit: int
    has_more: bool
    from_cache: bool = True


@dataclass(frozen=True, slots=True)
class ChatWindow:
    chat: ChatSummary
    messages: tuple[MessageRecord, ...]
    has_older: bool
    oldest_ordinal: int | None = None
    newest_ordinal: int | None = None
    from_cache: bool = True


@dataclass(frozen=True, slots=True)
class BrowserProfileInfo:
    family: str
    cookie_backend: str
    cookies_path: str | None = None
    browser: str = ""
    profile_id: str = "default"
    profile_name: str = ""
    is_default: bool = False


@dataclass(frozen=True, slots=True)
class DownloadRecord:
    id: str
    account_key: str
    chat_id: str
    title: str
    name: str
    path: str
    mime_type: str = "application/octet-stream"
    size_bytes: int = 0
    state: str = "completed"
    error: str | None = None
    created_at: float = 0.0


@dataclass(frozen=True, slots=True)
class FilePreview:
    name: str
    path: str | None
    mime_type: str
    language: str | None
    text: str
    truncated: bool
    is_binary: bool
    size_bytes: int


@dataclass(frozen=True, slots=True)
class TagRecord:
    name: str
    value: str
    updated_at: float = 0.0


@dataclass(frozen=True, slots=True)
class SearchResult:
    kind: str
    id: str
    title: str
    snippet: str = ""
    chat_id: str | None = None
    message_id: str | None = None
    ordinal: int | None = None
    url: str | None = None
    local_path: str | None = None


@dataclass(frozen=True, slots=True)
class StreamUpdate:
    kind: str
    chat_id: str
    message_id: str | None = None
    part_id: str | None = None
    delta: str = ""
    text: str = ""
    source: SourceRecord | None = None
    artifact: ArtifactRecord | None = None
    research: ResearchRecord | None = None
    progress_message: str | None = None
    message: MessageRecord | None = None
    duration_seconds: float | None = None
    thinking_seconds: float | None = None
    token_count: int | None = None
    tokens_per_second: float | None = None
    is_token_estimated: bool = True
    error: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> StreamUpdate:
        return cls(
            kind=d["kind"],
            chat_id=d["chat_id"],
            message_id=d.get("message_id"),
            part_id=d.get("part_id"),
            delta=d.get("delta", ""),
            text=d.get("text", ""),
            source=SourceRecord(**d["source"]) if isinstance(d.get("source"), dict) else None,
            artifact=ArtifactRecord(**d["artifact"])
            if isinstance(d.get("artifact"), dict)
            else None,
            research=ResearchRecord(**d["research"])
            if isinstance(d.get("research"), dict)
            else None,
            progress_message=d.get("progress_message"),
            message=MessageRecord.from_dict(d["message"])
            if isinstance(d.get("message"), dict)
            else None,
            duration_seconds=d.get("duration_seconds"),
            thinking_seconds=d.get("thinking_seconds"),
            token_count=d.get("token_count"),
            tokens_per_second=d.get("tokens_per_second"),
            is_token_estimated=bool(d.get("is_token_estimated", True)),
            error=d.get("error"),
            metadata=dict(d.get("metadata") or {}),
        )


@dataclass(frozen=True, slots=True)
class AppSettings:
    language: str = "en"
    default_account_key: str | None = None
    auto_sync_chats: bool = True
    max_open_chats: int = 4
    history_window_size: int = 40
    model_cache_ttl_seconds: float = 300.0
    check_updates_on_start: bool = True
    tool_timeout_seconds: float = 180.0
    daemon_start_on_boot: bool = False
    daemon_idle_grace_seconds: int = 5
    default_misfire_policy: str = "skip"
    extra: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class UpdateInfo:
    package_name: str
    current_version: str
    update_available: bool
    install_method: str
    latest_version: str | None = None
    upgrade_command: str | None = None
    release_url: str | None = None
    error: str | None = None


@dataclass(frozen=True, slots=True)
class ScheduleRecord:
    id: str
    name: str
    kind: str
    expr: str
    timezone: str
    next_run_at_utc: float
    misfire_policy: str
    enabled: bool = True
    account_key: str | None = None
    chat_id: str | None = None
    model: str | None = None
    effort: str | None = None
    prompt: str = ""
    notify: bool = True
    last_run_at: float | None = None
    last_status: str | None = None
    updated_at: float = 0.0


@dataclass(frozen=True, slots=True)
class AudioLimits:
    sample_rate_hz: int
    channels: int
    max_duration_seconds: float | None = None
    max_bytes: int | None = None
    supported_formats: tuple[str, ...] = ()
    supports_live_stream: bool = False
    supports_language_hint: bool = False
    supported_sample_rates: tuple[int, ...] | None = None
    supported_channels: tuple[int, ...] | None = None
    supported_languages: tuple[str, ...] | None = None
    max_buffer_bytes: int | None = None
    max_utterance_seconds: float | None = None
    session_ttl_ms: int | None = None
    silence_timeout_seconds: float | None = None
    max_concurrent_sessions: int | None = None
    supports_auto_language: bool = False
    supports_partial_transcript: bool = False
    supports_final_transcript: bool = False
    supports_conversation_context: bool = False
    supports_audio_context_prompt: bool = False
    requires_resampling: bool = False
    limit_kinds: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class AudioInfo:
    format: str
    size_bytes: int
    sample_rate_hz: int | None = None
    channels: int | None = None
    sample_width: int | None = None
    duration_seconds: float | None = None


@dataclass(frozen=True, slots=True)
class TranscriptionResult:
    text: str
    provider: str
    language: str | None = None
    duration_seconds: float | None = None


@dataclass(frozen=True, slots=True)
class BrowserAuthError:
    provider: str
    code: str
    message: str
    browser: str | None = None
    profile: str | None = None


@dataclass(frozen=True, slots=True)
class BrowserAuthReport:
    added: tuple[AccountInfo, ...] = ()
    updated: tuple[AccountInfo, ...] = ()
    errors: tuple[BrowserAuthError, ...] = ()

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> BrowserAuthReport:
        return cls(
            added=tuple(AccountInfo.from_dict(a) for a in (d.get("added") or ())),
            updated=tuple(AccountInfo.from_dict(a) for a in (d.get("updated") or ())),
            errors=tuple(BrowserAuthError(**e) for e in (d.get("errors") or ())),
        )


@dataclass(frozen=True, slots=True)
class VerifyAccountResult:
    account: AccountInfo
    refreshed: bool = False
    method: str | None = None

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> VerifyAccountResult:
        return cls(
            account=AccountInfo.from_dict(d["account"]),
            refreshed=bool(d.get("refreshed", False)),
            method=d.get("method"),
        )


@dataclass(frozen=True, slots=True)
class SyncAccountResult:
    chats_changed: bool = False
    projects_synced: int = 0
    models_synced: int = 0
    errors: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class AudioStreamEvent:
    kind: str
    text: str = ""
    is_final: bool = False
    error: str | None = None
    revision: int | None = None
    audio_start_ms: int | None = None
    audio_duration_ms: int | None = None
    session_expires_at_ms: int | None = None


@dataclass(frozen=True, slots=True)
class BroadcastEvent:
    event_type: str
    account_key: str | None = None
    chat_id: str | None = None
    project_id: str | None = None
    correlation_id: str | None = None
    data: dict[str, Any] = field(default_factory=dict)
    timestamp: float = 0.0
