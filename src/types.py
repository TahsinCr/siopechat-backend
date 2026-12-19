"""Typed public data models, stream events, and exceptions for siopechat-backend."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any, Literal

from webaiprovider import (
    AudioFormat,
    AudioInfo,
    AudioLimits,
    AudioSource,
    TranscriptionEvent,
    TranscriptionResult,
)

RoleLiteral = Literal["user", "assistant", "system", "tool"]
PartKind = Literal["thinking", "text", "tool"]
DownloadState = Literal["pending", "downloading", "completed", "failed"]
ExportFormat = Literal["markdown", "json"]
UpdateMethod = Literal[
    "aur",
    "homebrew",
    "uv_tool",
    "pipx",
    "pip",
    "winget",
    "msi",
    "portable",
    "git",
    "unknown",
]
StreamEventKind = Literal[
    "started",
    "thinking_begin",
    "thinking_delta",
    "thinking_replace",
    "thinking_end",
    "text_begin",
    "text_delta",
    "text_replace",
    "text_end",
    "tool",
    "source",
    "artifact",
    "research_plan",
    "research_progress",
    "rate_limited",
    "account_paused",
    "verification_begin",
    "generation_end",
    "completed",
    "error",
]


class BackendError(Exception):
    """Base exception for all siopechat-backend errors."""

    def __init__(self, message: str, *, code: str = "backend_error") -> None:
        Exception.__init__(self, message)
        self.code = code


class NotFoundError(BackendError):
    """Raised when an account, chat, message, project, or artifact cannot be found."""

    def __init__(self, message: str, *, code: str = "not_found") -> None:
        BackendError.__init__(self, message, code=code)


class ValidationError(BackendError):
    """Raised when caller arguments, paths, or limits fail validation."""

    def __init__(self, message: str, *, code: str = "validation_error") -> None:
        BackendError.__init__(self, message, code=code)


class UnsupportedFeatureError(BackendError):
    """Raised when the underlying provider account does not support a requested capability."""

    def __init__(self, message: str, *, code: str = "unsupported_feature") -> None:
        BackendError.__init__(self, message, code=code)


class AccountAuthError(BackendError):
    """Raised when provider authentication is missing, expired, or requires verification."""

    def __init__(self, message: str, *, code: str = "auth_error") -> None:
        BackendError.__init__(self, message, code=code)


class DuplicateSessionError(BackendError):
    """Raised when importing credentials that match an existing account of the same provider."""

    def __init__(
        self,
        message: str,
        *,
        existing_account_key: str,
        code: str = "duplicate_session",
    ) -> None:
        BackendError.__init__(self, message, code=code)
        self.existing_account_key = existing_account_key


class StorageError(BackendError):
    """Raised on SQLite, filesystem, or path-security failures."""

    def __init__(self, message: str, *, code: str = "storage_error") -> None:
        BackendError.__init__(self, message, code=code)


class AudioError(BackendError):
    """Raised when audio transcription or streaming dictation fails."""

    def __init__(
        self,
        message: str,
        *,
        code: str = "audio_error",
        provider: str | None = None,
        retry_after: float | None = None,
    ) -> None:
        BackendError.__init__(self, message, code=code)
        self.provider = provider
        self.retry_after = retry_after


@dataclass(frozen=True, slots=True)
class AccountInfo:
    """Public metadata for a configured provider account."""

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


@dataclass(frozen=True, slots=True)
class EffortOption:
    """Selectable reasoning effort level for a model."""

    id: str
    name: str
    rank: int = 0


@dataclass(frozen=True, slots=True)
class ModelInfo:
    """Normalized model catalog entry."""

    id: str
    title: str
    provider: str
    efforts: tuple[EffortOption, ...] = ()
    default_effort: str | None = None
    rank: int = 0
    work_mode: bool = False
    supports_temporary: bool = True
    supports_project_only: bool = True


@dataclass(frozen=True, slots=True)
class ProjectRecord:
    """Normalized project/workspace metadata."""

    id: str
    account_key: str
    remote_id: str | None
    name: str
    instructions: str = ""
    updated_at: float = 0.0
    memory_scope: str | None = None

    @property
    def project_only(self) -> bool:
        """True when the project disables global memory sharing."""
        return self.memory_scope in {"project_only", "project_v2"}


@dataclass(frozen=True, slots=True)
class ProjectAttachmentRecord:
    """Normalized project attachment metadata."""

    id: str
    project_id: str
    name: str
    mime_type: str = "application/octet-stream"
    size_bytes: int | None = None
    resource_type: str | None = None


@dataclass(frozen=True, slots=True)
class ChatSummary:
    """Lightweight chat index entry suitable for L1/L2 listings."""

    id: str
    account_key: str
    remote_id: str | None
    title: str
    project_id: str | None = None
    temporary: bool = False
    updated_at: float = 0.0
    synced_at: float = 0.0


@dataclass(frozen=True, slots=True)
class PartRecord:
    """Ordered thinking, text, or tool block within a message."""

    id: str
    kind: PartKind
    text: str
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class SourceRecord:
    """Grounding/citation source associated with a response."""

    id: str
    url: str
    title: str = ""
    snippet: str = ""
    kind: str = "web"
    cited: bool = False


@dataclass(frozen=True, slots=True)
class ArtifactRecord:
    """File/image/code artifact metadata; large inline payloads live on disk."""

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
    """Deep Research lifecycle snapshot attached to a message."""

    status: str
    session_id: str | None = None
    plan_id: str | None = None
    plan_title: str | None = None
    plan_steps: tuple[str, ...] = ()
    countdown_seconds: int | None = None
    conversation_id: str | None = None
    message_id: str | None = None


@dataclass(frozen=True, slots=True)
class BrowserProfileInfo:
    """Detected local browser profile metadata for multi-account cookie imports."""

    family: str
    cookie_backend: str
    cookies_path: str | None = None
    browser: str = ""
    profile_id: str = "default"
    profile_name: str = ""
    is_default: bool = False


@dataclass(frozen=True, slots=True)
class UserAttachmentRecord:
    """Metadata for a user-uploaded file attached to a prompt turn."""

    id: str
    name: str
    local_path: str | None = None
    mime_type: str = "application/octet-stream"
    size_bytes: int | None = None


@dataclass(frozen=True, slots=True)
class MessageMetrics:
    """Timing and token throughput metrics (estimated for WebAI, exact for API)."""

    duration_seconds: float = 0.0
    thinking_seconds: float | None = None
    token_count: int = 0
    tokens_per_second: float = 0.0
    is_token_estimated: bool = True
    spark: tuple[float, ...] = ()


@dataclass(frozen=True, slots=True)
class TagRecord:
    """User-defined reusable @tag key-value macro."""

    name: str
    value: str
    updated_at: float = 0.0


SearchScope = Literal["all", "chats", "messages", "projects", "artifacts", "sources"]
SearchResultKind = Literal["chat", "message", "project", "artifact", "source"]


@dataclass(frozen=True, slots=True)
class SearchResult:
    """Unified SQLite search hit across chats, messages, artifacts, and sources."""

    kind: SearchResultKind
    id: str
    title: str
    snippet: str = ""
    chat_id: str | None = None
    message_id: str | None = None
    ordinal: int | None = None
    url: str | None = None
    local_path: str | None = None


@dataclass(frozen=True, slots=True)
class MessageRecord:
    """Normalized message stored per ordinal inside a chat."""

    id: str
    chat_id: str
    ordinal: int
    role: RoleLiteral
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


@dataclass(frozen=True, slots=True)
class ChatPage:
    """Paginated chat list slice plus cursor metadata."""

    items: tuple[ChatSummary, ...]
    offset: int
    limit: int
    has_more: bool
    from_cache: bool = True


@dataclass(frozen=True, slots=True)
class ChatWindow:
    """Windowed message slice for an open chat without retaining the entire history."""

    chat: ChatSummary
    messages: tuple[MessageRecord, ...]
    has_older: bool
    oldest_ordinal: int | None = None
    newest_ordinal: int | None = None
    from_cache: bool = True


@dataclass(frozen=True, slots=True)
class DownloadRecord:
    """Persisted artifact download history record."""

    id: str
    account_key: str
    chat_id: str
    title: str
    name: str
    path: str
    mime_type: str = "application/octet-stream"
    size_bytes: int = 0
    state: DownloadState = "completed"
    error: str | None = None
    created_at: float = 0.0


@dataclass(frozen=True, slots=True)
class FilePreview:
    """Safe bounded text/code/markdown preview for terminal rendering."""

    name: str
    path: str | None
    mime_type: str
    language: str | None
    text: str
    truncated: bool
    is_binary: bool
    size_bytes: int


@dataclass(frozen=True, slots=True)
class StreamUpdate:
    """Typed streaming event yielded while sending, editing, or retrying a message."""

    kind: StreamEventKind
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


@dataclass(frozen=True, slots=True)
class AppSettings:
    """Persisted client-agnostic backend configuration."""

    language: str = "en"
    default_account_key: str | None = None
    auto_sync_chats: bool = True
    max_open_chats: int = 4
    history_window_size: int = 40
    model_cache_ttl_seconds: float = 300.0
    check_updates_on_start: bool = True
    tool_timeout_seconds: float = 180.0
    extra: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class UpdateInfo:
    """Result of an installation-aware update check."""

    package_name: str
    current_version: str
    latest_version: str | None
    update_available: bool
    install_method: UpdateMethod
    upgrade_command: str | None = None
    release_url: str | None = None
    error: str | None = None


def coerce_tuple(items: Sequence[Any] | None) -> tuple[Any, ...]:
    """Convert an optional sequence into an immutable tuple."""
    if not items:
        return ()
    return tuple(items)


__all__ = [
    "AccountAuthError",
    "AccountInfo",
    "AppSettings",
    "ArtifactRecord",
    "AudioError",
    "AudioFormat",
    "AudioInfo",
    "AudioLimits",
    "AudioSource",
    "BackendError",
    "BrowserProfileInfo",
    "ChatPage",
    "ChatSummary",
    "ChatWindow",
    "DownloadRecord",
    "DuplicateSessionError",
    "EffortOption",
    "ExportFormat",
    "FilePreview",
    "MessageMetrics",
    "MessageRecord",
    "ModelInfo",
    "NotFoundError",
    "PartRecord",
    "ProjectAttachmentRecord",
    "ProjectRecord",
    "ResearchRecord",
    "RoleLiteral",
    "SearchResult",
    "SourceRecord",
    "StorageError",
    "StreamEventKind",
    "StreamUpdate",
    "TagRecord",
    "TranscriptionEvent",
    "TranscriptionResult",
    "UnsupportedFeatureError",
    "UpdateInfo",
    "UpdateMethod",
    "UserAttachmentRecord",
    "ValidationError",
    "coerce_tuple",
]
