"""Secret-free domain event definitions and flowevent AsyncEventBus wrapper."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from typing import Any

from flowevent import AsyncEventBus, AsyncSubscription, AsyncSubscriptionScope, EventEnvelope


class EventNames:
    """Canonical event type strings emitted by SiopeBackend services."""

    SETTINGS_CHANGED = "settings.changed"
    ACCOUNT_ADDED = "account.added"
    ACCOUNT_UPDATED = "account.updated"
    ACCOUNT_REMOVED = "account.removed"
    ACCOUNT_AUTH_CHANGED = "account.auth_changed"
    MODELS_REFRESHED = "models.refreshed"
    CHAT_CREATED = "chat.created"
    CHAT_UPDATED = "chat.updated"
    CHAT_DELETED = "chat.deleted"
    CHAT_SYNCED = "chat.synced"
    CHAT_EVICTED = "chat.evicted"
    MESSAGE_SAVED = "message.saved"
    RESEARCH_UPDATED = "research.updated"
    PROJECT_UPDATED = "project.updated"
    DOWNLOAD_COMPLETED = "download.completed"
    DOWNLOAD_FAILED = "download.failed"
    AUDIO_STARTED = "audio.started"
    AUDIO_COMPLETED = "audio.completed"
    AUDIO_CANCELLED = "audio.cancelled"
    AUDIO_FAILED = "audio.failed"


_FORBIDDEN_FIELDS = frozenset(
    {
        "cookie",
        "cookies",
        "credential",
        "credentials",
        "token",
        "secret",
        "password",
        "authorization",
        "raw_body",
        "message_text",
        "prompt",
        "transcript",
        "audio_bytes",
        "audio_data",
        "pcm",
    }
)


def sanitize_event_payload(payload: Mapping[str, Any] | None) -> dict[str, Any]:
    """Strip any accidental sensitive keys before dispatching events onto the bus."""
    if not payload:
        return {}
    clean: dict[str, Any] = {}
    for key, value in payload.items():
        lowered = key.lower()
        if any(forbidden in lowered for forbidden in _FORBIDDEN_FIELDS):
            continue
        clean[key] = value
    return clean


@dataclass(frozen=True, slots=True)
class BackendEvent:
    """Typed envelope payload emitted through flowevent.AsyncEventBus."""

    event_type: str
    account_key: str | None = None
    chat_id: str | None = None
    project_id: str | None = None
    data: dict[str, Any] = field(default_factory=dict)


class BackendEventDispatcher:
    """Thin wrapper over flowevent.AsyncEventBus enforcing sanitized metadata-only events."""

    def __init__(self) -> None:
        self._bus = AsyncEventBus()

    @property
    def bus(self) -> AsyncEventBus:
        """Expose the underlying flowevent.AsyncEventBus instance."""
        return self._bus

    def scope(self) -> AsyncSubscriptionScope:
        """Create a managed AsyncSubscriptionScope for subscribers."""
        return AsyncSubscriptionScope()

    async def subscribe(
        self,
        callback: Callable[[EventEnvelope[BackendEvent]], Awaitable[None]],
        *,
        event_type: str | None = None,
        account_key: str | None = None,
        once: bool = False,
        replay: int = 0,
    ) -> AsyncSubscription:
        """Subscribe to BackendEvent envelopes filtered by optional event_type/account_key."""

        def _predicate(envelope: EventEnvelope[BackendEvent]) -> bool:
            payload = envelope.event
            if event_type is not None and payload.event_type != event_type:
                return False
            if account_key is not None and payload.account_key != account_key:
                return False
            return True

        return await self._bus.subscribe(
            callback,
            predicate=_predicate if (event_type is not None or account_key is not None) else None,
            once=once,
            replay=replay,
        )

    async def emit(
        self,
        event_type: str,
        *,
        account_key: str | None = None,
        chat_id: str | None = None,
        project_id: str | None = None,
        correlation_id: str | None = None,
        data: Mapping[str, Any] | None = None,
    ) -> None:
        """Publish a sanitized BackendEvent wrapped in EventEnvelope."""
        event = BackendEvent(
            event_type=event_type,
            account_key=account_key,
            chat_id=chat_id,
            project_id=project_id,
            data=sanitize_event_payload(data),
        )
        envelope = EventEnvelope(
            event=event, source="siopechat_backend", correlation_id=correlation_id
        )
        await self._bus.publish(envelope)

    async def close(self) -> None:
        """Close the underlying flowevent bus."""
        await self._bus.close()
