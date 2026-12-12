"""Audio transcription service (`SiopeBackend.audio`) without hardware/mic coupling."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterable, AsyncIterator, Iterable
from typing import Any

from webaiprovider import (
    AccountPaused,
    AsyncTranscriptionSession,
    AudioFormat,
    AudioInfo,
    AudioLimits,
    AudioSource,
    AudioValidationError,
    Capability,
    FeatureUnavailable,
    RateLimited,
    TranscriptionError,
    TranscriptionEvent,
    TranscriptionResult,
)

from ..events import BackendEventDispatcher, EventNames
from ..types import (
    AccountAuthError,
    AudioError,
    BackendError,
    UnsupportedFeatureError,
    ValidationError,
)
from .accounts import AccountsService
from .chats import ChatsService


def _format_label(fmt: AudioFormat | str | None) -> str:
    if isinstance(fmt, AudioFormat):
        return fmt.value
    if fmt is not None:
        return str(fmt)
    return "auto"


def _map_audio_error(exc: Exception, *, provider: str | None = None) -> BackendError:
    """Translate provider/webaiprovider audio exceptions into BackendError subclasses."""
    if isinstance(exc, BackendError):
        return exc
    if isinstance(exc, AudioValidationError):
        return ValidationError(str(exc), code="audio_validation_error")
    if isinstance(exc, FeatureUnavailable):
        return UnsupportedFeatureError(str(exc), code="audio_unsupported")
    if isinstance(exc, AccountPaused):
        return AccountAuthError(str(exc), code="account_paused")
    if isinstance(exc, RateLimited):
        return AudioError(
            str(exc),
            code="rate_limited",
            provider=provider,
            retry_after=getattr(exc, "retry_after", None),
        )
    if isinstance(exc, TranscriptionError):
        return AudioError(
            str(exc),
            code="transcription_error",
            provider=getattr(exc, "provider", None) or provider,
        )
    return AudioError(str(exc), code="audio_error", provider=provider)


class ManagedAudioSession:
    """Lifecycle-managed interactive audio transcription session backed by WebAI Provider."""

    def __init__(
        self,
        service: AudioService,
        account_key: str,
        *,
        language: str | None = None,
        format: AudioFormat | str = AudioFormat.PCM16,
        sample_rate: int | None = None,
        channels: int = 1,
        timeout: float | None = None,
        chat_id: str | None = None,
        replace_active: bool = False,
        options: dict[str, Any] | None = None,
    ) -> None:
        self._service = service
        self._account_key = account_key
        self._language = language
        self._format = format
        self._sample_rate = sample_rate
        self._channels = channels
        self._timeout = timeout
        self._chat_id = chat_id
        self._replace_active = replace_active
        self._options = dict(options or {})

        self._raw: AsyncTranscriptionSession | None = None
        self._provider_name: str | None = None
        self._entered = False
        self._finished = False
        self._cancelled = False
        self._closed = False

    @property
    def account_key(self) -> str:
        """Return the account key bound to this audio session."""
        return self._account_key

    @property
    def chat_id(self) -> str | None:
        """Return the optional backend chat ID used for conversation context."""
        return self._chat_id

    @property
    def is_active(self) -> bool:
        """Return whether chunks can still be sent to this session."""
        return (
            self._entered
            and self._raw is not None
            and not self._finished
            and not self._cancelled
            and not self._closed
        )

    def _ensure_active(self) -> AsyncTranscriptionSession:
        if not self.is_active or self._raw is None:
            raise ValidationError("Audio session is not active", code="audio_session_inactive")
        return self._raw

    async def __aenter__(self) -> ManagedAudioSession:
        if self._entered:
            raise ValidationError(
                "ManagedAudioSession cannot be entered twice", code="audio_session_reused"
            )
        if self._replace_active:
            await self._service.cancel_active(self._account_key)

        provider, provider_name = await self._service._require_audio_provider(self._account_key)
        self._provider_name = provider_name
        limits = provider.audio.limits
        resolved_options = await self._service._resolve_chat_options(
            self._account_key,
            limits,
            self._chat_id,
            self._options,
        )

        try:
            raw = provider.audio.session(
                language=self._language,
                format=self._format,
                sample_rate=self._sample_rate,
                channels=self._channels,
                timeout=self._timeout,
                **resolved_options,
            )
            await raw.__aenter__()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            mapped = _map_audio_error(exc, provider=provider_name)
            await self._service._emit_failed(
                self._account_key,
                chat_id=self._chat_id,
                mode="session",
                error=mapped,
            )
            raise mapped from exc

        self._raw = raw
        self._entered = True
        self._service._register_session(self._account_key, self)
        await self._service._events.emit(
            EventNames.AUDIO_STARTED,
            account_key=self._account_key,
            chat_id=self._chat_id,
            data={
                "mode": "session",
                "format": _format_label(self._format),
                "has_chat_context": bool(resolved_options.get("conversation_id")),
            },
        )
        return self

    async def send(self, chunk: bytes) -> None:
        """Push one raw audio chunk into the open dictation session."""
        raw = self._ensure_active()
        try:
            await raw.send(chunk)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            mapped = _map_audio_error(exc, provider=self._provider_name)
            await self._service._emit_failed(
                self._account_key,
                chat_id=self._chat_id,
                mode="session",
                error=mapped,
            )
            raise mapped from exc

    async def finish(self) -> TranscriptionResult:
        """Flush buffered audio, finalize recognition, and return the TranscriptionResult."""
        raw = self._ensure_active()
        try:
            result = await raw.finish()
        except asyncio.CancelledError:
            self._cancelled = True
            self._service._unregister_session(self._account_key, self)
            await self._service._emit_cancelled(
                self._account_key, chat_id=self._chat_id, mode="session"
            )
            raise
        except Exception as exc:
            self._finished = True
            self._service._unregister_session(self._account_key, self)
            mapped = _map_audio_error(exc, provider=self._provider_name)
            await self._service._emit_failed(
                self._account_key,
                chat_id=self._chat_id,
                mode="session",
                error=mapped,
            )
            raise mapped from exc

        self._finished = True
        self._service._unregister_session(self._account_key, self)
        await self._service._emit_completed(
            self._account_key,
            chat_id=self._chat_id,
            mode="session",
            duration_seconds=result.duration_seconds,
            language=result.language,
            char_count=len(result.text),
        )
        return result

    async def cancel(self) -> None:
        """Cancel the active dictation session idempotently."""
        if self._cancelled or self._finished:
            return
        self._cancelled = True
        self._service._unregister_session(self._account_key, self)
        raw = self._raw
        if raw is not None:
            try:
                await raw.cancel()
            except Exception:
                pass
        await self._service._emit_cancelled(
            self._account_key,
            chat_id=self._chat_id,
            mode="session",
        )

    async def events(self) -> AsyncIterator[TranscriptionEvent]:
        """Yield incremental and final TranscriptionEvent updates while active."""
        if self._raw is None or self._closed:
            raise ValidationError("Audio session is not open", code="audio_session_inactive")
        try:
            async for event in self._raw.events():
                yield event
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            mapped = _map_audio_error(exc, provider=self._provider_name)
            await self._service._emit_failed(
                self._account_key,
                chat_id=self._chat_id,
                mode="session",
                error=mapped,
            )
            raise mapped from exc

    def __aiter__(self) -> AsyncIterator[TranscriptionEvent]:
        return self.events()

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        try:
            if not self._finished and not self._cancelled:
                await self.cancel()
        finally:
            self._service._unregister_session(self._account_key, self)
            self._closed = True
            raw = self._raw
            self._raw = None
            if raw is not None:
                try:
                    await raw.__aexit__(exc_type, exc, tb)
                except Exception:
                    pass


class AudioService:
    """Stateless speech-to-text facade delegating to per-account WebAI Providers.

    Microphone capture remains outside `siopechat-backend` so the package stays
    OS-independent and pure-asyncio; clients pass audio files, buffers, or PCM16
    streams captured by their own UI/adapter layer.
    """

    def __init__(
        self,
        accounts: AccountsService,
        chats: ChatsService,
        events: BackendEventDispatcher,
    ) -> None:
        self._accounts = accounts
        self._chats = chats
        self._events = events
        self._active_sessions: dict[str, set[ManagedAudioSession]] = {}

    def _register_session(self, account_key: str, session: ManagedAudioSession) -> None:
        self._active_sessions.setdefault(account_key, set()).add(session)

    def _unregister_session(self, account_key: str, session: ManagedAudioSession) -> None:
        bucket = self._active_sessions.get(account_key)
        if not bucket:
            return
        bucket.discard(session)
        if not bucket:
            self._active_sessions.pop(account_key, None)

    async def _require_audio_provider(self, account_key: str) -> tuple[Any, str]:
        info = await self._accounts.get(account_key)
        if Capability.TRANSCRIBE.value not in info.capabilities:
            raise UnsupportedFeatureError(
                f"Account '{account_key}' ({info.provider}) does not support audio transcription",
                code="audio_unsupported",
            )
        provider = await self._accounts.provider_for(account_key)
        if getattr(provider, "audio", None) is None:
            raise UnsupportedFeatureError(
                f"Provider '{info.provider}' does not expose an audio collection",
                code="audio_unsupported",
            )
        return provider, info.provider

    async def _resolve_chat_options(
        self,
        account_key: str,
        limits: AudioLimits,
        chat_id: str | None,
        options: dict[str, Any],
    ) -> dict[str, Any]:
        resolved = dict(options)
        if chat_id is None:
            return resolved
        summary = await self._chats.get_summary(chat_id)
        if summary.account_key != account_key:
            raise ValidationError(
                f"Chat '{chat_id}' does not belong to account '{account_key}'",
                code="chat_account_mismatch",
            )
        if (
            limits.supports_conversation_context
            and summary.remote_id
            and "conversation_id" not in resolved
        ):
            resolved["conversation_id"] = summary.remote_id
        return resolved

    async def _emit_completed(
        self,
        account_key: str,
        *,
        chat_id: str | None,
        mode: str,
        duration_seconds: float | None,
        language: str | None,
        char_count: int,
    ) -> None:
        await self._events.emit(
            EventNames.AUDIO_COMPLETED,
            account_key=account_key,
            chat_id=chat_id,
            data={
                "mode": mode,
                "duration_seconds": duration_seconds,
                "language": language,
                "char_count": char_count,
            },
        )

    async def _emit_cancelled(
        self,
        account_key: str,
        *,
        chat_id: str | None,
        mode: str,
    ) -> None:
        try:
            await self._events.emit(
                EventNames.AUDIO_CANCELLED,
                account_key=account_key,
                chat_id=chat_id,
                data={"mode": mode},
            )
        except Exception:
            pass

    async def _emit_failed(
        self,
        account_key: str,
        *,
        chat_id: str | None,
        mode: str,
        error: BackendError,
    ) -> None:
        try:
            await self._events.emit(
                EventNames.AUDIO_FAILED,
                account_key=account_key,
                chat_id=chat_id,
                data={"mode": mode, "error_code": error.code},
            )
        except Exception:
            pass

    async def supports_transcription(self, account_key: str) -> bool:
        """Return whether an account's provider supports `Capability.TRANSCRIBE`."""
        info = await self._accounts.get(account_key)
        return Capability.TRANSCRIBE.value in info.capabilities

    async def get_limits(self, account_key: str) -> AudioLimits:
        """Return normalized `AudioLimits` metadata for an account's provider."""
        provider, provider_name = await self._require_audio_provider(account_key)
        try:
            return provider.audio.limits
        except Exception as exc:
            raise _map_audio_error(exc, provider=provider_name) from exc

    async def inspect(
        self,
        account_key: str,
        audio: AudioSource,
        *,
        format: AudioFormat | str | None = None,
        sample_rate: int | None = None,
        channels: int | None = None,
    ) -> AudioInfo:
        """Inspect audio format, duration, and dimensions locally without network I/O."""
        provider, provider_name = await self._require_audio_provider(account_key)
        try:
            return provider.audio.inspect(
                audio,
                format=format,
                sample_rate=sample_rate,
                channels=channels,
            )
        except Exception as exc:
            raise _map_audio_error(exc, provider=provider_name) from exc

    async def validate(
        self,
        account_key: str,
        audio: AudioSource,
        *,
        format: AudioFormat | str | None = None,
        sample_rate: int | None = None,
        channels: int | None = None,
    ) -> AudioInfo:
        """Validate audio metadata against provider limits, raising `ValidationError` on mismatch."""
        provider, provider_name = await self._require_audio_provider(account_key)
        try:
            return provider.audio.validate(
                audio,
                format=format,
                sample_rate=sample_rate,
                channels=channels,
            )
        except Exception as exc:
            raise _map_audio_error(exc, provider=provider_name) from exc

    async def transcribe(
        self,
        account_key: str,
        audio: AudioSource,
        *,
        language: str | None = None,
        format: AudioFormat | str | None = None,
        sample_rate: int | None = None,
        channels: int | None = None,
        timeout: float | None = None,
        chat_id: str | None = None,
        **options: Any,
    ) -> TranscriptionResult:
        """Transcribe a complete audio source (`bytes`, `Path`, or binary stream) one-shot."""
        provider, provider_name = await self._require_audio_provider(account_key)
        limits = provider.audio.limits
        resolved_options = await self._resolve_chat_options(account_key, limits, chat_id, options)
        await self._events.emit(
            EventNames.AUDIO_STARTED,
            account_key=account_key,
            chat_id=chat_id,
            data={
                "mode": "oneshot",
                "format": _format_label(format),
                "has_chat_context": bool(resolved_options.get("conversation_id")),
            },
        )
        try:
            result = await provider.audio.transcribe(
                audio,
                language=language,
                format=format,
                sample_rate=sample_rate,
                channels=channels,
                timeout=timeout,
                **resolved_options,
            )
        except asyncio.CancelledError:
            await self._emit_cancelled(account_key, chat_id=chat_id, mode="oneshot")
            raise
        except Exception as exc:
            mapped = _map_audio_error(exc, provider=provider_name)
            await self._emit_failed(account_key, chat_id=chat_id, mode="oneshot", error=mapped)
            raise mapped from exc

        await self._emit_completed(
            account_key,
            chat_id=chat_id,
            mode="oneshot",
            duration_seconds=result.duration_seconds,
            language=result.language,
            char_count=len(result.text),
        )
        return result

    async def transcribe_stream(
        self,
        account_key: str,
        chunks: AsyncIterable[bytes] | Iterable[bytes],
        *,
        language: str | None = None,
        format: AudioFormat | str = AudioFormat.PCM16,
        sample_rate: int | None = None,
        channels: int = 1,
        timeout: float | None = None,
        chat_id: str | None = None,
        **options: Any,
    ) -> AsyncIterator[TranscriptionEvent]:
        """Stream live or chunked audio bytes and yield normalized `TranscriptionEvent` updates."""
        provider, provider_name = await self._require_audio_provider(account_key)
        limits = provider.audio.limits
        resolved_options = await self._resolve_chat_options(account_key, limits, chat_id, options)
        await self._events.emit(
            EventNames.AUDIO_STARTED,
            account_key=account_key,
            chat_id=chat_id,
            data={
                "mode": "stream",
                "format": _format_label(format),
                "has_chat_context": bool(resolved_options.get("conversation_id")),
            },
        )
        last_text_len = 0
        try:
            async for event in provider.audio.transcribe_stream(
                chunks,
                language=language,
                format=format,
                sample_rate=sample_rate,
                channels=channels,
                timeout=timeout,
                **resolved_options,
            ):
                if event.text:
                    last_text_len = len(event.text)
                yield event
        except asyncio.CancelledError:
            await self._emit_cancelled(account_key, chat_id=chat_id, mode="stream")
            raise
        except Exception as exc:
            mapped = _map_audio_error(exc, provider=provider_name)
            await self._emit_failed(account_key, chat_id=chat_id, mode="stream", error=mapped)
            raise mapped from exc

        await self._emit_completed(
            account_key,
            chat_id=chat_id,
            mode="stream",
            duration_seconds=None,
            language=language,
            char_count=last_text_len,
        )

    def session(
        self,
        account_key: str,
        *,
        language: str | None = None,
        format: AudioFormat | str = AudioFormat.PCM16,
        sample_rate: int | None = None,
        channels: int = 1,
        timeout: float | None = None,
        chat_id: str | None = None,
        replace_active: bool = False,
        **options: Any,
    ) -> ManagedAudioSession:
        """Create an interactive `async with` dictation session tracked by the backend."""
        return ManagedAudioSession(
            self,
            account_key,
            language=language,
            format=format,
            sample_rate=sample_rate,
            channels=channels,
            timeout=timeout,
            chat_id=chat_id,
            replace_active=replace_active,
            options=options,
        )

    def active_count(self, account_key: str | None = None) -> int:
        """Return the number of currently active `ManagedAudioSession` instances."""
        if account_key is not None:
            return len(self._active_sessions.get(account_key, ()))
        return sum(len(sessions) for sessions in self._active_sessions.values())

    async def cancel_active(self, account_key: str | None = None) -> int:
        """Cancel all active dictation sessions for `account_key` (or all accounts)."""
        if account_key is not None:
            targets = list(self._active_sessions.get(account_key, ()))
        else:
            targets = [s for bucket in self._active_sessions.values() for s in bucket]
        if not targets:
            return 0
        await asyncio.gather(*(s.cancel() for s in targets), return_exceptions=True)
        return len(targets)

    async def close(self) -> None:
        """Cancel all active dictation sessions during backend shutdown."""
        await self.cancel_active(None)


__all__ = ["AudioService", "ManagedAudioSession"]
