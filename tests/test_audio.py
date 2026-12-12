"""Unit tests for AudioService, ManagedAudioSession, audio events, and error mapping."""

from __future__ import annotations

import tempfile
import unittest

from webaiprovider import (
    AccountPaused,
    AudioFormat,
    AudioValidationError,
    Capability,
    FeatureUnavailable,
    RateLimited,
    TranscriptionError,
)

from siopechat_backend import (
    AccountAuthError,
    AudioError,
    BackendEvent,
    EventNames,
    SiopeBackend,
    UnsupportedFeatureError,
    ValidationError,
    WebAIProviderType,
)
from siopechat_backend.events import sanitize_event_payload
from tests.fakes import FakeProviderRegistry


class AudioServiceTests(unittest.IsolatedAsyncioTestCase):
    async def test_capabilities_limits_inspect_validate_and_chat_context(self) -> None:
        registry = FakeProviderRegistry()
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=registry) as backend:
                acc1 = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT,
                    {"session": "tok1"},
                    label="first",
                )
                acc2 = await backend.accounts.add_from_cookies(
                    WebAIProviderType.GEMINI,
                    {"session": "tok2"},
                    label="second",
                )
                self.assertTrue(await backend.audio.supports_transcription(acc1.key))

                limits = await backend.audio.get_limits(acc1.key)
                self.assertTrue(limits.supports_live_stream)
                self.assertTrue(limits.supports_conversation_context)

                info = await backend.audio.inspect(acc1.key, b"\x00\x01" * 1600)
                self.assertEqual(info.size_bytes, 3200)
                self.assertEqual(info.sample_rate, limits.default_sample_rate)

                validated = await backend.audio.validate(acc1.key, b"\x00\x01" * 800)
                self.assertEqual(validated.size_bytes, 1600)

                chat1 = await backend.chats.create(acc1.key, title="Dictation Thread")
                chat2 = await backend.chats.create(acc2.key, title="Other Account Thread")

                received: list[BackendEvent] = []

                async def _on_event(envelope) -> None:  # type: ignore[no-untyped-def]
                    received.append(envelope.event)

                await backend.events.subscribe(_on_event, account_key=acc1.key)

                res = await backend.audio.transcribe(
                    acc1.key,
                    b"\x01\x02" * 500,
                    language="en",
                    chat_id=chat1.id,
                )
                self.assertEqual(res.text, "transcribed audio text")

                fake_prov = registry.created[acc1.key]
                op_name, kwargs = fake_prov.audio.calls[-1]
                self.assertEqual(op_name, "transcribe")
                self.assertEqual(kwargs["conversation_id"], chat1.remote_id)

                with self.assertRaises(ValidationError) as mismatch:
                    await backend.audio.transcribe(acc1.key, b"\x01\x02", chat_id=chat2.id)
                self.assertEqual(mismatch.exception.code, "chat_account_mismatch")

                audio_events = [e for e in received if e.event_type.startswith("audio.")]
                self.assertEqual(
                    [e.event_type for e in audio_events],
                    [EventNames.AUDIO_STARTED, EventNames.AUDIO_COMPLETED],
                )
                for ev in audio_events:
                    self.assertNotIn("text", ev.data)
                    self.assertNotIn("transcript", ev.data)
                    self.assertNotIn("audio_bytes", ev.data)
                self.assertEqual(audio_events[1].data["char_count"], len(res.text))

    async def test_unsupported_capability_guard(self) -> None:
        registry = FakeProviderRegistry(capabilities=(Capability.CHAT,))
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=registry) as backend:
                acc = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT,
                    {"session": "tok"},
                )
                self.assertFalse(await backend.audio.supports_transcription(acc.key))
                with self.assertRaises(UnsupportedFeatureError) as ctx:
                    await backend.audio.get_limits(acc.key)
                self.assertEqual(ctx.exception.code, "audio_unsupported")

    async def test_stream_and_session_lifecycle_cancel_and_close(self) -> None:
        registry = FakeProviderRegistry()
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=registry) as backend:
                acc = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT,
                    {"session": "tok"},
                )
                events_seen: list[BackendEvent] = []

                async def _capture(envelope) -> None:  # type: ignore[no-untyped-def]
                    events_seen.append(envelope.event)

                await backend.events.subscribe(_capture, account_key=acc.key)

                # 1. One-way stream
                async def _chunks():  # type: ignore[no-untyped-def]
                    yield b"chunk-1"
                    yield b"chunk-2"

                streamed = [
                    ev
                    async for ev in backend.audio.transcribe_stream(
                        acc.key,
                        _chunks(),
                        language="tr",
                        format=AudioFormat.PCM16,
                    )
                ]
                self.assertEqual(len(streamed), 2)
                self.assertEqual(streamed[-1].text, "transcribed audio text")
                self.assertTrue(streamed[-1].is_final)

                # 2. Interactive session: send + finish
                async with backend.audio.session(acc.key, language="en") as sess:
                    self.assertEqual(backend.audio.active_count(acc.key), 1)
                    await sess.send(b"\x00\x01" * 1600)
                    await sess.send(b"\x00\x02" * 1600)
                    live_events = [ev async for ev in sess]
                    self.assertEqual(len(live_events), 3)
                    result = await sess.finish()
                    self.assertEqual(result.text, "transcribed audio text")
                self.assertEqual(backend.audio.active_count(acc.key), 0)

                # 3. Exiting async with without finish auto-cancels the underlying session
                async with backend.audio.session(acc.key) as sess2:
                    self.assertEqual(backend.audio.active_count(), 1)
                    await sess2.send(b"\x00\x01" * 400)
                self.assertEqual(backend.audio.active_count(), 0)
                raw_sess2 = registry.created[acc.key].audio.sessions[-1]
                self.assertTrue(raw_sess2.cancelled)
                self.assertTrue(raw_sess2.exited)

                # 4. replace_active cancels previous active session on the same account
                s_old = backend.audio.session(acc.key)
                await s_old.__aenter__()
                self.assertEqual(backend.audio.active_count(acc.key), 1)
                async with backend.audio.session(acc.key, replace_active=True) as s_new:
                    self.assertEqual(backend.audio.active_count(acc.key), 1)
                    self.assertFalse(s_old.is_active)
                    self.assertTrue(s_new.is_active)
                await s_old.__aexit__(None, None, None)

                # 5. backend.close() cancels still-open sessions cleanly
                s_dangling = backend.audio.session(acc.key)
                await s_dangling.__aenter__()
                self.assertEqual(backend.audio.active_count(), 1)

            raw_dangling = registry.created[acc.key].audio.sessions[-1]
            self.assertTrue(raw_dangling.cancelled)

            types = [e.event_type for e in events_seen if e.event_type.startswith("audio.")]
            self.assertIn(EventNames.AUDIO_STARTED, types)
            self.assertIn(EventNames.AUDIO_COMPLETED, types)
            self.assertIn(EventNames.AUDIO_CANCELLED, types)

    async def test_error_mapping_and_event_payload_sanitization(self) -> None:
        sanitized = sanitize_event_payload(
            {
                "mode": "oneshot",
                "transcript": "secret spoken words",
                "audio_bytes": b"1234",
                "audio_data": "abc",
                "pcm_chunk": b"99",
                "duration_seconds": 1.2,
            }
        )
        self.assertEqual(sanitized, {"mode": "oneshot", "duration_seconds": 1.2})

        registry = FakeProviderRegistry()
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=registry) as backend:
                acc = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT,
                    {"session": "tok"},
                )
                fake_audio = registry.created[acc.key].audio

                failed_codes: list[str] = []

                async def _on_fail(envelope) -> None:  # type: ignore[no-untyped-def]
                    failed_codes.append(envelope.event.data["error_code"])

                await backend.events.subscribe(
                    _on_fail, event_type=EventNames.AUDIO_FAILED, account_key=acc.key
                )

                fake_audio.validate_error = AudioValidationError("too short")
                with self.assertRaises(ValidationError) as ctx_val:
                    await backend.audio.validate(acc.key, b"")
                self.assertEqual(ctx_val.exception.code, "audio_validation_error")

                fake_audio.error_to_raise = FeatureUnavailable(Capability.TRANSCRIBE, "disabled")
                with self.assertRaises(UnsupportedFeatureError) as ctx_feat:
                    await backend.audio.transcribe(acc.key, b"abc")
                self.assertEqual(ctx_feat.exception.code, "audio_unsupported")

                fake_audio.error_to_raise = AccountPaused("paused")
                with self.assertRaises(AccountAuthError) as ctx_auth:
                    await backend.audio.transcribe(acc.key, b"abc")
                self.assertEqual(ctx_auth.exception.code, "account_paused")

                fake_audio.error_to_raise = RateLimited(12.0, provider="chatgpt")
                with self.assertRaises(AudioError) as ctx_rl:
                    await backend.audio.transcribe(acc.key, b"abc")
                self.assertEqual(ctx_rl.exception.code, "rate_limited")
                self.assertEqual(ctx_rl.exception.retry_after, 12.0)

                fake_audio.error_to_raise = TranscriptionError("upstream boom", provider="chatgpt")
                with self.assertRaises(AudioError) as ctx_tr:
                    await backend.audio.transcribe(acc.key, b"abc")
                self.assertEqual(ctx_tr.exception.code, "transcription_error")
                self.assertEqual(ctx_tr.exception.provider, "chatgpt")

                self.assertEqual(
                    failed_codes,
                    ["audio_unsupported", "account_paused", "rate_limited", "transcription_error"],
                )
